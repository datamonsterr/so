//! Custom agents and skill refresh (`agent create|list|show|edit|remove`, `/api/v1/agents`).
//!
//! Writes are atomic (a temp file renamed into place), never go through a symlink, and an
//! agent that no longer parses can still be read, replaced and removed.

use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use so_agents::{
    AgentDef, AgentError, AgentSource, HarnessPref, MAX_AGENT_FILE, discover, gaps, parse_agent,
    read_source_of, search_dirs, validate_agent_name,
};
use so_core::Paths;
use so_core::proto::{CAP_EXCEEDED, INTERNAL_ERROR, INVALID_PARAMS, NOT_FOUND, RpcError};
use so_core::redact::redact;

use crate::server::SupervisorState;

/// Full details of a custom agent for reading or editing.
#[derive(Debug, Clone)]
pub struct AgentDetail {
    pub name: String,
    pub description: String,
    pub path: String,
    pub source: String,
    pub redacted: bool,
    pub origin: String,
    pub read_only: bool,
}

/// Regenerates the installed skill after accounts, choices or agents changed (SPEC 19.1).
/// A no-op when the skill is not installed; failures are logged because the change itself
/// already succeeded.
pub fn refresh_skill(state: &SupervisorState) {
    let Some(host) = &state.host else { return };
    for e in so_agents::skill::refresh(&state.paths, &host.home).errors {
        tracing::warn!("{e}");
    }
}

fn io_err(path: &Path, source: &std::io::Error) -> RpcError {
    tracing::warn!(path = %path.display(), "filesystem error: {source}");
    RpcError::new(INTERNAL_ERROR, "a filesystem operation failed")
}

fn agent_err(e: AgentError) -> RpcError {
    match e {
        AgentError::NotFound(_) => RpcError::new(NOT_FOUND, e.to_string()),
        // Parse errors quote the file on later lines; only the first goes out.
        AgentError::Parse { .. } | AgentError::InvalidName(_) => RpcError::new(
            INVALID_PARAMS,
            e.to_string().lines().next().unwrap_or_default(),
        ),
        AgentError::Io { path, source } => io_err(&path, &source),
    }
}

/// An agent on disk, parsed or not.
struct Target {
    name: String,
    file: PathBuf,
    /// The agent's folder; `None` for a flat `<name>.md`.
    dir: Option<PathBuf>,
    source: AgentSource,
    /// `None` when the file does not parse.
    def: Option<AgentDef>,
}

impl Target {
    fn from_def(a: AgentDef) -> Self {
        Self {
            name: a.name.clone(),
            file: a.file.clone(),
            dir: a.dir.clone(),
            source: a.source,
            def: Some(a),
        }
    }

    fn editable(&self, verb: &str) -> Result<(), RpcError> {
        if self.source.read_only() {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!(
                    "`{}` is a read-only import; copy it to the config agents dir to {verb} it",
                    self.name
                ),
            ));
        }
        Ok(())
    }

    /// Symlinked agents are not managed here: they may point outside the agents dir.
    fn ensure_regular(&self) -> Result<(), RpcError> {
        let link = |p: &Path| std::fs::symlink_metadata(p).is_ok_and(|m| m.is_symlink());
        if link(&self.file) || self.dir.as_deref().is_some_and(link) {
            return Err(RpcError::new(
                INVALID_PARAMS,
                format!("`{}` is a symlink and cannot be managed here", self.name),
            ));
        }
        Ok(())
    }
}

/// The name an unparsable agent file answers to: its folder, or its file stem.
fn problem_name(file: &Path) -> String {
    let part = if file.file_name().is_some_and(|n| n == "AGENT.md") {
        file.parent().and_then(Path::file_name)
    } else {
        file.file_stem()
    };
    part.map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn find(cwd: &Path, paths: &Paths, name: &str) -> Result<Target, RpcError> {
    validate_agent_name(name).map_err(agent_err)?;
    let d = discover(cwd, paths);
    if let Some(a) = d.agents.into_iter().find(|a| a.name == name) {
        return Ok(Target::from_def(a));
    }
    let (file, _) = d
        .problems
        .into_iter()
        .find(|(p, _)| problem_name(p) == name)
        .ok_or_else(|| RpcError::new(NOT_FOUND, format!("no agent named `{name}`")))?;
    let source = search_dirs(cwd, paths)
        .into_iter()
        .find(|(dir, _)| file.starts_with(dir))
        .map_or(AgentSource::User, |(_, s)| s);
    let dir = (file.file_name().is_some_and(|n| n == "AGENT.md"))
        .then(|| file.parent().map(Path::to_path_buf))
        .flatten();
    Ok(Target {
        name: name.to_string(),
        file,
        dir,
        source,
        def: None,
    })
}

/// The UI shows redacted sources; saving one back would write the marker over a secret.
fn refuse_redacted(source: &str) -> Result<(), RpcError> {
    if source.contains("[REDACTED]") {
        return Err(RpcError::new(
            INVALID_PARAMS,
            "source contains redacted values; edit the file directly or re-enter the secret",
        ));
    }
    Ok(())
}

/// What the agent's pinned harness cannot honour (nothing for `auto`).
fn warnings(def: &AgentDef) -> Vec<String> {
    match def.harness {
        HarnessPref::Fixed(h) => gaps(def, h),
        HarnessPref::Auto => Vec::new(),
    }
}

/// Parses `text` as the agent `name` living at `file`; the frontmatter name must agree.
fn parse_for(
    name: &str,
    text: &str,
    file: &Path,
    dir: Option<PathBuf>,
    source: AgentSource,
) -> Result<AgentDef, RpcError> {
    if text.len() as u64 > MAX_AGENT_FILE {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!(
                "the agent file is larger than {} KiB",
                MAX_AGENT_FILE / 1024
            ),
        ));
    }
    let def = parse_agent(text, file, dir, source, name).map_err(agent_err)?;
    if def.name != name {
        return Err(RpcError::new(
            INVALID_PARAMS,
            format!("the frontmatter name `{}` must match `{name}`", def.name),
        ));
    }
    Ok(def)
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Writes `bytes` to a new temp file next to `file`, then renames it over `file`. The
/// rename replaces a symlink itself rather than writing through it.
fn write_atomic(file: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = file.parent().unwrap_or_else(|| Path::new("."));
    let name = file
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".{name}.tmp.{}.{n}", std::process::id()));
    let result = (|| {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, file)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

fn internal_io(e: std::io::Error) -> RpcError {
    tracing::warn!("internal error: {e}");
    RpcError::new(
        INTERNAL_ERROR,
        e.to_string().lines().next().unwrap_or_default(),
    )
}

/// Reads a single agent's definition and redacted source.
pub fn get(cwd: &Path, paths: &Paths, name: &str) -> Result<AgentDetail, RpcError> {
    let t = find(cwd, paths, name)?;
    t.ensure_regular()?;
    let raw = read_source_of(&t.file).map_err(agent_err)?;
    let source = redact(&raw);
    Ok(AgentDetail {
        description: t
            .def
            .as_ref()
            .map(|d| d.description.clone())
            .unwrap_or_default(),
        path: t.file.display().to_string(),
        redacted: source != raw,
        origin: t.source.as_str().to_string(),
        read_only: t.source.read_only(),
        name: t.name,
        source,
    })
}

/// Creates a new custom agent in the config agents dir and returns harness gap warnings.
pub fn create(state: &SupervisorState, name: &str, source: &str) -> Result<Vec<String>, RpcError> {
    validate_agent_name(name).map_err(agent_err)?;
    refuse_redacted(source)?;
    let dir = state.paths.agents_dir();
    let folder = dir.join(name);
    let file = folder.join("AGENT.md");
    let exists = || RpcError::new(CAP_EXCEEDED, format!("agent `{name}` already exists"));
    if dir.join(format!("{name}.md")).exists() {
        return Err(exists());
    }
    let def = parse_for(name, source, &file, Some(folder.clone()), AgentSource::User)?;
    std::fs::create_dir_all(&dir).map_err(internal_io)?;
    // `create_dir` claims the name: of two racing creators, only one succeeds.
    match std::fs::create_dir(&folder) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(exists()),
        Err(e) => return Err(internal_io(e)),
    }
    if let Err(e) = write_atomic(&file, source.as_bytes()) {
        let _ = std::fs::remove_dir_all(&folder);
        return Err(internal_io(e));
    }
    refresh_skill(state);
    Ok(warnings(&def))
}

/// Updates an existing editable custom agent and returns harness gap warnings.
pub fn update(
    state: &SupervisorState,
    cwd: &Path,
    name: &str,
    source: &str,
) -> Result<Vec<String>, RpcError> {
    let t = find(cwd, &state.paths, name)?;
    t.editable("edit")?;
    t.ensure_regular()?;
    refuse_redacted(source)?;
    let def = parse_for(name, source, &t.file, t.dir.clone(), t.source)?;
    write_atomic(&t.file, source.as_bytes()).map_err(internal_io)?;
    refresh_skill(state);
    Ok(warnings(&def))
}

/// Removes an editable custom agent.
pub fn remove(state: &SupervisorState, cwd: &Path, name: &str) -> Result<(), RpcError> {
    let t = find(cwd, &state.paths, name)?;
    t.editable("remove")?;
    t.ensure_regular()?;
    match &t.dir {
        Some(dir) => std::fs::remove_dir_all(dir),
        None => std::fs::remove_file(&t.file),
    }
    .map_err(internal_io)?;
    refresh_skill(state);
    Ok(())
}
