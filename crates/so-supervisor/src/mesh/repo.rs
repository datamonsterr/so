//! Git transfer for Remote runs (SPEC 22.6): the repo identity, the host's bare Repo cache and
//! the bundles that move commits between Machines. Everything here blocks; async callers run
//! it with `spawn_blocking`.
//!
//! Git is only run with an argv, never a shell. Names that come from the wire are checked
//! before they become part of a path or a ref.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::runs::worktree::git_command;

/// The largest bundle either side accepts (SPEC 22.9).
pub const MAX_BUNDLE_BYTES: u64 = 512 * 1024 * 1024;
/// Raw bytes per chunk. Base64 grows it by a third, so a chunk fits `MAX_LINE_BYTES`.
pub const CHUNK_BYTES: usize = 1024 * 1024;
/// The most tips a host reports. The newest are the most useful for an incremental bundle.
pub const MAX_TIPS: usize = 64;

/// Where commits a host received are kept. One ref per received base commit.
const BASE_REFS: &str = "refs/so/base";

/// A repo id: 64 lowercase hex digits. Only such an id may name a directory.
pub fn valid_repo_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A full commit id (SHA-1 or SHA-256 object format).
pub fn valid_sha(sha: &str) -> bool {
    matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A branch name that is safe as a ref component and as an argument: no leading `-` or `/`,
/// no `..`, no empty or dot-leading component, no control, space or glob characters.
pub fn valid_branch(branch: &str) -> bool {
    !branch.is_empty()
        && branch.len() <= 200
        && !branch.starts_with(['-', '/'])
        && !branch.ends_with(['/', '.'])
        && !branch.ends_with(".lock")
        && !branch.contains("..")
        && !branch.contains("//")
        && !branch.contains("@{")
        && branch.split('/').all(|part| !part.starts_with('.'))
        && branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b'+'))
}

/// An upload id: a short token that becomes a file name.
pub fn valid_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= 64
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// `scheme://user@Host:port/path.git/` and `user@host:path` both reduce to `host/path`, so two
/// clones of one repository name it the same way.
fn canonical_remote(url: &str) -> String {
    let url = url.trim();
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let rest = rest.rsplit_once('@').map_or(rest, |(_, rest)| rest);
    let rest = if url.contains("://") {
        rest.to_owned()
    } else {
        rest.replacen(':', "/", 1)
    };
    rest.trim_end_matches('/')
        .trim_end_matches(".git")
        .trim_end_matches('/')
        .to_lowercase()
}

/// The identity of the repository `repo` is a checkout of: the SHA-256 of its root commit plus
/// its canonical `origin` URL, or of the root commit alone without a remote (SPEC 22.6).
pub fn repo_id_of(repo: &Path) -> Result<String, String> {
    let roots = run_git(repo, &["rev-list", "--max-parents=0", "HEAD"])?;
    let root = roots
        .lines()
        .filter(|l| valid_sha(l.trim()))
        .map(str::trim)
        .min()
        .ok_or("the repository has no commits")?;
    let url = run_git(repo, &["config", "--get", "remote.origin.url"])
        .ok()
        .map(|u| canonical_remote(&u))
        .filter(|u| !u.is_empty());
    let mut hash = Sha256::new();
    hash.update(root.as_bytes());
    if let Some(url) = url {
        hash.update(b"\n");
        hash.update(url.as_bytes());
    }
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}

/// The commit `HEAD` names in `repo`.
pub fn head_of(repo: &Path) -> Result<String, String> {
    let sha = run_git(repo, &["rev-parse", "HEAD"])?;
    let sha = sha.trim();
    if valid_sha(sha) {
        Ok(sha.to_owned())
    } else {
        Err("HEAD is not a commit".into())
    }
}

/// `<root>/<repo_id>.git`, for a valid id only.
pub fn cache_dir(root: &Path, repo_id: &str) -> Result<PathBuf, String> {
    if !valid_repo_id(repo_id) {
        return Err("invalid repo id".into());
    }
    Ok(root.join(format!("{repo_id}.git")))
}

/// Creates the bare cache when it does not exist yet.
pub fn init_cache(dir: &Path) -> Result<(), String> {
    if dir.join("HEAD").is_file() {
        return Ok(());
    }
    std::fs::create_dir_all(dir).map_err(|e| format!("could not create the Repo cache: {e}"))?;
    let out = git_command(dir)
        .args(["init", "--bare", "--quiet"])
        .output()
        .map_err(|e| format!("could not run git: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "git init failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// Whether `repo` has the commit `sha`.
pub fn has_commit(repo: &Path, sha: &str) -> bool {
    valid_sha(sha)
        && repo.is_dir()
        && git_command(repo)
            .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
            .output()
            .is_ok_and(|o| o.status.success())
}

/// The newest commits the cache holds, as incremental-bundle prerequisites.
pub fn cache_tips(cache: &Path) -> Vec<String> {
    if !cache.is_dir() {
        return Vec::new();
    }
    let count = format!("--count={MAX_TIPS}");
    run_git(
        cache,
        &[
            "for-each-ref",
            "--sort=-committerdate",
            &count,
            "--format=%(objectname)",
            BASE_REFS,
        ],
    )
    .map(|out| {
        out.lines()
            .map(str::trim)
            .filter(|l| valid_sha(l))
            .map(String::from)
            .collect()
    })
    .unwrap_or_default()
}

/// Bundles `base` minus what the host already has. `host_tips` the origin does not know are
/// ignored.
pub fn create_bundle(
    repo: &Path,
    base: &str,
    host_tips: &[String],
    out: &Path,
) -> Result<(), String> {
    if !valid_sha(base) {
        return Err("invalid commit".into());
    }
    let temp = format!("refs/so/mesh/send/{}", so_core::new_id());
    run_git(repo, &["update-ref", &temp, base])?;
    let mut args = vec![
        "bundle".to_owned(),
        "create".to_owned(),
        "--quiet".to_owned(),
        out.to_string_lossy().into_owned(),
        temp.clone(),
    ];
    args.extend(
        host_tips
            .iter()
            .filter(|tip| valid_sha(tip) && has_commit(repo, tip))
            .map(|tip| format!("^{tip}")),
    );
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = run_git(repo, &args);
    let _ = run_git(repo, &["update-ref", "-d", &temp]);
    result.map(|_| ())
}

/// Why a received bundle was not taken.
#[derive(Debug, PartialEq, Eq)]
pub enum BundleError {
    /// It builds on commits this repo does not have.
    Prerequisites,
    /// It is not a bundle, or an object in it is malformed (git's `--strict` check).
    Corrupt,
    /// Git could not be run or a ref could not be written.
    Failed(String),
}

/// The part of a bundle before its pack.
struct Header {
    prerequisites: Vec<String>,
    refs: Vec<(String, String)>,
    pack_offset: u64,
}

const MAX_HEADER_LINES: usize = 4096;
/// `git index-pack` is cut off after this long.
const INDEX_PACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);

fn read_header(bundle: &Path) -> Result<Header, BundleError> {
    use std::io::{BufRead, BufReader};
    let file = File::open(bundle).map_err(|e| BundleError::Failed(e.to_string()))?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut offset = 0u64;
    let mut read = |line: &mut String| -> Result<usize, BundleError> {
        line.clear();
        let n = reader
            .by_ref()
            .take(1024)
            .read_line(line)
            .map_err(|_| BundleError::Corrupt)?;
        Ok(n)
    };
    let n = read(&mut line)?;
    offset += n as u64;
    if !(line.starts_with("# v2 git bundle") || line.starts_with("# v3 git bundle")) {
        return Err(BundleError::Corrupt);
    }
    let mut header = Header {
        prerequisites: Vec::new(),
        refs: Vec::new(),
        pack_offset: 0,
    };
    for _ in 0..MAX_HEADER_LINES {
        let n = read(&mut line)?;
        offset += n as u64;
        if n == 0 || !line.ends_with('\n') {
            return Err(BundleError::Corrupt);
        }
        let text = line.trim_end();
        if text.is_empty() {
            header.pack_offset = offset;
            return Ok(header);
        }
        if text.starts_with('@') {
            continue;
        }
        if let Some(rest) = text.strip_prefix('-') {
            let sha = rest.split_whitespace().next().unwrap_or("");
            if !valid_sha(sha) {
                return Err(BundleError::Corrupt);
            }
            header.prerequisites.push(sha.to_owned());
        } else {
            let mut parts = text.splitn(2, ' ');
            let (sha, name) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            if !valid_sha(sha) || !name.starts_with("refs/") || name.contains("..") {
                return Err(BundleError::Corrupt);
            }
            header.refs.push((sha.to_owned(), name.to_owned()));
        }
    }
    Err(BundleError::Corrupt)
}

/// Checks the bundle's prerequisites and stores its objects. `git bundle unbundle` and
/// `git fetch` do not apply `transfer.fsckObjects` to a bundle, so the pack goes through
/// `git index-pack --strict`, which refuses a malformed object before anything is kept.
fn store_pack(repo: &Path, bundle: &Path) -> Result<Header, BundleError> {
    use std::process::Stdio;
    let header = read_header(bundle)?;
    if header
        .prerequisites
        .iter()
        .any(|sha| !has_commit(repo, sha))
    {
        return Err(BundleError::Prerequisites);
    }
    let mut pack = File::open(bundle).map_err(|e| BundleError::Failed(e.to_string()))?;
    pack.seek(SeekFrom::Start(header.pack_offset))
        .map_err(|e| BundleError::Failed(e.to_string()))?;
    let mut child = git_command(repo)
        .args(["index-pack", "--strict", "--stdin", "--fix-thin"])
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::from(pack))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| BundleError::Failed(format!("could not run git: {e}")))?;
    // The pack is read from a file, so the child only waits on disk; a long cap still stops
    // one that hangs.
    let deadline = std::time::Instant::now() + INDEX_PACK_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(BundleError::Failed("git index-pack timed out".into()));
            }
            Ok(None) => std::thread::sleep(std::time::Duration::from_millis(20)),
            Err(e) => return Err(BundleError::Failed(e.to_string())),
        }
    };
    if status.success() {
        return Ok(header);
    }
    let mut stderr = String::new();
    if let Some(pipe) = child.stderr.take() {
        let _ = pipe.take(64 * 1024).read_to_string(&mut stderr);
    }
    // Only a pack git refuses is corrupt; a full disk, a signal or an I/O error is not the
    // bundle's fault and may pass on a second try.
    if status.code().is_some() && refuses_pack(&stderr) {
        Err(BundleError::Corrupt)
    } else {
        Err(BundleError::Failed(stderr.trim().to_owned()))
    }
}

/// Whether `git index-pack` said the data itself is malformed.
fn refuses_pack(stderr: &str) -> bool {
    const SIGNS: &[&str] = &[
        "fsck error",
        "corrupt",
        "bad object",
        "bad pack",
        "invalid",
        "premature end of pack",
        "pack signature mismatch",
        "unknown object type",
        "inflate",
        "did not receive expected object",
        "error in object",
        "object type mismatch",
        "garbage at end of pack",
        "pack has",
    ];
    let lower = stderr.to_lowercase();
    SIGNS.iter().any(|sign| lower.contains(sign))
}

/// Unpacks a received bundle into the cache and keeps its commits under `refs/so/base`.
/// Returns the commits the bundle carried a ref for.
pub fn unbundle_into(cache: &Path, bundle: &Path) -> Result<Vec<String>, BundleError> {
    let header = store_pack(cache, bundle)?;
    let shas: Vec<String> = header.refs.into_iter().map(|(sha, _)| sha).collect();
    let script: String = shas
        .iter()
        .map(|sha| format!("update {BASE_REFS}/{sha} {sha}\n"))
        .collect();
    run_git_stdin(cache, &["update-ref", "--stdin"], &script).map_err(BundleError::Failed)?;
    Ok(shas)
}

/// The commit a full ref names in `repo`, when it exists.
pub fn ref_tip(repo: &Path, reference: &str) -> Option<String> {
    if !reference.starts_with("refs/") || reference.contains("..") || reference.starts_with('-') {
        return None;
    }
    run_git(repo, &["rev-parse", "--verify", "--quiet", reference])
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| valid_sha(s))
}

/// The tip of `branch` in `repo`, when it exists.
pub fn branch_tip(repo: &Path, branch: &str) -> Option<String> {
    if !valid_branch(branch) {
        return None;
    }
    run_git(
        repo,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ],
    )
    .ok()
    .map(|s| s.trim().to_owned())
    .filter(|s| valid_sha(s))
}

/// Bundles the commits of `branch` that are not in `base` or `known`. `None` when the branch
/// has nothing new (`false`).
pub fn create_branch_bundle(
    repo: &Path,
    branch: &str,
    tip: &str,
    base: &str,
    known: &[String],
    out: &Path,
) -> Result<bool, String> {
    if !valid_branch(branch) || !valid_sha(tip) {
        return Err("invalid branch".into());
    }
    if tip == base || known.iter().any(|k| k == tip) {
        return Ok(false);
    }
    let reference = format!("refs/heads/{branch}");
    let mut args = vec![
        "bundle".to_owned(),
        "create".to_owned(),
        "--quiet".to_owned(),
        out.to_string_lossy().into_owned(),
        reference,
        format!("^{base}"),
    ];
    args.extend(
        known
            .iter()
            .filter(|k| valid_sha(k) && has_commit(repo, k))
            .map(|k| format!("^{k}")),
    );
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    run_git(repo, &args)?;
    Ok(true)
}

/// The ref a Machine's branch lands in on the origin.
pub fn remote_ref(machine: &str, branch: &str) -> String {
    format!("refs/so/remote/{machine}/{branch}")
}

/// Takes a branch from a received bundle into [`remote_ref`] and returns its tip.
pub fn fetch_branch(
    repo: &Path,
    bundle: &Path,
    machine: &str,
    branch: &str,
) -> Result<String, BundleError> {
    if !so_core::config::valid_machine_name(machine) || !valid_branch(branch) {
        return Err(BundleError::Corrupt);
    }
    let header = store_pack(repo, bundle)?;
    let wanted = format!("refs/heads/{branch}");
    let tip = header
        .refs
        .iter()
        .find(|(_, name)| *name == wanted)
        .map(|(sha, _)| sha.clone())
        .ok_or(BundleError::Corrupt)?;
    if !has_commit(repo, &tip) {
        return Err(BundleError::Corrupt);
    }
    run_git(repo, &["update-ref", &remote_ref(machine, branch), &tip])
        .map_err(BundleError::Failed)?;
    Ok(tip)
}

/// `len` bytes of `path` from `offset`.
pub fn read_chunk(path: &Path, offset: u64, len: usize) -> std::io::Result<Vec<u8>> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0; len];
    let mut filled = 0;
    while filled < len {
        let n = file.read(&mut buf[filled..])?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    buf.truncate(filled);
    Ok(buf)
}

/// Appends a chunk at `offset`. A chunk that starts inside the file (a resend) cuts the file
/// back to `offset` first; one that starts beyond its end is refused.
pub fn append_chunk(path: &Path, offset: u64, bytes: &[u8], total: u64) -> Result<u64, String> {
    if total > MAX_BUNDLE_BYTES {
        return Err("bundle_too_large".into());
    }
    if offset.saturating_add(bytes.len() as u64) > total {
        return Err("bundle_offset_invalid".into());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("could not create {}: {e}", parent.display()))?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .map_err(|e| format!("could not open the bundle: {e}"))?;
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    if offset > len {
        return Err("bundle_offset_invalid".into());
    }
    file.set_len(offset).map_err(|e| e.to_string())?;
    file.seek(SeekFrom::Start(offset))
        .map_err(|e| e.to_string())?;
    file.write_all(bytes).map_err(|e| e.to_string())?;
    Ok(offset + bytes.len() as u64)
}

fn run_git(dir: &Path, args: &[&str]) -> Result<String, String> {
    run_git_stdin(dir, args, "")
}

/// Runs git with `input` on stdin.
fn run_git_stdin(dir: &Path, args: &[&str], input: &str) -> Result<String, String> {
    use std::io::Write;
    use std::process::Stdio;
    let mut child = git_command(dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("could not run git: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        // A failed write shows as git's own error below.
        let _ = stdin.write_all(input.as_bytes());
    }
    let out = child
        .wait_with_output()
        .map_err(|e| format!("could not run git: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "git {} failed: {}",
            args.first().copied().unwrap_or(""),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn repo(dir: &Path) {
        git(dir, &["init", "-q", "-b", "main"]);
        std::fs::write(dir.join("a.txt"), "one\n").unwrap();
        git(dir, &["add", "."]);
        git(dir, &["commit", "-q", "-m", "one"]);
    }

    fn commit(dir: &Path, name: &str) -> String {
        std::fs::write(dir.join(name), name).unwrap();
        git(dir, &["add", "."]);
        git(dir, &["commit", "-q", "-m", name]);
        git(dir, &["rev-parse", "HEAD"])
    }

    #[test]
    fn only_well_formed_names_become_paths_or_refs() {
        let id = "a".repeat(64);
        assert!(valid_repo_id(&id));
        for bad in [
            "",
            "../x",
            &"A".repeat(64),
            &"a".repeat(63),
            &format!("{}/", "a".repeat(63)),
        ] {
            assert!(!valid_repo_id(bad), "{bad}");
            assert!(cache_dir(Path::new("/c"), bad).is_err());
        }
        assert_eq!(
            cache_dir(Path::new("/c"), &id).unwrap(),
            PathBuf::from(format!("/c/{id}.git"))
        );
        for good in ["so/fix-1a2b3c4d", "feature_x", "a.b/c"] {
            assert!(valid_branch(good), "{good}");
        }
        for bad in [
            "", "-x", "/x", "x/", "a..b", "a//b", ".hidden", "a/.b", "x.lock", "a b", "a:b", "a*",
            "a?", "a~1", "a^", "a\\b", "a@{1}", "x\n",
        ] {
            assert!(!valid_branch(bad), "{bad:?}");
        }
        assert!(valid_token("ab-12_X"));
        assert!(!valid_token("../x") && !valid_token(""));
    }

    #[test]
    fn clones_of_one_repository_share_an_identity() {
        let dir = tempfile::tempdir().unwrap();
        repo(dir.path());
        let alone = repo_id_of(dir.path()).unwrap();
        assert!(valid_repo_id(&alone));
        git(
            dir.path(),
            &["remote", "add", "origin", "git@GitHub.com:Org/Repo.git"],
        );
        let with_url = repo_id_of(dir.path()).unwrap();
        assert_ne!(alone, with_url);
        git(
            dir.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "https://github.com/org/repo/",
            ],
        );
        assert_eq!(repo_id_of(dir.path()).unwrap(), with_url);
        commit(dir.path(), "b.txt");
        assert_eq!(
            repo_id_of(dir.path()).unwrap(),
            with_url,
            "the root commit does not move"
        );
    }

    #[test]
    fn a_full_bundle_then_an_incremental_one_fill_the_cache() {
        let (src, host) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        repo(src.path());
        let cache = host.path().join(format!("{}.git", "b".repeat(64)));
        init_cache(&cache).unwrap();
        init_cache(&cache).unwrap();
        assert!(cache_tips(&cache).is_empty());

        let first = head_of(src.path()).unwrap();
        assert!(!has_commit(&cache, &first));
        let full = host.path().join("full.bundle");
        create_bundle(src.path(), &first, &[], &full).unwrap();
        assert_eq!(unbundle_into(&cache, &full).unwrap(), vec![first.clone()]);
        assert!(has_commit(&cache, &first));
        assert_eq!(cache_tips(&cache), vec![first.clone()]);

        let second = commit(src.path(), "b.txt");
        let incr = host.path().join("incr.bundle");
        create_bundle(src.path(), &second, &cache_tips(&cache), &incr).unwrap();
        assert!(
            std::fs::metadata(&incr).unwrap().len()
                < std::fs::metadata(&full).unwrap().len() + 4096
        );
        assert_eq!(unbundle_into(&cache, &incr).unwrap(), vec![second.clone()]);
        assert!(has_commit(&cache, &second));
        // A tip the origin does not have is ignored rather than failing the bundle.
        let third = commit(src.path(), "c.txt");
        let unknown = "1".repeat(40);
        create_bundle(
            src.path(),
            &third,
            &[unknown, second],
            &host.path().join("x.bundle"),
        )
        .unwrap();
        assert!(
            !src.path().join(".git/refs/so/mesh/send").exists()
                || std::fs::read_dir(src.path().join(".git/refs/so/mesh/send"))
                    .unwrap()
                    .count()
                    == 0,
            "the temporary ref is removed"
        );
    }

    #[test]
    fn an_incremental_bundle_needs_the_commits_it_builds_on() {
        let (src, host) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        repo(src.path());
        let first = head_of(src.path()).unwrap();
        let second = commit(src.path(), "b.txt");
        let cache = host.path().join("c.git");
        init_cache(&cache).unwrap();
        let bundle = host.path().join("i.bundle");
        create_bundle(src.path(), &second, &[first], &bundle).unwrap();
        assert_eq!(
            unbundle_into(&cache, &bundle),
            Err(BundleError::Prerequisites)
        );
    }

    #[test]
    fn a_run_branch_comes_back_as_a_remote_ref() {
        let (origin, host) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        repo(origin.path());
        let base = head_of(origin.path()).unwrap();
        // The host clones the base and a run commits on a branch.
        git(host.path(), &["init", "-q", "-b", "scratch"]);
        git(
            host.path(),
            &[
                "fetch",
                "-q",
                &origin.path().to_string_lossy(),
                "main:refs/heads/main",
            ],
        );
        git(host.path(), &["checkout", "-q", "-b", "so/run-1", "main"]);
        assert!(
            !create_branch_bundle(
                host.path(),
                "so/run-1",
                &base,
                &base,
                &[],
                &host.path().join("n")
            )
            .unwrap()
        );
        let tip = commit(host.path(), "work.txt");
        let bundle = host.path().join("run.bundle");
        assert!(create_branch_bundle(host.path(), "so/run-1", &tip, &base, &[], &bundle).unwrap());
        assert_eq!(
            fetch_branch(origin.path(), &bundle, "b", "so/run-1").unwrap(),
            tip
        );
        assert_eq!(
            git(origin.path(), &["rev-parse", "refs/so/remote/b/so/run-1"]),
            tip
        );
        // Only new commits travel the second time.
        let tip2 = commit(host.path(), "more.txt");
        let bundle2 = host.path().join("run2.bundle");
        create_branch_bundle(
            host.path(),
            "so/run-1",
            &tip2,
            &base,
            std::slice::from_ref(&tip),
            &bundle2,
        )
        .unwrap();
        assert_eq!(
            fetch_branch(origin.path(), &bundle2, "b", "so/run-1").unwrap(),
            tip2
        );
        assert!(fetch_branch(origin.path(), &bundle2, "b", "../escape").is_err());
        assert!(fetch_branch(origin.path(), &bundle2, "B!", "so/run-1").is_err());
        assert!(!origin.path().join(".git/refs/escape").exists());
    }

    #[test]
    fn chunks_are_appended_in_order_and_a_resend_replaces_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("in/up");
        assert_eq!(append_chunk(&path, 0, b"abcd", 8).unwrap(), 4);
        assert_eq!(append_chunk(&path, 4, b"xx", 8).unwrap(), 6);
        // The sender did not see the last answer and sends the chunk again.
        assert_eq!(append_chunk(&path, 4, b"efgh", 8).unwrap(), 8);
        assert_eq!(std::fs::read(&path).unwrap(), b"abcdefgh");
        assert!(append_chunk(&path, 12, b"x", 20).is_err(), "no gaps");
        assert!(
            append_chunk(&path, 6, b"xxxxx", 8).is_err(),
            "no more than the total"
        );
        assert!(append_chunk(&path, 0, b"x", MAX_BUNDLE_BYTES + 1).is_err());
        assert_eq!(read_chunk(&path, 2, 4).unwrap(), b"cdef");
        assert_eq!(read_chunk(&path, 6, 10).unwrap(), b"gh");
    }

    #[test]
    fn a_malformed_object_is_refused_and_nothing_is_kept() {
        let (src, host) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        repo(src.path());
        let tree = git(src.path(), &["rev-parse", "HEAD^{tree}"]);
        // A commit git's strict check refuses: no email in the author line.
        let bad = {
            let mut child = std::process::Command::new("git")
                .arg("-C")
                .arg(src.path())
                .args([
                    "hash-object",
                    "-t",
                    "commit",
                    "--literally",
                    "-w",
                    "--stdin",
                ])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(
                    format!("tree {tree}\nauthor bad bad\ncommitter bad\n\nmsg\n").as_bytes(),
                )
                .unwrap();
            String::from_utf8(child.wait_with_output().unwrap().stdout)
                .unwrap()
                .trim()
                .to_owned()
        };
        git(src.path(), &["update-ref", "refs/heads/bad", &bad]);
        let bundle = host.path().join("bad.bundle");
        git(
            src.path(),
            &[
                "bundle",
                "create",
                &bundle.to_string_lossy(),
                "refs/heads/bad",
            ],
        );
        let cache = host.path().join(format!("{}.git", "c".repeat(64)));
        init_cache(&cache).unwrap();
        assert_eq!(unbundle_into(&cache, &bundle), Err(BundleError::Corrupt));
        assert!(!has_commit(&cache, &bad));
        assert!(cache_tips(&cache).is_empty());
        // The origin's side refuses it the same way.
        let origin = tempfile::tempdir().unwrap();
        repo(origin.path());
        assert_eq!(
            fetch_branch(origin.path(), &bundle, "b", "bad"),
            Err(BundleError::Corrupt)
        );
        assert!(ref_tip(origin.path(), "refs/so/remote/b/bad").is_none());
        // Not a bundle at all.
        std::fs::write(host.path().join("junk"), "junk\n").unwrap();
        assert_eq!(
            unbundle_into(&cache, &host.path().join("junk")),
            Err(BundleError::Corrupt)
        );
    }
}
