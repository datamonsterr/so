//! Private auth file staging for account moves. File bytes never implement `Debug`.

use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use so_core::{AccountFile, Harness};

use crate::{HostEnv, Result};

const MAX_FILE_BYTES: u64 = 1024 * 1024;
const MAX_BUNDLE_BYTES: usize = 4 * 1024 * 1024;

static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);

/// One allowlisted relative auth path and its private bytes.
struct AuthFile {
    path: PathBuf,
    bytes: Vec<u8>,
}

/// In-memory auth files, with redacted debug output for diagnostics.
pub struct AuthFileBundle {
    files: Vec<AuthFile>,
}

impl fmt::Debug for AuthFileBundle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthFileBundle")
            .field("files", &self.files.len())
            .field("bytes", &"<redacted>")
            .finish()
    }
}

impl AuthFileBundle {
    /// Builds a received bundle after validating every relative path and size.
    pub fn from_files(files: Vec<(PathBuf, Vec<u8>)>) -> Result<Self> {
        if files.len() > 4 {
            return Err(auth_error("too many auth files"));
        }
        let mut total = 0usize;
        let mut accepted = Vec::with_capacity(files.len());
        for (path, bytes) in files {
            if !is_allowed_path(&path) {
                return Err(auth_error("received path is outside the auth allowlist"));
            }
            if bytes.len() as u64 > MAX_FILE_BYTES {
                return Err(auth_error("auth file exceeds size limit"));
            }
            total = total
                .checked_add(bytes.len())
                .ok_or_else(|| auth_error("auth bundle exceeds size limit"))?;
            if total > MAX_BUNDLE_BYTES {
                return Err(auth_error("auth bundle exceeds size limit"));
            }
            if accepted.iter().any(|f: &AuthFile| f.path == path) {
                return Err(auth_error("duplicate auth path"));
            }
            accepted.push(AuthFile { path, bytes });
        }
        Ok(Self { files: accepted })
    }

    /// Number of files in this bundle (never exposes contents).
    pub fn len(&self) -> usize {
        self.files.len()
    }

    /// Whether this bundle contains no auth files.
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// Exposes payloads only to the explicit caller responsible for private transport.
    pub fn into_files(self) -> Vec<(PathBuf, Vec<u8>)> {
        self.files
            .into_iter()
            .map(|file| (file.path, file.bytes))
            .collect()
    }
}

/// A durable but inactive target-side staging directory. Debug omits paths and bytes.
pub struct StagedAuthFiles {
    home: PathBuf,
    stage: PathBuf,
    allowed: Vec<PathBuf>,
    incoming: Vec<PathBuf>,
}

impl fmt::Debug for StagedAuthFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StagedAuthFiles")
            .field("files", &self.incoming.len())
            .field("state", &"staged; inactive")
            .finish()
    }
}

/// Reads only the auth paths allowed for the account harness from its configured home.
pub fn read_auth_files(account: &AccountFile, host: &HostEnv) -> Result<AuthFileBundle> {
    let home = resolve_home(account, host, false)?;
    let mut files = Vec::new();
    for relative in allowed_paths(account.harness) {
        if !safe_parent_dirs_exist(&home, relative)? {
            continue;
        }
        let path = home.join(relative);
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(crate::AccountsError::io(&path, error)),
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(auth_error("auth path is a symlink"));
            }
            Ok(metadata) if !metadata.is_file() => {
                return Err(auth_error("auth path is not a regular file"));
            }
            Ok(metadata) if metadata.len() > MAX_FILE_BYTES => {
                return Err(auth_error("auth file exceeds size limit"));
            }
            Ok(_) => {}
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        let file = options
            .open(&path)
            .map_err(|e| crate::AccountsError::io(&path, e))?;
        let mut bytes = Vec::new();
        file.take(MAX_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| crate::AccountsError::io(&path, e))?;
        if bytes.len() as u64 > MAX_FILE_BYTES {
            return Err(auth_error("auth file exceeds size limit"));
        }
        files.push((relative.to_path_buf(), bytes));
    }
    AuthFileBundle::from_files(files)
}

/// Writes a private, fsynced target-side staging set without changing live auth files.
pub fn stage_auth_files(
    account: &AccountFile,
    host: &HostEnv,
    bundle: AuthFileBundle,
) -> Result<StagedAuthFiles> {
    for file in &bundle.files {
        if !allowed_paths(account.harness).contains(&file.path.as_path()) {
            return Err(auth_error("auth path does not match target harness"));
        }
    }
    let home = resolve_home(account, host, true)?;
    let stage = create_stage_dir(&home)?;
    if let Err(error) = sync_dir(&home) {
        let _ = fs::remove_dir_all(&stage);
        return Err(error);
    }
    let incoming = bundle
        .files
        .iter()
        .map(|f| f.path.clone())
        .collect::<Vec<_>>();
    let allowed = allowed_paths(account.harness)
        .into_iter()
        .map(Path::to_path_buf)
        .collect::<Vec<_>>();
    let result = (|| {
        fs::create_dir(stage.join("incoming"))
            .map_err(|e| crate::AccountsError::io(stage.join("incoming"), e))?;
        for file in &bundle.files {
            let destination = stage.join("incoming").join(&file.path);
            create_parent_dirs(&stage.join("incoming"), &file.path)?;
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut out = options
                .open(&destination)
                .map_err(|e| crate::AccountsError::io(&destination, e))?;
            out.write_all(&file.bytes)
                .map_err(|e| crate::AccountsError::io(&destination, e))?;
            out.sync_all()
                .map_err(|e| crate::AccountsError::io(&destination, e))?;
        }
        for file in &bundle.files {
            let mut dir = stage.join("incoming");
            if let Some(parent) = file.path.parent() {
                for component in parent.components() {
                    if let Component::Normal(name) = component {
                        dir.push(name);
                        sync_dir(&dir)?;
                    }
                }
            }
        }
        sync_dir(&stage.join("incoming"))?;
        sync_dir(&stage)?;
        Ok(())
    })();
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&stage);
        return Err(error);
    }
    Ok(StagedAuthFiles {
        home,
        stage,
        allowed,
        incoming,
    })
}

/// Activates staged files after the caller has verified holder commit/fencing proof.
/// Existing allowlisted files are backed up first and restored if any promotion step fails.
pub fn promote_auth_files(staged: StagedAuthFiles) -> Result<()> {
    let backup = staged.stage.join("backup");
    fs::create_dir(&backup).map_err(|e| crate::AccountsError::io(&backup, e))?;
    let mut backed_up = Vec::new();
    let mut installed = Vec::new();
    let result = (|| {
        for relative in &staged.allowed {
            let target = staged.home.join(relative);
            if !safe_parent_dirs_exist(&staged.home, relative)? {
                continue;
            }
            match fs::symlink_metadata(&target) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(crate::AccountsError::io(&target, e)),
                Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                    return Err(auth_error("target auth path is not a regular file"));
                }
                Ok(_) => {}
            }
            let save = backup.join(relative);
            create_parent_dirs(&backup, relative)?;
            fs::rename(&target, &save).map_err(|e| crate::AccountsError::io(&target, e))?;
            backed_up.push(relative.clone());
            sync_relative_parents(&staged.home, relative)?;
            sync_relative_parents(&backup, relative)?;
        }
        sync_dir(&staged.home)?;
        sync_dir(&backup)?;
        for relative in &staged.incoming {
            let from = staged.stage.join("incoming").join(relative);
            let to = staged.home.join(relative);
            if let Some(parent) = relative.parent() {
                ensure_safe_dirs(&staged.home, parent)?;
            }
            fs::rename(&from, &to).map_err(|e| crate::AccountsError::io(&to, e))?;
            installed.push(relative.clone());
            sync_relative_parents(&staged.stage.join("incoming"), relative)?;
            sync_relative_parents(&staged.home, relative)?;
        }
        sync_dir(&staged.home)?;
        Ok(())
    })();
    if let Err(error) = result {
        let mut rollback_failed = false;
        for relative in &installed {
            let live = staged.home.join(relative);
            match fs::remove_file(&live) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => rollback_failed = true,
            }
        }
        for relative in backed_up.iter().rev() {
            let saved = backup.join(relative);
            if let Some(parent) = relative.parent()
                && ensure_safe_dirs(&staged.home, parent).is_err()
            {
                rollback_failed = true;
                continue;
            }
            if fs::rename(&saved, staged.home.join(relative)).is_err()
                || sync_relative_parents(&staged.home, relative).is_err()
                || sync_relative_parents(&backup, relative).is_err()
            {
                rollback_failed = true;
            }
        }
        if sync_dir(&staged.home).is_err() {
            rollback_failed = true;
        }
        if !rollback_failed {
            let _ = fs::remove_dir_all(&staged.stage);
        } else {
            return Err(auth_error(
                "promotion failed and rollback was incomplete; private backup preserved",
            ));
        }
        return Err(error);
    }
    fs::remove_dir_all(&staged.stage).map_err(|e| crate::AccountsError::io(&staged.stage, e))?;
    sync_dir(&staged.home)
}

/// Discards an inactive stage after a transfer abort, leaving live auth files untouched.
pub fn discard_staged_auth_files(staged: StagedAuthFiles) -> Result<()> {
    fs::remove_dir_all(&staged.stage).map_err(|e| crate::AccountsError::io(&staged.stage, e))?;
    sync_dir(&staged.home)
}

/// Removes the harness's allowlisted auth files after holder commit.
pub fn remove_auth_files(account: &AccountFile, host: &HostEnv) -> Result<()> {
    let home = resolve_home(account, host, false)?;
    let stage = create_stage_dir(&home)?;
    if let Err(error) = sync_dir(&home) {
        let _ = fs::remove_dir_all(&stage);
        return Err(error);
    }
    let backup = stage.join("backup");
    if let Err(error) = fs::create_dir(&backup) {
        let _ = fs::remove_dir_all(&stage);
        return Err(crate::AccountsError::io(&backup, error));
    }
    let mut removed = Vec::new();
    let result = (|| {
        for relative in allowed_paths(account.harness) {
            if !safe_parent_dirs_exist(&home, relative)? {
                continue;
            }
            let path = home.join(relative);
            match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(crate::AccountsError::io(&path, e)),
                Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                    return Err(auth_error("auth path is not a regular file"));
                }
                Ok(_) => {
                    create_parent_dirs(&backup, relative)?;
                    let saved = backup.join(relative);
                    fs::rename(&path, &saved).map_err(|e| crate::AccountsError::io(&path, e))?;
                    removed.push(relative.to_path_buf());
                    sync_relative_parents(&home, relative)?;
                    sync_relative_parents(&backup, relative)?;
                }
            }
        }
        sync_dir(&home)?;
        sync_dir(&backup)
    })();
    if let Err(error) = result {
        let mut restore_failed = false;
        for relative in removed.iter().rev() {
            if let Some(parent) = relative.parent()
                && ensure_safe_dirs(&home, parent).is_err()
            {
                restore_failed = true;
                continue;
            }
            if fs::rename(backup.join(relative), home.join(relative)).is_err()
                || sync_relative_parents(&home, relative).is_err()
                || sync_relative_parents(&backup, relative).is_err()
            {
                restore_failed = true;
            }
        }
        if sync_dir(&home).is_err() {
            restore_failed = true;
        }
        if !restore_failed {
            let _ = fs::remove_dir_all(&stage);
        } else {
            return Err(auth_error(
                "removal failed and rollback was incomplete; private backup preserved",
            ));
        }
        return Err(error);
    }
    fs::remove_dir_all(&stage).map_err(|e| crate::AccountsError::io(&stage, e))?;
    sync_dir(&home)
}

fn allowed_paths(harness: Harness) -> Vec<&'static Path> {
    match harness {
        Harness::Codex => vec![Path::new("auth.json")],
        Harness::Claude => vec![Path::new(".credentials.json")],
        Harness::Opencode => vec![Path::new("auth.json"), Path::new("data/opencode/auth.json")],
        Harness::Agy => vec![
            Path::new(".gemini/oauth_creds.json"),
            Path::new(".gemini/google_accounts.json"),
        ],
    }
}

fn is_allowed_path(path: &Path) -> bool {
    !path.is_absolute()
        && path.components().all(|c| matches!(c, Component::Normal(_)))
        && [
            Harness::Codex,
            Harness::Claude,
            Harness::Opencode,
            Harness::Agy,
        ]
        .into_iter()
        .any(|h| allowed_paths(h).contains(&path))
}

fn resolve_home(account: &AccountFile, host: &HostEnv, create: bool) -> Result<PathBuf> {
    let configured = host.expand(&account.home)?;
    if create {
        fs::create_dir_all(&configured).map_err(|e| crate::AccountsError::io(&configured, e))?;
    }
    let home = configured
        .canonicalize()
        .map_err(|e| crate::AccountsError::io(&configured, e))?;
    Ok(home)
}

fn create_stage_dir(home: &Path) -> Result<PathBuf> {
    loop {
        let n = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
        let path = home.join(format!(".so-auth-stage-{}-{n}", std::process::id()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => {
                return Ok(path);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(crate::AccountsError::io(&path, e)),
        }
    }
}

fn create_parent_dirs(root: &Path, relative: &Path) -> Result<()> {
    if let Some(parent) = relative.parent() {
        let mut current = root.to_path_buf();
        for component in parent.components() {
            let Component::Normal(name) = component else {
                return Err(auth_error("unsafe auth path"));
            };
            current.push(name);
            match fs::symlink_metadata(&current) {
                Ok(m) if m.is_dir() && !m.file_type().is_symlink() => {}
                Ok(_) => return Err(auth_error("auth parent path is not a directory")),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    fs::create_dir(&current).map_err(|e| crate::AccountsError::io(&current, e))?
                }
                Err(e) => return Err(crate::AccountsError::io(&current, e)),
            }
        }
    }
    Ok(())
}

fn safe_parent_dirs_exist(root: &Path, relative: &Path) -> Result<bool> {
    let Some(parent) = relative.parent() else {
        return Ok(true);
    };
    let mut current = root.to_path_buf();
    for component in parent.components() {
        let Component::Normal(name) = component else {
            return Err(auth_error("unsafe auth path"));
        };
        current.push(name);
        match fs::symlink_metadata(&current) {
            Ok(m) if m.is_dir() && !m.file_type().is_symlink() => {}
            Ok(_) => return Err(auth_error("auth parent path is not a directory")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(crate::AccountsError::io(&current, e)),
        }
    }
    Ok(true)
}

fn ensure_safe_dirs(root: &Path, relative: &Path) -> Result<()> {
    create_parent_dirs(root, &relative.join("placeholder"))
}

fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| crate::AccountsError::io(path, e))
}

fn sync_relative_parents(root: &Path, relative: &Path) -> Result<()> {
    let mut dir = root.to_path_buf();
    if let Some(parent) = relative.parent() {
        for component in parent.components() {
            let Component::Normal(name) = component else {
                return Err(auth_error("unsafe auth path"));
            };
            dir.push(name);
            sync_dir(&dir)?;
        }
    }
    sync_dir(root)
}

fn auth_error(reason: &str) -> crate::AccountsError {
    crate::AccountsError::AuthFiles(reason.to_string())
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use so_core::{AccountFile, Harness, Platform};

    use crate::{
        HostEnv,
        auth_files::{
            AuthFileBundle, discard_staged_auth_files, promote_auth_files, read_auth_files,
            remove_auth_files, stage_auth_files,
        },
    };

    fn account(harness: Harness, home: &str) -> AccountFile {
        AccountFile::new("fixture", harness, home, "fixture").unwrap()
    }

    fn host(home: &std::path::Path) -> HostEnv {
        HostEnv {
            home: home.to_path_buf(),
            path_var: None,
            platform: Platform::Linux,
        }
    }

    #[test]
    fn reads_only_the_harness_allowlist_and_round_trips_bytes_privately() {
        let source = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();
        std::fs::write(
            source.path().join("auth.json"),
            b"fixture credential\0bytes",
        )
        .unwrap();
        std::fs::write(source.path().join("unrelated"), b"leave me").unwrap();
        let bundle = read_auth_files(&account(Harness::Codex, "~"), &host(source.path())).unwrap();
        let staged = stage_auth_files(
            &account(Harness::Codex, "~/.codex-fixture"),
            &host(target.path()),
            bundle,
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&staged.stage)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert!(!target.path().join(".codex-fixture/auth.json").exists());
        promote_auth_files(staged).unwrap();
        let installed = target.path().join(".codex-fixture/auth.json");
        assert_eq!(
            std::fs::read(&installed).unwrap(),
            b"fixture credential\0bytes"
        );
        assert_eq!(
            std::fs::metadata(installed).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(!target.path().join(".codex-fixture/unrelated").exists());
    }

    #[test]
    fn allowlists_are_exact_and_optional_files_are_preserved() {
        let source = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(source.path().join("data/opencode")).unwrap();
        std::fs::write(source.path().join("auth.json"), b"one").unwrap();
        std::fs::write(source.path().join("data/opencode/auth.json"), b"two").unwrap();
        std::fs::write(source.path().join("data/opencode/other"), b"no").unwrap();
        let bundle =
            read_auth_files(&account(Harness::Opencode, "~"), &host(source.path())).unwrap();
        assert_eq!(bundle.len(), 2);
    }

    #[test]
    fn symlinks_and_oversize_files_fail_without_exposing_bytes() {
        let home = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("credential"), b"fixture secret value").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            outside.path().join("credential"),
            home.path().join("auth.json"),
        )
        .unwrap();
        let error = read_auth_files(&account(Harness::Codex, "~"), &host(home.path())).unwrap_err();
        assert!(!format!("{error:?}{error}").contains("fixture secret value"));

        let too_big = tempfile::tempdir().unwrap();
        std::fs::write(too_big.path().join("auth.json"), vec![b'x'; 1_048_577]).unwrap();
        assert!(read_auth_files(&account(Harness::Codex, "~"), &host(too_big.path())).is_err());
    }

    #[test]
    fn invalid_received_paths_are_rejected() {
        assert!(
            AuthFileBundle::from_files(vec![("../auth.json".into(), b"secret".to_vec())]).is_err()
        );
        assert!(
            AuthFileBundle::from_files(vec![("config.toml".into(), b"secret".to_vec())]).is_err()
        );
        assert!(
            !format!(
                "{:?}",
                AuthFileBundle::from_files(vec![("auth.json".into(), b"secret".to_vec())]).unwrap()
            )
            .contains("secret")
        );
    }

    #[test]
    fn failed_stage_or_promotion_preserves_existing_target_files() {
        let target = tempfile::tempdir().unwrap();
        let account = account(Harness::Codex, "~/.codex-fixture");
        let home = target.path().join(".codex-fixture");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("auth.json"), b"existing fixture").unwrap();
        let bundle =
            AuthFileBundle::from_files(vec![("auth.json".into(), b"new fixture".to_vec())])
                .unwrap();
        let staged = stage_auth_files(&account, &host(target.path()), bundle).unwrap();
        assert_eq!(
            std::fs::read(home.join("auth.json")).unwrap(),
            b"existing fixture"
        );
        promote_auth_files(staged).unwrap();
        assert_eq!(
            std::fs::read(home.join("auth.json")).unwrap(),
            b"new fixture"
        );
        remove_auth_files(&account, &host(target.path())).unwrap();
        assert!(!home.join("auth.json").exists());
    }

    #[test]
    fn discarding_inactive_stage_keeps_existing_credentials_unchanged() {
        let target = tempfile::tempdir().unwrap();
        let account = account(Harness::Codex, "~/.codex-fixture");
        let home = target.path().join(".codex-fixture");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("auth.json"), b"live fixture").unwrap();
        let staged = stage_auth_files(
            &account,
            &host(target.path()),
            AuthFileBundle::from_files(vec![("auth.json".into(), b"incoming fixture".to_vec())])
                .unwrap(),
        )
        .unwrap();
        discard_staged_auth_files(staged).unwrap();
        assert_eq!(
            std::fs::read(home.join("auth.json")).unwrap(),
            b"live fixture"
        );
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 1);
    }

    #[test]
    fn promotion_failure_restores_every_preexisting_file() {
        let target = tempfile::tempdir().unwrap();
        let account = account(Harness::Opencode, "~/.opencode-fixture");
        let home = target.path().join(".opencode-fixture");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("auth.json"), b"old one").unwrap();
        let outside = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), home.join("data")).unwrap();
        let bundle = AuthFileBundle::from_files(vec![
            ("auth.json".into(), b"new one".to_vec()),
            ("data/opencode/auth.json".into(), b"new two".to_vec()),
        ])
        .unwrap();
        let staged = stage_auth_files(&account, &host(target.path()), bundle).unwrap();
        assert!(promote_auth_files(staged).is_err());
        assert_eq!(std::fs::read(home.join("auth.json")).unwrap(), b"old one");
        assert!(
            home.join("data")
                .symlink_metadata()
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn failed_removal_restores_files_and_never_follows_nested_symlink() {
        let target = tempfile::tempdir().unwrap();
        let account = account(Harness::Opencode, "~/.opencode-fixture");
        let home = target.path().join(".opencode-fixture");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("auth.json"), b"live fixture").unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("auth.json"), b"outside fixture").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), home.join("data")).unwrap();
        assert!(remove_auth_files(&account, &host(target.path())).is_err());
        assert_eq!(
            std::fs::read(home.join("auth.json")).unwrap(),
            b"live fixture"
        );
        assert_eq!(
            std::fs::read(outside.path().join("auth.json")).unwrap(),
            b"outside fixture"
        );
    }

    #[test]
    fn mid_install_failure_removes_partial_new_files_and_restores_old_files() {
        let target = tempfile::tempdir().unwrap();
        let account = account(Harness::Opencode, "~/.opencode-fixture");
        let home = target.path().join(".opencode-fixture");
        std::fs::create_dir_all(home.join("data/opencode")).unwrap();
        std::fs::write(home.join("auth.json"), b"old one").unwrap();
        std::fs::write(home.join("data/opencode/auth.json"), b"old two").unwrap();
        let bundle = AuthFileBundle::from_files(vec![
            ("auth.json".into(), b"new one".to_vec()),
            ("data/opencode/auth.json".into(), b"new two".to_vec()),
        ])
        .unwrap();
        let staged = stage_auth_files(&account, &host(target.path()), bundle).unwrap();
        std::fs::remove_file(staged.stage.join("incoming/data/opencode/auth.json")).unwrap();
        assert!(promote_auth_files(staged).is_err());
        assert_eq!(std::fs::read(home.join("auth.json")).unwrap(), b"old one");
        assert_eq!(
            std::fs::read(home.join("data/opencode/auth.json")).unwrap(),
            b"old two"
        );
    }

    #[test]
    fn configured_absolute_home_outside_host_home_is_supported() {
        let owner = tempfile::tempdir().unwrap();
        let credential_home = tempfile::tempdir().unwrap();
        std::fs::write(
            credential_home.path().join("auth.json"),
            b"fixture credential",
        )
        .unwrap();
        let account = account(Harness::Codex, credential_home.path().to_str().unwrap());
        let bundle = read_auth_files(&account, &host(owner.path())).unwrap();
        assert_eq!(bundle.len(), 1);
    }
}
