//! The auth files of an account's credential home, which move between Machines (SPEC 22.5).
//!
//! Only the files listed for the harness are ever read, written or deleted. Paths come from
//! the table below, never from the wire, and a symlink is never followed.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use so_core::Harness;

use crate::error::{AccountsError, Result};

/// Largest single auth file that moves.
pub const MAX_FILE_BYTES: usize = 1 << 20;
/// Largest total of the files in one move.
pub const MAX_TOTAL_BYTES: usize = 2 << 20;
const TEMP_PREFIX: &str = ".so-move-";
const TEMP_SUFFIX: &str = ".tmp";
static COUNTER: AtomicU64 = AtomicU64::new(0);

fn fail<T>(reason: &'static str) -> Result<T> {
    Err(AccountsError::AuthFiles(reason))
}

/// The files (relative to the credential home) that hold a login, whichever exist.
pub fn auth_file_paths(harness: Harness) -> &'static [&'static str] {
    match harness {
        Harness::Codex => &["auth.json"],
        Harness::Claude => &[".credentials.json"],
        Harness::Opencode => &["auth.json", "data/opencode/auth.json"],
        Harness::Agy => &[".gemini/oauth_creds.json", ".gemini/google_accounts.json"],
    }
}

/// Accepts only a path of the harness's table, spelled exactly as in the table.
pub fn validate_path(harness: Harness, rel: &str) -> Result<()> {
    let listed = auth_file_paths(harness).contains(&rel);
    let plain = Path::new(rel)
        .components()
        .all(|part| matches!(part, Component::Normal(_)));
    if listed && plain && !rel.starts_with('/') {
        Ok(())
    } else {
        fail("path is not an auth file of the harness")
    }
}

/// One auth file. The contents are secret: `Debug` shows only the path and size.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthFile {
    pub path: String,
    pub bytes: Vec<u8>,
}

impl std::fmt::Debug for AuthFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AuthFile({}, {} bytes)", self.path, self.bytes.len())
    }
}

/// Checks table membership, uniqueness and the size limits of a set of files.
pub fn validate(harness: Harness, files: &[AuthFile]) -> Result<()> {
    let mut total = 0_usize;
    for (index, file) in files.iter().enumerate() {
        validate_path(harness, &file.path)?;
        if files[..index].iter().any(|other| other.path == file.path) {
            return fail("duplicate auth file");
        }
        if file.bytes.len() > MAX_FILE_BYTES {
            return fail("auth file is too large");
        }
        total += file.bytes.len();
    }
    if total > MAX_TOTAL_BYTES {
        return fail("auth files are too large");
    }
    Ok(())
}

/// Resolves `rel` under `home`, refusing a symlink or non-directory on the way. A missing
/// directory is created private when `create` is set, and reported as `None` otherwise.
fn parent_dir(home: &Path, rel: &str, create: bool) -> Result<Option<PathBuf>> {
    let mut dir = home.to_path_buf();
    let parts: Vec<_> = Path::new(rel).components().collect();
    for part in &parts[..parts.len().saturating_sub(1)] {
        dir.push(part);
        match fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return fail("auth file directory is not a plain directory"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && create => {
                so_core::fsutil::create_private_dirs(&dir)
                    .map_err(|e| AccountsError::io(&dir, e))?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(AccountsError::io(&dir, e)),
        }
    }
    Ok(Some(dir))
}

fn leaf(rel: &str) -> &std::ffi::OsStr {
    Path::new(rel).file_name().unwrap_or_default()
}

/// Reads the auth files that exist. A symlink, a non-regular file or an oversized file is an
/// error, so nothing outside the credential home can be read through it.
pub fn collect(home: &Path, harness: Harness) -> Result<Vec<AuthFile>> {
    let mut files = Vec::new();
    for rel in auth_file_paths(harness) {
        let Some(dir) = parent_dir(home, rel, false)? else {
            continue;
        };
        let path = dir.join(leaf(rel));
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(AccountsError::io(&path, e)),
        };
        if !meta.is_file() {
            return fail("auth file is not a regular file");
        }
        if meta.len() > MAX_FILE_BYTES as u64 {
            return fail("auth file is too large");
        }
        let file = File::open(&path).map_err(|e| AccountsError::io(&path, e))?;
        // The opened file must be the one inspected, not a link swapped in between.
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let opened = file.metadata().map_err(|e| AccountsError::io(&path, e))?;
            if opened.dev() != meta.dev() || opened.ino() != meta.ino() {
                return fail("auth file changed while it was read");
            }
        }
        let mut bytes = Vec::new();
        file.take(MAX_FILE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| AccountsError::io(&path, e))?;
        if bytes.len() > MAX_FILE_BYTES {
            return fail("auth file is too large");
        }
        files.push(AuthFile {
            path: (*rel).to_owned(),
            bytes,
        });
    }
    validate(harness, &files)?;
    Ok(files)
}

fn private_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn sync_dir(dir: &Path) {
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
}

/// Installs `files` into `home`: each goes to a 0600 temporary file next to its target,
/// is fsynced, and only then are all of them renamed into place. Any failure removes the
/// temporary files and whatever was already renamed, so no partial login is left. Table
/// files absent from `files` are removed afterwards.
pub fn install(home: &Path, harness: Harness, files: &[AuthFile]) -> Result<()> {
    validate(harness, files)?;
    so_core::fsutil::create_private_dirs(home).map_err(|e| AccountsError::io(home, e))?;
    let mut staged: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut renamed: Vec<PathBuf> = Vec::new();
    let result = (|| -> Result<()> {
        for file in files {
            let dir = parent_dir(home, &file.path, true)?
                .ok_or(AccountsError::AuthFiles("missing directory"))?;
            let target = dir.join(leaf(&file.path));
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let temp = dir.join(format!(
                "{TEMP_PREFIX}{}-{n}{TEMP_SUFFIX}",
                std::process::id()
            ));
            staged.push((temp.clone(), target));
            let mut out = private_file(&temp).map_err(|e| AccountsError::io(&temp, e))?;
            out.write_all(&file.bytes)
                .and_then(|()| out.sync_all())
                .map_err(|e| AccountsError::io(&temp, e))?;
        }
        for (temp, target) in &staged {
            fs::rename(temp, target).map_err(|e| AccountsError::io(target, e))?;
            renamed.push(target.clone());
        }
        Ok(())
    })();
    if let Err(error) = result {
        for (temp, _) in &staged {
            let _ = fs::remove_file(temp);
        }
        for target in &renamed {
            let _ = fs::remove_file(target);
        }
        return Err(error);
    }
    for (_, target) in &staged {
        if let Some(dir) = target.parent() {
            sync_dir(dir);
        }
    }
    let keep: Vec<_> = files.iter().map(|file| file.path.as_str()).collect();
    for rel in auth_file_paths(harness) {
        if !keep.contains(rel) {
            remove_one(home, rel)?;
        }
    }
    Ok(())
}

fn remove_one(home: &Path, rel: &str) -> Result<()> {
    let Some(dir) = parent_dir(home, rel, false)? else {
        return Ok(());
    };
    let path = dir.join(leaf(rel));
    match fs::remove_file(&path) {
        Ok(()) => {
            sync_dir(&dir);
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(AccountsError::io(&path, e)),
    }
}

/// Deletes the auth files of the harness from `home`, and any temporary file of an
/// interrupted install. A symlink is removed itself, never followed.
pub fn remove(home: &Path, harness: Harness) -> Result<()> {
    for rel in auth_file_paths(harness) {
        remove_one(home, rel)?;
    }
    clean_temp(home, harness)
}

/// Removes temporary files left by an install that was interrupted.
pub fn clean_temp(home: &Path, harness: Harness) -> Result<()> {
    for rel in auth_file_paths(harness) {
        let Some(dir) = parent_dir(home, rel, false)? else {
            continue;
        };
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(TEMP_PREFIX)
                && name.ends_with(TEMP_SUFFIX)
                && entry.file_type().is_ok_and(|kind| !kind.is_dir())
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod auth_files_tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;

    const ALL: [Harness; 4] = [
        Harness::Codex,
        Harness::Claude,
        Harness::Opencode,
        Harness::Agy,
    ];

    fn file(path: &str, bytes: &[u8]) -> AuthFile {
        AuthFile {
            path: path.into(),
            bytes: bytes.to_vec(),
        }
    }

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn auth_files_table_matches_the_spec_for_each_harness() {
        assert_eq!(auth_file_paths(Harness::Codex), ["auth.json"]);
        assert_eq!(auth_file_paths(Harness::Claude), [".credentials.json"]);
        assert_eq!(
            auth_file_paths(Harness::Opencode),
            ["auth.json", "data/opencode/auth.json"]
        );
        assert_eq!(
            auth_file_paths(Harness::Agy),
            [".gemini/oauth_creds.json", ".gemini/google_accounts.json"]
        );
    }

    #[test]
    fn auth_files_collect_reads_exactly_the_listed_files_that_exist() {
        for harness in ALL {
            let home = tempfile::tempdir().unwrap();
            // Unlisted neighbours must never travel.
            fs::write(home.path().join("config.toml"), "other").unwrap();
            fs::write(home.path().join("history.jsonl"), "other").unwrap();
            for rel in auth_file_paths(harness) {
                let path = home.path().join(rel);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(&path, format!("secret:{rel}")).unwrap();
                fs::write(path.with_extension("bak"), "other").unwrap();
            }
            let got = collect(home.path(), harness).unwrap();
            let names: Vec<_> = got.iter().map(|f| f.path.as_str()).collect();
            assert_eq!(names, auth_file_paths(harness), "{harness:?}");
        }
    }

    #[test]
    fn auth_files_collect_skips_missing_files() {
        let home = tempfile::tempdir().unwrap();
        assert!(collect(home.path(), Harness::Opencode).unwrap().is_empty());
        fs::create_dir_all(home.path().join("data/opencode")).unwrap();
        fs::write(home.path().join("data/opencode/auth.json"), "x").unwrap();
        let got = collect(home.path(), Harness::Opencode).unwrap();
        assert_eq!(got, [file("data/opencode/auth.json", b"x")]);
    }

    #[test]
    fn auth_files_path_validation_rejects_anything_outside_the_table() {
        for bad in [
            "../auth.json",
            "/etc/passwd",
            "/auth.json",
            "./auth.json",
            "sub/../auth.json",
            "auth.json/",
            "data/opencode/auth.json",
            "",
            ".gemini/oauth_creds.json",
            "AUTH.JSON",
        ] {
            assert!(validate_path(Harness::Codex, bad).is_err(), "{bad:?}");
        }
        assert!(validate_path(Harness::Codex, "auth.json").is_ok());
        assert!(validate_path(Harness::Opencode, "data/opencode/auth.json").is_ok());
        assert!(validate_path(Harness::Claude, "auth.json").is_err());
        let traversal = [file("../escape", b"x")];
        assert!(validate(Harness::Codex, &traversal).is_err());
    }

    #[test]
    fn auth_files_validate_rejects_duplicates_and_oversize() {
        let twice = [file("auth.json", b"a"), file("auth.json", b"b")];
        assert!(validate(Harness::Codex, &twice).is_err());
        let big = [file("auth.json", &vec![0; MAX_FILE_BYTES + 1])];
        assert!(validate(Harness::Codex, &big).is_err());
        let ok = [file("auth.json", &vec![0; MAX_FILE_BYTES])];
        assert!(validate(Harness::Codex, &ok).is_ok());
        let home = tempfile::tempdir().unwrap();
        fs::write(home.path().join("auth.json"), vec![0; MAX_FILE_BYTES + 1]).unwrap();
        assert!(collect(home.path(), Harness::Codex).is_err());
    }

    #[test]
    fn auth_files_collect_never_follows_symlinks() {
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("target"), "outside secret").unwrap();
        let home = tempfile::tempdir().unwrap();
        symlink(outside.path().join("target"), home.path().join("auth.json")).unwrap();
        assert!(collect(home.path(), Harness::Codex).is_err());

        let home = tempfile::tempdir().unwrap();
        fs::create_dir(outside.path().join("dir")).unwrap();
        fs::write(outside.path().join("dir/oauth_creds.json"), "x").unwrap();
        symlink(outside.path().join("dir"), home.path().join(".gemini")).unwrap();
        assert!(collect(home.path(), Harness::Agy).is_err());
        assert!(
            install(
                home.path(),
                Harness::Agy,
                &[file(".gemini/oauth_creds.json", b"y")]
            )
            .is_err()
        );
        assert_eq!(
            fs::read(outside.path().join("dir/oauth_creds.json")).unwrap(),
            b"x"
        );
    }

    #[test]
    fn auth_files_install_writes_private_files_and_leaves_no_temp_files() {
        for harness in ALL {
            let home = tempfile::tempdir().unwrap();
            let home = home.path().join("fresh");
            let files: Vec<_> = auth_file_paths(harness)
                .iter()
                .map(|rel| file(rel, format!("secret {rel}").as_bytes()))
                .collect();
            install(&home, harness, &files).unwrap();
            for f in &files {
                let path = home.join(&f.path);
                assert_eq!(fs::read(&path).unwrap(), f.bytes);
                assert_eq!(mode(&path), 0o600);
                assert_eq!(mode(path.parent().unwrap()), 0o700);
            }
            assert_eq!(collect(&home, harness).unwrap(), files);
            let mut names = Vec::new();
            for rel in auth_file_paths(harness) {
                for e in fs::read_dir(home.join(rel).parent().unwrap()).unwrap() {
                    names.push(e.unwrap().file_name().to_string_lossy().into_owned());
                }
            }
            assert!(
                names.iter().all(|n| !n.starts_with(TEMP_PREFIX)),
                "{names:?}"
            );
        }
    }

    #[test]
    fn auth_files_install_replaces_old_files_and_drops_stale_listed_ones() {
        let home = tempfile::tempdir().unwrap();
        install(
            home.path(),
            Harness::Opencode,
            &[
                file("auth.json", b"one"),
                file("data/opencode/auth.json", b"two"),
            ],
        )
        .unwrap();
        install(
            home.path(),
            Harness::Opencode,
            &[file("auth.json", b"three")],
        )
        .unwrap();
        assert_eq!(fs::read(home.path().join("auth.json")).unwrap(), b"three");
        assert!(!home.path().join("data/opencode/auth.json").exists());
    }

    #[test]
    fn auth_files_install_failure_leaves_nothing_behind() {
        let home = tempfile::tempdir().unwrap();
        // A directory in the way makes the second rename fail after the first succeeded.
        fs::create_dir_all(home.path().join("data/opencode/auth.json/inner")).unwrap();
        let err = install(
            home.path(),
            Harness::Opencode,
            &[
                file("auth.json", b"one"),
                file("data/opencode/auth.json", b"two"),
            ],
        );
        assert!(err.is_err());
        assert!(!home.path().join("auth.json").exists());
        let temps: Vec<_> = fs::read_dir(home.path().join("data/opencode"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(temps, ["auth.json"]);
        assert!(fs::read_dir(home.path()).unwrap().all(|e| {
            !e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(TEMP_PREFIX)
        }));
    }

    #[test]
    fn auth_files_remove_deletes_only_listed_files_and_temp_leftovers() {
        let home = tempfile::tempdir().unwrap();
        fs::create_dir_all(home.path().join(".gemini")).unwrap();
        for name in [".gemini/oauth_creds.json", ".gemini/google_accounts.json"] {
            fs::write(home.path().join(name), "s").unwrap();
        }
        fs::write(home.path().join(".gemini/settings.json"), "keep").unwrap();
        fs::write(home.path().join(".gemini/.so-move-1-1.tmp"), "partial").unwrap();
        remove(home.path(), Harness::Agy).unwrap();
        let mut left: Vec<_> = fs::read_dir(home.path().join(".gemini"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(left, ["settings.json"]);
        // Removing again, or from a home that does not exist, is fine.
        remove(home.path(), Harness::Agy).unwrap();
        remove(&home.path().join("nope"), Harness::Codex).unwrap();
    }

    #[test]
    fn auth_files_remove_unlinks_a_symlink_without_touching_its_target() {
        let outside = tempfile::tempdir().unwrap();
        fs::write(outside.path().join("target"), "keep").unwrap();
        let home = tempfile::tempdir().unwrap();
        symlink(outside.path().join("target"), home.path().join("auth.json")).unwrap();
        remove(home.path(), Harness::Codex).unwrap();
        assert!(fs::symlink_metadata(home.path().join("auth.json")).is_err());
        assert_eq!(fs::read(outside.path().join("target")).unwrap(), b"keep");
    }

    #[test]
    fn auth_files_debug_never_shows_contents() {
        let f = file("auth.json", b"super-secret-token");
        let shown = format!("{f:?} {:?}", std::slice::from_ref(&f));
        assert!(!shown.contains("super-secret-token"));
        assert!(shown.contains("auth.json"));
    }
}
