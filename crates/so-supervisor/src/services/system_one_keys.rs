//! SO-owned credential files are versioned so in-flight routes keep their original key.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use so_core::config::{SystemOne, SystemOneProvider};
use so_core::{Config, Paths, fsutil, new_id};

pub(super) fn directory(paths: &Paths) -> std::io::Result<PathBuf> {
    std::path::absolute(paths.config_dir.join("system-one"))
}

pub(super) fn new_file(paths: &Paths, provider: SystemOneProvider) -> std::io::Result<PathBuf> {
    Ok(directory(paths)?.join(format!("{}-{}", provider.as_str(), new_id())))
}

pub(super) fn write(path: &Path, secret: &str) -> so_core::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fsutil::create_private_dirs(parent).map_err(|e| so_core::CoreError::io(parent, e))?;
    private_directory(parent).map_err(|e| so_core::CoreError::io(parent, e))?;
    fsutil::write_atomic(path, secret.as_bytes())
}

fn private_directory(path: &Path) -> std::io::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    let private = meta.is_dir();
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::MetadataExt;
        private && meta.uid() == rustix::process::geteuid().as_raw() && meta.mode() & 0o077 == 0
    };
    if private {
        Ok(())
    } else {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    }
}

fn generated_name(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            let Some((provider, id)) = name.split_once('-') else {
                return false;
            };
            matches!(provider, "openrouter" | "cloudflare" | "typesafe")
                && id.len() == 36
                && id.as_bytes().get(14) == Some(&b'7')
                && id.bytes().enumerate().all(|(i, byte)| {
                    if matches!(i, 8 | 13 | 18 | 23) {
                        byte == b'-'
                    } else {
                        byte.is_ascii_hexdigit()
                    }
                })
        })
}

pub(super) fn remove_generated(path: &Path) {
    let Some(parent) = path.parent() else { return };
    if !generated_name(path) || private_directory(parent).is_err() {
        return;
    }
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    let owned_file = meta.is_file();
    #[cfg(unix)]
    let owned_file = {
        use std::os::unix::fs::MetadataExt;
        owned_file && meta.uid() == rustix::process::geteuid().as_raw() && meta.nlink() == 1
    };
    if owned_file && std::fs::remove_file(path).is_err() {
        tracing::warn!("could not retire a System One credential file");
    }
}

/// A route snapshot keeps this alive until it has finished using the reference in its config.
/// A lease for the currently active generation leaves the persisted file alone at shutdown.
pub(crate) struct ManagedKey {
    path: PathBuf,
    retired: AtomicBool,
}

impl ManagedKey {
    pub(crate) fn capture(paths: &Paths, settings: Option<&SystemOne>) -> Option<Arc<Self>> {
        let file = PathBuf::from(settings?.key_file.as_deref()?);
        let dir = directory(paths).ok()?;
        (file.parent() == Some(dir.as_path()) && generated_name(&file)).then(|| {
            Arc::new(Self {
                path: file,
                retired: AtomicBool::new(false),
            })
        })
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Relaxed);
    }
}

impl Drop for ManagedKey {
    fn drop(&mut self) {
        if *self.retired.get_mut() {
            remove_generated(&self.path);
        }
    }
}

/// Called under the supervisor lock, before accepting requests. This also collects any file
/// left by a process that died between writing a key and committing or updating the config.
pub(crate) fn prune_after_restart(paths: &Paths, running: Option<&SystemOne>) {
    let (Ok(dir), Ok(disk)) = (directory(paths), Config::load(paths)) else {
        return;
    };
    if private_directory(&dir).is_err() {
        return;
    }
    let running = running
        .and_then(|settings| settings.key_file.as_deref())
        .map(Path::new);
    let persisted = disk
        .router
        .system_one
        .as_ref()
        .and_then(|settings| settings.key_file.as_deref())
        .map(Path::new);
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if Some(path.as_path()) != running && Some(path.as_path()) != persisted {
            remove_generated(&path);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn retired_key_lives_until_the_last_snapshot_releases_it() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = Paths::from_dir(tmp.path().to_owned());
        let provider = SystemOneProvider::OpenRouter;
        let file = new_file(&paths, provider).unwrap();
        write(&file, "test-secret").unwrap();
        let settings = SystemOne {
            provider,
            model: provider.default_model().into(),
            account_id: None,
            key_file: Some(file.to_string_lossy().into_owned()),
        };

        let live = ManagedKey::capture(&paths, Some(&settings)).unwrap();
        let in_flight = live.clone();
        live.retire();
        drop(live);
        assert!(file.is_file());
        drop(in_flight);
        assert!(!file.exists());
    }

    #[test]
    fn startup_prunes_only_owned_generated_files_except_the_active_key() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = Paths::from_dir(tmp.path().to_owned());
        let provider = SystemOneProvider::TypeSafe;
        let active = new_file(&paths, provider).unwrap();
        let orphan = new_file(&paths, provider).unwrap();
        let unrelated = directory(&paths).unwrap().join("notes");
        let symlink = new_file(&paths, provider).unwrap();
        write(&active, "active-test-secret").unwrap();
        write(&orphan, "orphan-test-secret").unwrap();
        std::fs::write(&unrelated, b"not generated").unwrap();
        std::os::unix::fs::symlink(&unrelated, &symlink).unwrap();
        let mut config = Config::default();
        config.router.system_one = Some(SystemOne {
            provider,
            model: provider.default_model().into(),
            account_id: None,
            key_file: Some(active.to_string_lossy().into_owned()),
        });
        config.save(&paths).unwrap();

        prune_after_restart(&paths, config.router.system_one.as_ref());
        assert!(active.is_file());
        assert!(!orphan.exists());
        assert!(unrelated.is_file());
        assert!(symlink.is_symlink());
    }
}
