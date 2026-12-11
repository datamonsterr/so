//! Read or provision the local Operator token.
//!
//! On Unix the token file must be a private regular file owned by the current user. On
//! Windows it lives under the config directory and inherits that directory's ACL
//! (ADR-0021); the named pipe itself is owner-only.

#[cfg(unix)]
mod imp {
    use std::fs::File;
    use std::io::{self, Read};
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    use rustix::fs::{Mode, OFlags};
    use so_core::Paths;

    use crate::run_identity::{random_token, token_hash};

    fn open_directory(path: &Path) -> io::Result<File> {
        let fd = rustix::fs::open(
            path,
            OFlags::DIRECTORY | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let dir = File::from(fd);
        let meta = dir.metadata()?;
        if meta.uid() != rustix::process::geteuid().as_raw() || meta.mode() & 0o077 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "operator token directory must be owned by the current user and private",
            ));
        }
        Ok(dir)
    }

    pub(crate) fn read(paths: &Paths) -> io::Result<String> {
        let path = paths.operator_token();
        let dir = open_directory(path.parent().unwrap_or(&paths.config_dir))?;
        let fd = rustix::fs::openat(
            &dir,
            path.file_name().unwrap_or_default(),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?;
        let file = File::from(fd);
        let meta = file.metadata()?;
        if !meta.is_file()
            || meta.mode() & 0o7777 != 0o600
            || meta.uid() != rustix::process::geteuid().as_raw()
            || meta.nlink() != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "operator token must be a regular file owned by the current user with mode 0600 and one link",
            ));
        }
        let mut token = String::new();
        file.take(65).read_to_string(&mut token)?;
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "operator token must contain 64 hex characters",
            ));
        }
        Ok(token)
    }

    /// The caller holds the supervisor's single-instance lock while provisioning the file.
    pub(crate) fn load_or_create_hash(paths: &Paths) -> crate::Result<[u8; 32]> {
        match read(paths) {
            Ok(token) => return Ok(token_hash(&token)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let path = paths.operator_token();
        let dir = path.parent().unwrap_or(&paths.config_dir);
        so_core::fsutil::create_private_dirs(dir)?;
        open_directory(dir)?;
        let token = random_token()?;
        so_core::fsutil::write_file_atomic(&path, token.as_bytes())?;
        Ok(token_hash(&token))
    }
}

#[cfg(windows)]
mod imp {
    use std::io;

    use so_core::Paths;

    use crate::run_identity::{random_token, token_hash};

    fn valid(token: &str) -> bool {
        token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit())
    }

    pub(crate) fn read(paths: &Paths) -> io::Result<String> {
        let raw = std::fs::read_to_string(paths.operator_token())?;
        let token = raw.trim().to_string();
        if !valid(&token) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "operator token must contain 64 hex characters",
            ));
        }
        Ok(token)
    }

    /// The caller holds the supervisor's single-instance lock while provisioning the file.
    pub(crate) fn load_or_create_hash(paths: &Paths) -> crate::Result<[u8; 32]> {
        match read(paths) {
            Ok(token) => return Ok(token_hash(&token)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let path = paths.operator_token();
        let dir = path.parent().unwrap_or(&paths.config_dir);
        so_core::fsutil::create_private_dirs(dir)?;
        let token = random_token()?;
        so_core::fsutil::write_file_atomic(&path, token.as_bytes())?;
        Ok(token_hash(&token))
    }
}

pub(crate) use imp::{load_or_create_hash, read};
