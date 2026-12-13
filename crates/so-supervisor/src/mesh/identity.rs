use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use iroh::SecretKey;
use rustix::fs::{Mode, OFlags};
use sha2::{Digest, Sha256};
use so_core::fsutil;

pub(super) fn machine_name(configured: Option<String>) -> String {
    configured.unwrap_or_else(|| {
        default_name(&std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default())
    })
}

pub(super) fn private_dir(dir: &Path) -> io::Result<File> {
    fsutil::create_private_dirs(dir)?;
    let fd = File::from(rustix::fs::open(
        dir,
        OFlags::DIRECTORY | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let meta = fd.metadata()?;
    if meta.mode() & 0o7777 != 0o700 || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Mesh directory must be owned by the current user with mode 0700",
        ));
    }
    Ok(fd)
}

pub(super) fn invite_seal_key(key: &SecretKey) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"so-mesh-invite-seal-v1");
    hasher.update(key.to_bytes());
    hasher.finalize().into()
}

pub(super) fn read_regular_file(path: &Path) -> io::Result<String> {
    let mut file = File::from(rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Mesh file must be a regular file",
        ));
    }
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;
    Ok(contents)
}

pub(super) fn load_key(config_dir: &Path) -> io::Result<SecretKey> {
    let dir = config_dir.join("mesh");
    let fd = private_dir(&dir)?;
    let path = dir.join("secret.key");
    match read_key_at(&fd) {
        Ok(key) => Ok(key),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let key = SecretKey::generate();
            fsutil::write_file_atomic(&path, &key.to_bytes())?;
            Ok(key)
        }
        Err(err) => Err(err),
    }
}

/// Reads an existing identity for fencing. A launch never creates or replaces a key.
pub(super) fn read_key(config_dir: &Path) -> io::Result<SecretKey> {
    let dir = File::from(rustix::fs::open(
        config_dir.join("mesh"),
        OFlags::DIRECTORY | OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    read_key_at(&dir)
}

fn read_key_at(dir: &File) -> io::Result<SecretKey> {
    let mut file = File::from(rustix::fs::openat(
        dir,
        "secret.key",
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    let meta = file.metadata()?;
    if !meta.is_file()
        || meta.mode() & 0o7777 != 0o600
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.nlink() != 1
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Machine key must be a private regular file with mode 0600",
        ));
    }
    if meta.len() != 32 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Machine key length",
        ));
    }
    let mut bytes = [0; 32];
    file.read_exact(&mut bytes)?;
    Ok(SecretKey::from_bytes(&bytes))
}

fn default_name(hostname: &str) -> String {
    let mut name = hostname
        .trim()
        .chars()
        .take(32)
        .map(|c| match c {
            'a'..='z' | '0'..='9' | '-' => c,
            'A'..='Z' => c.to_ascii_lowercase(),
            _ => '-',
        })
        .collect::<String>();
    if name.is_empty() {
        return "machine".into();
    }
    if !name.starts_with(|c: char| c.is_ascii_lowercase()) {
        name.truncate(31);
        name.insert(0, 'm');
    }
    name
}
