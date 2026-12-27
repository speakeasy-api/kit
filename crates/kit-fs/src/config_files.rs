//! Symlink-compatible reads for user-selected configuration and context files.

use std::{io, path::Path};

// Resolve components in filesystem order. In particular, `..` applies to the
// resolved directory, not to the lexical parent of a directory symlink. Each
// lookup uses the overlay and never requires the final target to exist on disk.
fn resolve_in(
    filesystem: &crate::resilient_fs::Fs,
    path: &Path,
    links: &mut usize,
    allow_missing: bool,
) -> io::Result<std::path::PathBuf> {
    use std::path::{Component, PathBuf};

    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut resolved = PathBuf::new();
    let mut last_known_dir = false;
    for component in absolute.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => {
                resolved.push(component.as_os_str());
                last_known_dir = false;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if !last_known_dir && !is_directory(filesystem, &resolved, false)? {
                    return Err(io::ErrorKind::NotADirectory.into());
                }
                // Popping a root has no effect, as with native path traversal.
                resolved.pop();
                last_known_dir = false;
            }
            Component::Normal(name) => {
                if !last_known_dir && !is_directory(filesystem, &resolved, allow_missing)? {
                    return Err(io::ErrorKind::NotADirectory.into());
                }
                resolved.push(name);
                let metadata = match filesystem.symlink_metadata(&resolved) {
                    Ok(metadata) => Some(metadata),
                    Err(error) if allow_missing && error.kind() == io::ErrorKind::NotFound => None,
                    Err(error) => return Err(error),
                };
                if metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata.file_type().is_symlink())
                {
                    if *links == 40 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "too many symbolic links in configuration path",
                        ));
                    }
                    *links += 1;
                    let target = filesystem.read_link(&resolved)?;
                    let target = if target.is_absolute() {
                        target
                    } else {
                        resolved
                            .parent()
                            .unwrap_or_else(|| Path::new("."))
                            .join(target)
                    };
                    resolved = resolve_in(filesystem, &target, links, allow_missing)?;
                    last_known_dir = false;
                } else {
                    last_known_dir = metadata.as_ref().is_some_and(|metadata| metadata.is_dir());
                }
            }
        }
    }
    Ok(resolved)
}

pub fn read_in(filesystem: &crate::resilient_fs::Fs, path: &Path) -> io::Result<Vec<u8>> {
    filesystem.read(resolve_in(filesystem, path, &mut 0, false)?)
}

/// Read an optional configuration source, distinguishing absence from errors.
pub fn read_optional(path: &Path) -> io::Result<Option<Vec<u8>>> {
    read_optional_in(crate::resilient_fs::global(), path)
}

pub(crate) fn read_optional_in(
    filesystem: &crate::resilient_fs::Fs,
    path: &Path,
) -> io::Result<Option<Vec<u8>>> {
    #[cfg(unix)]
    if filesystem.missing_plain_config(path)? {
        return Ok(None);
    }
    match read_in(filesystem, path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

pub fn read(path: &Path) -> io::Result<Vec<u8>> {
    read_in(crate::resilient_fs::global(), path)
}

pub fn read_to_string(path: &Path) -> io::Result<String> {
    String::from_utf8(read(path)?)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn is_directory(
    filesystem: &crate::resilient_fs::Fs,
    path: &Path,
    allow_missing: bool,
) -> io::Result<bool> {
    match filesystem.metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if allow_missing && error.kind() == io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error),
    }
}

/// Resolve links before replacing a config, allowing a new file or dangling target.
#[doc(hidden)]
pub fn resolve_for_write(path: &Path) -> io::Result<std::path::PathBuf> {
    resolve_in(crate::resilient_fs::global(), path, &mut 0, true)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::resolve_for_write;
    use std::io::ErrorKind;

    #[cfg(unix)]
    #[test]
    fn missing_config_respects_ancestor_access_and_later_symlinks() {
        use crate::resilient_fs::{DiskBackend, Fs};
        use std::fs;
        use std::os::unix::fs::{PermissionsExt, symlink};
        use std::sync::Arc;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let dir = root.join("private");
        fs::create_dir_all(dir.join("child")).unwrap();
        let path = dir.join("child/config.toml");
        let disk = Fs::new(Arc::new(DiskBackend));
        assert_eq!(super::read_optional_in(&disk, &path).unwrap(), None);
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o100)).unwrap();
        if fs::File::open(&dir).is_err() {
            assert_eq!(
                super::read_optional_in(&disk, &path).unwrap_err().kind(),
                ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        symlink("../target", &path).unwrap();
        assert_eq!(super::read_optional_in(&disk, &path).unwrap(), None);
        fs::write(dir.join("target"), b"settings").unwrap();
        assert_eq!(
            super::read_optional_in(&disk, &path).unwrap().unwrap(),
            b"settings"
        );
    }

    #[test]
    fn write_resolution_rejects_missing_directory_before_parent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing/../config.toml");

        assert_eq!(
            resolve_for_write(&path).unwrap_err().kind(),
            ErrorKind::NotFound
        );
        assert!(!dir.path().join("missing").exists());
        assert!(!dir.path().join("config.toml").exists());
    }
}
