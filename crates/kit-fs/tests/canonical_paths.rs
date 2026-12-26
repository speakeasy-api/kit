#![allow(clippy::disallowed_macros)]

use kit_fs::{DiskBackend, Fs};
use std::io;
use std::sync::Arc;

#[test]
fn canonical_directory_and_nested_config() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let fs = Fs::new(Arc::new(DiskBackend));
    // On Windows canonicalize returns a verbatim path, even for short paths.
    let root = fs.canonicalize(temp.path())?;
    assert!(fs.metadata(&root)?.is_dir());
    let dir = root.join("home").join(".kit");
    let config = dir.join("config.toml");
    assert!(matches!(
        fs.read_to_string(&config),
        Err(error) if error.kind() == io::ErrorKind::NotFound
    ));
    fs.create_private_dir_all(&dir)?;
    std::fs::write(&config, "")?;
    assert_eq!(fs.read_to_string(&config)?, "");
    Ok(())
}

#[cfg(windows)]
#[test]
fn canonical_paths_still_reject_hard_linked_files() -> io::Result<()> {
    let temp = tempfile::tempdir()?;
    let fs = Fs::new(Arc::new(DiskBackend));
    let root = fs.canonicalize(temp.path())?;
    let config = root.join("config.toml");
    std::fs::write(&config, "")?;
    std::fs::hard_link(&config, root.join("alias"))?;
    assert!(matches!(
        fs.read_to_string(&config),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied
    ));
    Ok(())
}
