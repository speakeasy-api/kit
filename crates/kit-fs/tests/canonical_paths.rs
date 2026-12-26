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

#[cfg(windows)]
#[test]
fn pinned_sibling_rename_respects_replace_policy() -> io::Result<()> {
    use kit_fs::Backend;

    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let staged = root.join("staged");
    let destination = root.join("設定-📁.toml");
    std::fs::write(&staged, "first")?;
    DiskBackend.rename_no_replace(&staged, &destination)?;
    std::fs::write(&staged, "second")?;
    assert!(matches!(
        DiskBackend.rename_no_replace(&staged, &destination),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists
    ));
    assert_eq!(std::fs::read_to_string(&destination)?, "first");
    DiskBackend.rename(&staged, &destination)?;
    assert_eq!(std::fs::read_to_string(&destination)?, "second");
    assert!(!staged.try_exists()?);
    Ok(())
}
