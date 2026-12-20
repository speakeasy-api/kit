use std::{
    io,
    path::{Path, PathBuf},
};

use crate::resilient_fs as fs;

pub(crate) fn base(root: &Path) -> PathBuf {
    std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .map_or_else(
            || root.join(".kit/artifacts"),
            |home| home.join(".kit/artifacts"),
        )
}

pub(crate) fn session_directory(base: &Path, session_id: &str) -> PathBuf {
    base.join(safe_component(session_id))
}

pub(crate) fn directory(root: &Path, session_id: &str, call_id: &str) -> PathBuf {
    session_directory(&base(root), session_id).join(safe_component(call_id))
}

/// Best-effort cleanup of a deleted session's spilled artifact directory.
pub(crate) fn remove_session(root: &Path, session_id: &str) {
    remove_session_in(&base(root), session_id);
}

fn remove_session_in(base: &Path, session_id: &str) {
    if !is_real_dir(base) {
        return;
    }
    let dir = session_directory(base, session_id);
    if is_real_dir(&dir) {
        let _ = std::fs::remove_dir_all(&dir);
    }
}

fn is_real_dir(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.file_type().is_dir())
}

/// Retain the complete artifact through the same filesystem as transcripts.
/// Call from a blocking task; a returned path is readable through ArtifactTool
/// even when the backing bytes have not yet reached disk.
pub(crate) fn write(path: &Path, bytes: &[u8]) -> io::Result<PathBuf> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_private_dir_all(parent)?;
    let stem = path
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("output");
    let extension = path
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or("log");
    for attempt in 0..1000 {
        let candidate = if attempt == 0 {
            path.to_path_buf()
        } else {
            path.with_file_name(format!("{stem}-{attempt}.{extension}"))
        };
        match fs::create_new_private(&candidate, bytes) {
            Ok(()) => return Ok(candidate),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "no available artifact filename",
    ))
}

fn safe_component(value: &str) -> String {
    let prefix = value
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_'))
        .take(48)
        .collect::<String>();
    let hash = blake3::hash(value.as_bytes()).to_hex().to_string();
    format!(
        "{}-{}",
        if prefix.is_empty() { "id" } else { &prefix },
        &hash[..12]
    )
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
    use super::*;

    #[test]
    fn remove_session_in_reclaims_session_dir_and_leaves_siblings() {
        let base = tempfile::tempdir().unwrap();
        let target = session_directory(base.path(), "sess-a");
        let sibling = session_directory(base.path(), "sess-b");
        write(&target.join("call-1/output.log"), b"spilled").unwrap();
        write(&sibling.join("call-1/output.log"), b"keep").unwrap();

        remove_session_in(base.path(), "sess-a");

        assert!(!target.exists());
        assert!(sibling.join("call-1/output.log").exists());
    }

    #[cfg(unix)]
    #[test]
    fn remove_session_in_skips_symlinked_base_or_session_dir() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let real_target = temp.path().join("real");
        std::fs::create_dir_all(&real_target).unwrap();
        std::fs::write(real_target.join("keep.txt"), b"important").unwrap();

        let base = temp.path().join("artifacts");
        std::fs::create_dir_all(&base).unwrap();
        let linked_session = session_directory(&base, "sess-link");
        symlink(&real_target, &linked_session).unwrap();
        remove_session_in(&base, "sess-link");
        assert!(real_target.join("keep.txt").exists());

        let linked_base = temp.path().join("linked-base");
        symlink(&base, &linked_base).unwrap();
        let normal_session = session_directory(&base, "sess-real");
        write(&normal_session.join("call-1/output.log"), b"keep").unwrap();
        remove_session_in(&linked_base, "sess-real");
        assert!(normal_session.join("call-1/output.log").exists());
    }
}
