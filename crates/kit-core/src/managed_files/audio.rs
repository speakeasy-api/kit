//! PCM snapshots require disk-backed playback paths. Avoid the resilient
//! filesystem's whole-buffer write-back for large, quota-limited downloads.
use std::{
    fs::File,
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tempfile::NamedTempFile;

use super::{FileReference, FileStore, Header, MAGIC, MAX_HEADER_BYTES, Result, display, fs, wav};

fn active(cancelled: &AtomicBool) -> Result<()> {
    if cancelled.load(Ordering::Acquire) {
        return Err("Sound WAV save cancelled".into());
    }
    Ok(())
}

// Hash exactly the bytes we copy. Check the length again even for an already
// open file, since a local editor may replace or truncate an export.
fn transfer(
    mut reader: impl Read,
    mut writer: impl Write,
    size: u64,
    cancelled: &AtomicBool,
) -> Result<String> {
    let mut buffer = [0; 32 * 1024];
    let mut remaining = size;
    let mut hash = blake3::Hasher::new();
    loop {
        active(cancelled)?;
        let n = reader.read(&mut buffer).map_err(display)?;
        if n == 0 {
            break;
        }
        remaining = remaining
            .checked_sub(n as u64)
            .ok_or("WAV grew during copy")?;
        hash.update(&buffer[..n]);
        writer.write_all(&buffer[..n]).map_err(display)?;
    }
    if remaining != 0 {
        return Err("truncated WAV".into());
    }
    Ok(hash.finalize().to_hex().to_string())
}

fn private_directory(path: &Path) -> Result<()> {
    if std::fs::symlink_metadata(path).is_ok_and(|m| !m.is_dir()) {
        return Err("expected a private audio directory".into());
    }
    fs::create_private_dir_all(path).map_err(display)?;
    fs::require_disk(path).map_err(display)
}

fn sync(path: &Path) -> Result<()> {
    fs::sync_directory(path).map_err(display)?;
    fs::require_disk(path).map_err(display)
}

/// Own both newly created files until the caller publishes the recovery
/// locator. Never derive cleanup paths from a cached or supplied reference.
#[derive(Debug)]
pub(crate) struct PendingWav {
    pub(crate) reference: FileReference,
    rollback: Option<(PathBuf, PathBuf)>,
}

impl PendingWav {
    pub(crate) fn commit(mut self) {
        self.rollback = None;
    }
}

impl Drop for PendingWav {
    fn drop(&mut self) {
        if let Some((object, export)) = self.rollback.take() {
            let _ = std::fs::remove_file(export);
            let _ = std::fs::remove_file(object);
        }
    }
}

impl FileStore {
    pub(crate) fn import_staged_wav(
        &self,
        session: &str,
        path: &Path,
        cancelled: &AtomicBool,
    ) -> Result<PendingWav> {
        active(cancelled)?;
        let source = File::open(path).map_err(display)?;
        let meta = source.metadata().map_err(display)?;
        let size = meta.len();
        if !meta.is_file() || !(44..=wav::MAX_BYTES).contains(&size) {
            return Err("expected a staged WAV of at most 116 MB".into());
        }
        let directory = std::path::absolute(self.session_directory(session)).map_err(display)?;
        let mut parents = Vec::new();
        for ancestor in directory.ancestors() {
            parents.push(ancestor);
            if fs::try_exists(ancestor).map_err(display)? {
                break;
            }
        }
        let exports = directory.join("exports");
        private_directory(&directory)?;
        private_directory(&exports)?;
        let mut playback = NamedTempFile::new_in(&exports).map_err(display)?;
        let digest = transfer(source, &mut playback, size, cancelled)?;
        let audio = wav::inspect(playback.as_file_mut(), size)?;
        let id = super::file_id()?;
        let export = exports.join(format!("{id}.wav"));
        let object = directory.join(&id);
        let reference = FileReference {
            marker: "file".into(),
            version: 1,
            id,
            name: "sound.wav".into(),
            path: Some(export.to_str().ok_or("file path must be UTF-8")?.to_owned()),
            mime_type: "audio/wav".into(),
            size_bytes: size,
            image: None,
            audio: Some(audio),
        };
        reference.validate()?;
        let header = serde_json::to_vec(&Header {
            file: reference.clone(),
            digest: digest.clone(),
        })
        .map_err(display)?;
        if header.len() > MAX_HEADER_BYTES {
            return Err("managed file header is too large".into());
        }
        let mut snapshot = NamedTempFile::new_in(&directory).map_err(display)?;
        snapshot.write_all(MAGIC).map_err(display)?;
        snapshot
            .write_all(&(header.len() as u32).to_le_bytes())
            .map_err(display)?;
        snapshot.write_all(&header).map_err(display)?;
        playback.rewind().map_err(display)?;
        if transfer(&mut playback, &mut snapshot, size, cancelled)? != digest {
            return Err("WAV changed during import".into());
        }
        snapshot.as_file().sync_all().map_err(display)?;
        playback.as_file().sync_all().map_err(display)?;
        // Both files are staged until this final cancellation gate. After it,
        // commit even if the caller drops: the blocking worker indexes the
        // completed reference before relinquishing the ingestion permit.
        active(cancelled)?;
        snapshot.persist_noclobber(&object).map_err(display)?;
        if let Err(e) = playback.persist_noclobber(&export) {
            let _ = std::fs::remove_file(&object);
            return Err(display(e));
        }
        let pending = PendingWav {
            reference,
            rollback: Some((object, export)),
        };
        sync(&exports)?;
        for ancestor in parents {
            sync(ancestor)?;
        }
        Ok(pending)
    }

    pub(crate) fn verify_wav(&self, session: &str, reference: &FileReference) -> Result<()> {
        let (mut snapshot, digest) = self.open_payload(session, reference)?;
        let directory = std::path::absolute(self.session_directory(session)).map_err(display)?;
        let exports = directory.join("exports");
        let export = exports.join(format!("{}.wav", reference.id));
        if reference.audio.is_none()
            || reference.path.as_deref().map(Path::new) != Some(export.as_path())
        {
            return Err("invalid managed WAV export path".into());
        }
        let size = reference.size_bytes;
        let uncancelled = &AtomicBool::new(false);
        let start = snapshot.stream_position().map_err(display)?;
        if transfer(&mut snapshot, std::io::sink(), size, uncancelled)? != digest {
            return Err("managed audio payload is truncated or corrupt".into());
        }
        private_directory(&exports)?;
        // A playback path can disappear or change inodes during repair. Use a
        // stable sibling of the snapshot, shared by all processes, and inspect
        // the export only after the previous repair has finished publishing.
        let lock = directory.join(format!("{}.repair.lock", reference.id));
        let deadline = Instant::now() + Duration::from_secs(30);
        let _lease = loop {
            match fs::global().acquire_lease(&lock, &export, fs::LeaseMode::ExistingOrNew) {
                Ok(lease) => break lease,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(display(error)),
            }
        };
        let modified = match std::fs::symlink_metadata(&export) {
            Ok(meta) if meta.is_file() => {
                if meta.len() == size {
                    let file = fs::open_beneath(
                        &directory,
                        Path::new("exports").join(format!("{}.wav", reference.id)),
                    )
                    .map_err(display)?;
                    if transfer(file, std::io::sink(), size, uncancelled)? == digest {
                        return Ok(());
                    }
                }
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            _ => return Err("unsafe or inaccessible WAV export".into()),
        };
        let mut replacement = NamedTempFile::new_in(&exports).map_err(display)?;
        snapshot
            .seek(std::io::SeekFrom::Start(start))
            .map_err(display)?;
        if transfer(snapshot, &mut replacement, size, uncancelled)? != digest {
            return Err("managed WAV changed while repairing export".into());
        }
        replacement.as_file().sync_all().map_err(display)?;
        if modified {
            // Preserve edits in a sibling rather than overwriting user data.
            let backup = exports.join(format!("{}.edited-{}.wav", reference.id, super::file_id()?));
            std::fs::rename(&export, backup).map_err(display)?;
        }
        replacement.persist_noclobber(&export).map_err(display)?;
        sync(&exports)
    }
}
