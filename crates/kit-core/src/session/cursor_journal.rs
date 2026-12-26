//! One private sidecar per incarnation. The original filename remains the
//! single authority for cleanup and replacement. Snapshots remain a single
//! version 1 JSON value. Only a warm append adds checksummed batch lines.
//! Revocation always replaces the snapshot, so a torn tail can never undo it.
use super::{DurableForkCursorStore, FORK_CURSOR_STORE_VERSION, IssuedForkCursor, fs};
use std::path::Path;

#[derive(Default)]
pub(crate) struct CursorJournal {
    observer: Option<super::SessionObserver>,
    initial: Option<(fs::Fs, std::path::PathBuf)>,
    #[cfg(unix)]
    prefix: Option<Box<Prefix>>,
}

#[cfg(unix)]
struct Prefix {
    metadata: fs::Metadata,
    bytes: Vec<u8>,
    hasher: blake3::Hasher,
    entries: usize,
}

impl CursorJournal {
    pub(crate) fn attached(
        observer: &super::SessionObserver,
        store: &DurableForkCursorStore,
    ) -> Self {
        Self {
            // The first turn can race automatic title persistence. Capture
            // the guarded handle before the actor starts; the filesystem
            // still validates its lease on every mutation.
            initial: Self::target(observer, store),
            observer: Some(observer.clone()),
            ..Self::default()
        }
    }

    pub(crate) fn invalidate(&mut self) {
        #[cfg(unix)]
        {
            self.prefix = None;
        }
    }

    /// True only after a clean publication. The tracker retains dirty state
    /// on loss of authority or buffered storage, including through close.
    pub(crate) fn save(&mut self, root: &Path, store: &DurableForkCursorStore) -> bool {
        let Some(observer) = &self.observer else {
            return super::save_fork_cursors(root, store);
        };
        if observer.0.is_poisoned() {
            return false;
        }
        if let Some((filesystem, path)) = self.initial.take() {
            if self.persist(&filesystem, &path, store) {
                self.initial = Some((filesystem, path));
                return true;
            }
            // The transcript may have reconstructed under a new lease.
            // Avoid a duplicate write when the original lease is still live.
            if filesystem.require_disk(&path).is_err() {
                return false;
            }
        }
        let Some(observer) = &self.observer else {
            return false;
        };
        let Some((filesystem, path)) = Self::target(observer, store) else {
            return false;
        };
        if self.persist(&filesystem, &path, store) {
            self.initial = Some((filesystem, path));
            return true;
        }
        false
    }

    fn target(
        observer: &super::SessionObserver,
        store: &DurableForkCursorStore,
    ) -> Option<(fs::Fs, std::path::PathBuf)> {
        let mut writer = observer.0.lock().ok()?;
        if writer.session_id != store.session_id
            || writer.session_incarnation != store.session_incarnation
        {
            return None;
        }
        let path = super::fork_cursor_store_path(writer.path.parent()?, &writer.session_id);
        Some((writer.lock.sidecar_filesystem().ok()?, path))
    }

    fn persist(
        &mut self,
        filesystem: &fs::Fs,
        path: &Path,
        store: &DurableForkCursorStore,
    ) -> bool {
        #[cfg(unix)]
        if let Some(mut prefix) = self.prefix.take()
            && let Some(entries) = store.entries.get(prefix.entries..)
            && !entries.is_empty()
            && let Ok(mut record) = serde_json::to_vec(entries)
        {
            // The running checksum saves rehashing the journal, never the
            // exact on-disk comparison. Discard both on any failed append.
            let checksum = prefix.hasher.update(&record).finalize();
            let payload_len = record.len();
            record.push(b'\t');
            record.extend_from_slice(checksum.to_hex().as_bytes());
            record.push(b'\n');
            if let Ok(Some(metadata)) = filesystem.try_append_private_guarded(
                path,
                &prefix.metadata,
                &prefix.bytes,
                &record,
            ) {
                prefix.hasher.update(&record[payload_len..]);
                prefix.bytes.extend_from_slice(&record);
                prefix.metadata = metadata;
                prefix.entries = store.entries.len();
                self.prefix = Some(prefix);
                return true;
            }
        }

        let Ok(mut bytes) = serde_json::to_vec(store) else {
            return false;
        };
        bytes.push(b'\n');
        let Ok(Some(stamp)) = filesystem.replace_private_cache(path, &bytes) else {
            return false;
        };
        #[cfg(not(unix))]
        drop(stamp);
        #[cfg(unix)]
        {
            let metadata = stamp;
            if metadata.disk_identity().is_none() {
                return false;
            }
            let mut hasher = blake3::Hasher::new();
            hasher.update(&bytes);
            self.prefix = Some(Box::new(Prefix {
                hasher,
                metadata,
                bytes,
                entries: store.entries.len(),
            }));
        }
        true
    }
}

pub(super) fn decode(bytes: &[u8]) -> Option<DurableForkCursorStore> {
    read_journal(bytes).map(|(store, _)| store)
}

// Return the verified prefix length. Resume tolerates a torn append; an
// explicit downgrade must never destroy unverified bytes by overwriting them.
fn read_journal(bytes: &[u8]) -> Option<(DurableForkCursorStore, usize)> {
    let (header, tail) = parts(bytes, b'\n').unwrap_or((bytes, &[]));
    let (mut store, tail) = match serde_json::from_slice::<DurableForkCursorStore>(header) {
        Ok(store) => (store, tail),
        // Older snapshots need not have compact JSON formatting.
        Err(_) => (serde_json::from_slice(bytes).ok()?, &[][..]),
    };
    if store.version != FORK_CURSOR_STORE_VERSION {
        return None;
    }
    let mut verified = bytes.len() - tail.len();
    let mut hasher = blake3::Hasher::new();
    hasher.update(&bytes[..verified]);
    for line in tail.split_inclusive(|&byte| byte == b'\n') {
        // The newline can survive before earlier sectors. Never replay past
        // damage, even if more complete records follow it.
        let Some(frame) = line.strip_suffix(b"\n") else {
            break;
        };
        let Some((payload, checksum)) = parts(frame, b'\t') else {
            break;
        };
        let expected = hasher.clone().update(payload).finalize();
        if expected.to_hex().as_bytes() != checksum {
            break;
        }
        let batch: Vec<IssuedForkCursor> = serde_json::from_slice(payload).ok()?;
        store.entries.extend(batch);
        hasher.update(line);
        verified += line.len();
    }
    Some((store, verified))
}

pub(super) fn prepare_downgrade_in(root: &Path, directory: &Path, id: &str) -> Result<(), String> {
    super::validate_id(id)?;
    let root = fs::canonicalize(root).map_err(|e| e.to_string())?;
    let scoped = super::workspace_storage_directory(directory, &root);
    let lock = super::SessionLock::acquire(super::lock_path(&scoped, id), true)?;
    let filesystem = lock.filesystem()?;
    let authority = super::select_authority_with(
        &filesystem,
        directory,
        &root,
        id,
        false,
        false,
        super::HistoricalCapture::ValidateOnly,
    )?
    .filter(|history| history.path == super::transcript_path(&scoped, id))
    .ok_or_else(|| format!("session {id} was not found in {}", root.display()))?;
    let path = super::fork_cursor_store_path(&scoped, id);
    filesystem.require_disk(&path).map_err(|e| e.to_string())?;
    let bytes = match filesystem.read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.to_string()),
    };
    let (store, _) = read_journal(&bytes)
        .filter(|(store, verified)| {
            *verified == bytes.len()
                && store.valid_for(id, authority.session_incarnation.as_deref())
        })
        .ok_or_else(|| format!("session {id} has an invalid or incomplete cursor journal"))?;
    if serde_json::from_slice::<DurableForkCursorStore>(&bytes).is_ok() {
        return Ok(());
    }
    let snapshot = serde_json::to_vec(&store).map_err(|e| e.to_string())?;
    filesystem
        .replace_private_cache(&path, &snapshot)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("session {id} cursor snapshot is still pending"))?;
    lock.check().map_err(|e| e.to_string())
}

fn parts(bytes: &[u8], delimiter: u8) -> Option<(&[u8], &[u8])> {
    let index = bytes.iter().position(|&byte| byte == delimiter)?;
    Some((&bytes[..index], &bytes[index + 1..]))
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    clippy::disallowed_macros,
    clippy::unwrap_used
)]
mod tests {
    use super::*;

    #[test]
    fn migrate_only_complete_strict_v1_snapshots() {
        let legacy = br#"{"version":1,"session_id":"s","entries":[]}"#;
        let current = DurableForkCursorStore::empty("s", None);
        assert_eq!(decode(legacy), Some(current.clone()));
        let mut pretty = current.clone();
        pretty.version = 1;
        assert_eq!(
            decode(&serde_json::to_vec_pretty(&pretty).unwrap()),
            Some(current.clone())
        );
        assert_eq!(
            decode(&serde_json::to_vec(&current).unwrap()),
            Some(current.clone())
        );
        assert!(decode(br#"{"version":1,"version":2,"session_id":"s","entries":[]}"#).is_none());
        assert!(decode(br#"{"version":3,"session_id":"s","entries":[]}"#).is_none());
        assert_eq!(
            read_journal(&[legacy.as_slice(), b"\n[]\n"].concat())
                .unwrap()
                .1,
            legacy.len() + 1
        );
        let mut snapshot = serde_json::to_vec(&current).unwrap();
        snapshot.push(b'\n');
        assert_eq!(decode(&snapshot), Some(current));
    }

    #[cfg(unix)]
    fn entry(id: &str) -> IssuedForkCursor {
        IssuedForkCursor {
            cursor_id: id.into(),
            kind: super::super::ForkCursorKind::AfterAgentMessage,
            entity_id: format!("entity-{id}"),
            occurrence_digest: format!("digest-{id}"),
            forkable: true,
        }
    }

    #[cfg(unix)]
    #[test]
    fn warm_sidecars_cannot_publish_under_a_replacement_owner() {
        use crate::session;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("sessions");
        let opened = session::open_in(
            root.path(),
            &directory,
            "s",
            false,
            false,
            vec![agentkit_core::Item::text(
                agentkit_core::ItemKind::User,
                "question",
            )],
        )
        .unwrap();
        let observer = &opened.observer;
        let mut store = DurableForkCursorStore::empty("s", opened.session_incarnation.clone());
        let mut journal = CursorJournal::attached(observer, &store);
        store.entries.push(entry("first"));
        assert!(journal.save(root.path(), &store));
        observer.save_generated_title("Original").unwrap();

        let lock = observer.0.lock().unwrap().lock.path.clone();
        let scoped = lock.parent().unwrap();
        let cursors = session::fork_cursor_store_path(scoped, "s");
        let title = session::generated_title_path(scoped, "s");
        let previous = std::fs::read(&cursors).unwrap();
        let original = std::fs::read(&title).unwrap();
        std::fs::remove_file(&lock).unwrap();
        let winner = session::SessionLock::acquire(lock, false).unwrap();

        store.entries.push(entry("second"));
        assert!(!journal.save(root.path(), &store));
        assert!(observer.save_generated_title("Stale").is_err());
        drop((journal, opened));
        assert!(winner.check().is_ok());
        assert_eq!(std::fs::read(cursors).unwrap(), previous);
        assert_eq!(std::fs::read(title).unwrap(), original);
    }

    #[cfg(unix)]
    #[test]
    fn downgrade_is_exclusive_strict_and_preserves_ids_through_legacy_resume() {
        use crate::session;
        use agentkit_core::{Item, ItemKind};
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("sessions");
        let downgrade = || prepare_downgrade_in(root.path(), &directory, "s");
        let opened = session::open_in(
            root.path(),
            &directory,
            "s",
            false,
            false,
            vec![Item::text(ItemKind::User, "question")],
        )
        .unwrap();
        let scoped = opened
            .observer
            .metadata_watch_path()
            .unwrap()
            .parent()
            .unwrap()
            .to_owned();
        let path = session::fork_cursor_store_path(&scoped, "s");
        let mut store = DurableForkCursorStore::empty("s", opened.session_incarnation.clone());
        let mut journal = CursorJournal::attached(&opened.observer, &store);
        store.entries.push(entry("first"));
        assert!(journal.save(root.path(), &store));
        let snapshot = std::fs::read(&path).unwrap();
        let v1: DurableForkCursorStore = serde_json::from_slice(&snapshot).unwrap();
        assert_eq!(v1.version, 1);
        assert_eq!(v1, store);
        store.entries.push(entry("second"));
        assert!(journal.save(root.path(), &store));
        let bytes = std::fs::read(&path).unwrap();
        assert!(serde_json::from_slice::<DurableForkCursorStore>(&bytes).is_err());
        assert!(downgrade().is_err());
        drop((opened, journal));
        for broken in [
            [bytes.as_slice(), b"garbage\n"].concat(),
            bytes[..bytes.len() - 1].to_vec(),
            serde_json::to_vec(&DurableForkCursorStore::empty("s", Some("wrong".into()))).unwrap(),
        ] {
            std::fs::write(&path, &broken).unwrap();
            assert!(downgrade().is_err());
            assert_eq!(std::fs::read(&path).unwrap(), broken);
        }
        std::fs::write(&path, bytes).unwrap();
        downgrade().unwrap();
        let before = fs::metadata(&path).unwrap();
        downgrade().unwrap();
        assert!(before.same_identity(&fs::metadata(&path).unwrap()));
        // The original reader requires exactly one v1 JSON value. Its next
        // save must preserve the IDs that were in both journal batches.
        let legacy: DurableForkCursorStore =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(legacy.version, 1);
        assert_eq!(legacy, store);
        fs::replace_private(&path, &serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(decode(&fs::read(&path).unwrap()), Some(store));
        std::fs::remove_file(&path).unwrap();
        downgrade().unwrap();
        assert!(!path.exists());
        assert!(prepare_downgrade_in(root.path(), &directory, "unknown").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn replay_only_whole_batches_and_repair_stale_prefix_by_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.cursors.v1.json");
        let owner = fs::Fs::new(std::sync::Arc::new(fs::DiskBackend));
        let lease = owner
            .acquire_lease(
                dir.path().join("lock"),
                dir.path(),
                fs::LeaseMode::CreateNew,
            )
            .unwrap();
        let fs = owner.best_effort(4096, 100).guarded(&lease).unwrap();
        let mut journal = CursorJournal::default();
        let mut store = DurableForkCursorStore::empty("s", Some("one".into()));
        store.entries.push(entry("a"));
        journal.persist(&fs, &path, &store);
        let base = fs.read(&path).unwrap();
        let original = fs.metadata(&path).unwrap();
        let initial = store.clone();
        for id in ["b", "c"] {
            let previous = store.clone();
            let start = fs.read(&path).unwrap().len();
            store
                .entries
                .extend([entry(id), entry(&format!("{id}\n\t"))]);
            journal.persist(&fs, &path, &store);
            let bytes = fs.read(&path).unwrap();
            assert!(original.same_identity(&fs.metadata(&path).unwrap()));
            let mut torn = bytes.clone();
            torn[start + 1] ^= 1;
            assert_eq!(decode(&torn).as_ref(), Some(&previous));
            for end in start..bytes.len() {
                assert_eq!(decode(&bytes[..end]).as_ref(), Some(&previous));
            }
            assert_eq!(decode(&bytes).as_ref(), Some(&store));
        }
        let mut corrupt = fs.read(&path).unwrap();
        corrupt[base.len() + 1] ^= 1;
        assert_eq!(decode(&corrupt), Some(initial));
        fs.replace_private(&path, &base).unwrap();
        store.entries.push(entry("d"));
        journal.persist(&fs, &path, &store);
        // The replacement must also reset the running checksum.
        let repaired = fs.metadata(&path).unwrap();
        store.entries.push(entry("e"));
        assert!(journal.persist(&fs, &path, &store));
        assert!(repaired.same_identity(&fs.metadata(&path).unwrap()));
        assert_eq!(decode(&fs.read(path).unwrap()), Some(store));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_acl_revocation_blocks_cursor_journal_and_transcript_without_replacement() {
        use std::os::unix::fs::MetadataExt;
        use std::process::Command;

        // SAFETY: geteuid has no preconditions.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let user = String::from_utf8(
            Command::new("id")
                .arg("-un")
                .output()
                .expect("id -un")
                .stdout,
        )
        .expect("utf-8 username")
        .trim()
        .to_owned();

        struct AclGuard(std::path::PathBuf);
        impl Drop for AclGuard {
            fn drop(&mut self) {
                let _ = Command::new("/bin/chmod")
                    .args(["-a#", "0"])
                    .arg(&self.0)
                    .status();
            }
        }
        let apply_deny = |target: &Path, deny: &str| -> Option<AclGuard> {
            let status = Command::new("/bin/chmod")
                .arg("+a#")
                .arg("0")
                .arg(format!("user:{user} deny {deny}"))
                .arg(target)
                .status()
                .ok()?;
            status.success().then(|| AclGuard(target.to_path_buf()))
        };

        #[derive(Clone, Copy, Debug)]
        enum AclCase {
            HistoryAncestor,
            HistoryFile,
            CursorAncestor,
            CursorFile,
        }

        for case in [
            AclCase::HistoryAncestor,
            AclCase::HistoryFile,
            AclCase::CursorAncestor,
            AclCase::CursorFile,
        ] {
            let temp = tempfile::tempdir().unwrap();
            let ancestor = std::fs::canonicalize(temp.path()).unwrap().join("sessions");
            let scoped = ancestor.join("w-test");
            std::fs::create_dir_all(&scoped).unwrap();
            let transcript_path = scoped.join("s.jsonl");
            let cursor_path = scoped.join("s.cursors.v1.json");
            std::fs::write(&transcript_path, b"init\n").unwrap();

            // Use an isolated per-case Fs so ACL revocation never abandons the
            // process-global best-effort scope shared by sibling unit tests.
            let owner = fs::Fs::new(std::sync::Arc::new(fs::DiskBackend));
            let lease = owner
                .acquire_lease(scoped.join("s.lock"), &scoped, fs::LeaseMode::CreateNew)
                .unwrap();
            let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
            let transcript_file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .append(true)
                .open_in(&fs, &transcript_path)
                .unwrap();
            let mut store = DurableForkCursorStore::empty("s", Some("inc-1".into()));
            let mut journal = CursorJournal::default();

            // Two warm turns before ACL revocation.
            for turn in ["warm-1", "warm-2"] {
                assert!(matches!(
                    transcript_file
                        .try_append_guarded(
                            &lease,
                            &transcript_path,
                            format!("{turn}\n").as_bytes()
                        )
                        .unwrap(),
                    fs::GuardedAppend::Attempted(Ok(()))
                ));
                store.entries.push(entry(turn));
                assert!(journal.persist(&fs, &cursor_path, &store));
            }
            let transcript_before = std::fs::read(&transcript_path).unwrap();
            let transcript_ino = std::fs::metadata(&transcript_path).unwrap().ino();
            let cursor_before = std::fs::read(&cursor_path).unwrap();
            let cursor_ino = std::fs::metadata(&cursor_path).unwrap().ino();
            let expected_store = store.clone();

            let (target, deny) = match case {
                AclCase::HistoryAncestor | AclCase::CursorAncestor => (ancestor.as_path(), "list"),
                AclCase::HistoryFile => (transcript_path.as_path(), "write,append"),
                AclCase::CursorFile => (cursor_path.as_path(), "write,append"),
            };
            let Some(guard) = apply_deny(target, deny) else {
                // Skip if running on a filesystem without ACL support.
                return;
            };

            let transcript_res =
                transcript_file.try_append_guarded(&lease, &transcript_path, b"probe-after\n");
            store.entries.push(entry("probe-after"));
            let cursor_saved = journal.persist(&fs, &cursor_path, &store);

            drop(guard);

            match case {
                AclCase::HistoryAncestor | AclCase::CursorAncestor => {
                    assert!(
                        matches!(
                            transcript_res,
                            Ok(fs::GuardedAppend::LeaseFailed(_))
                                | Ok(fs::GuardedAppend::Attempted(Err(_)))
                        ),
                        "{case:?}: transcript append must fail under ancestor ACL deny"
                    );
                    assert!(!cursor_saved, "{case:?}: cursor persist must fail");
                    assert_eq!(std::fs::read(&transcript_path).unwrap(), transcript_before);
                    assert_eq!(
                        std::fs::metadata(&transcript_path).unwrap().ino(),
                        transcript_ino
                    );
                    assert_eq!(std::fs::read(&cursor_path).unwrap(), cursor_before);
                    assert_eq!(std::fs::metadata(&cursor_path).unwrap().ino(), cursor_ino);
                }
                AclCase::HistoryFile => {
                    assert!(
                        matches!(transcript_res, Ok(fs::GuardedAppend::Attempted(Err(_)))),
                        "history-file: transcript append must fail"
                    );
                    assert_eq!(std::fs::read(&transcript_path).unwrap(), transcript_before);
                    assert_eq!(
                        std::fs::metadata(&transcript_path).unwrap().ino(),
                        transcript_ino
                    );
                }
                AclCase::CursorFile => {
                    assert!(!cursor_saved, "cursor-file: cursor persist must fail");
                    assert_eq!(std::fs::read(&cursor_path).unwrap(), cursor_before);
                    assert_eq!(std::fs::metadata(&cursor_path).unwrap().ino(), cursor_ino);
                    // Unaffected transcript persistence must remain functional.
                    assert!(
                        matches!(transcript_res, Ok(fs::GuardedAppend::Attempted(Ok(())))),
                        "cursor-file: unaffected transcript append must still succeed"
                    );
                    assert!(
                        std::fs::read(&transcript_path)
                            .unwrap()
                            .ends_with(b"probe-after\n")
                    );
                }
            }

            // Prior history and cursor journal must survive intact.
            assert!(
                std::fs::read(&transcript_path)
                    .unwrap()
                    .starts_with(b"init\nwarm-1\nwarm-2\n")
            );
            if !matches!(case, AclCase::HistoryFile) {
                assert_eq!(
                    decode(&std::fs::read(&cursor_path).unwrap()).as_ref(),
                    Some(&expected_store)
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn repointed_session_directory_alias_does_not_keep_writing_to_old_directory() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let old_base = root.join("old");
        let new_base = root.join("new");
        let old_dir = old_base.join("sessions");
        let new_dir = new_base.join("sessions");
        let alias = root.join("alias");
        std::fs::create_dir_all(&old_dir).unwrap();
        std::fs::create_dir_all(&new_dir).unwrap();
        symlink(&old_base, &alias).unwrap();

        let alias_dir = alias.join("sessions");
        let alias_transcript = alias_dir.join("s.jsonl");
        let old_transcript = old_dir.join("s.jsonl");
        let alias_cursor = alias_dir.join("s.cursors.v1.json");
        let old_cursor = old_dir.join("s.cursors.v1.json");
        std::fs::write(&old_transcript, b"init\n").unwrap();

        let owner = fs::Fs::new(std::sync::Arc::new(fs::DiskBackend));
        let lease = owner
            .acquire_lease(
                alias_dir.join("s.lock"),
                &alias_dir,
                fs::LeaseMode::CreateNew,
            )
            .unwrap();
        let fs = owner.best_effort(16_384, 64).guarded(&lease).unwrap();
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .append(true)
            .open_in(&fs, &alias_transcript)
            .unwrap();
        let mut store = DurableForkCursorStore::empty("s", Some("inc-1".into()));
        let mut journal = CursorJournal::default();

        assert!(matches!(
            file.try_append_guarded(&lease, &alias_transcript, b"first\n")
                .unwrap(),
            fs::GuardedAppend::Attempted(Ok(()))
        ));
        store.entries.push(entry("first"));
        assert!(journal.persist(&fs, &alias_cursor, &store));

        let old_transcript_before = std::fs::read(&old_transcript).unwrap();
        let old_cursor_before = std::fs::read(&old_cursor).unwrap();

        // Repoint the configured alias while old_dir and its lock remain intact.
        std::fs::remove_file(&alias).unwrap();
        symlink(&new_base, &alias).unwrap();

        assert!(matches!(
            file.try_append_guarded(&lease, &alias_transcript, b"stale\n")
                .unwrap(),
            fs::GuardedAppend::LeaseFailed(_)
        ));
        store.entries.push(entry("stale"));
        assert!(!journal.persist(&fs, &alias_cursor, &store));

        assert_eq!(
            std::fs::read(&old_transcript).unwrap(),
            old_transcript_before
        );
        assert_eq!(std::fs::read(&old_cursor).unwrap(), old_cursor_before);
    }
}
