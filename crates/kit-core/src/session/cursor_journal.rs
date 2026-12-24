//! One private sidecar per incarnation. The original filename remains the
//! single authority for cleanup and replacement. Version 1 was one JSON value;
//! version 2 starts with a complete snapshot followed by additive batches.
//! Revocation always replaces the snapshot, so a torn tail can never undo it.
use super::{DurableForkCursorStore, FORK_CURSOR_STORE_VERSION, IssuedForkCursor, fs};
use std::path::Path;

#[derive(Default)]
pub(crate) struct CursorJournal {
    observer: Option<super::SessionObserver>,
    #[cfg(unix)]
    prefix: Option<Prefix>,
}

#[cfg(unix)]
struct Prefix {
    metadata: fs::Metadata,
    bytes: Vec<u8>,
    entries: usize,
}

impl CursorJournal {
    pub(crate) fn attached(observer: &super::SessionObserver) -> Self {
        Self {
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

    pub(crate) fn save(&mut self, root: &Path, store: &DurableForkCursorStore) {
        if super::validate_id(&store.session_id).is_err() {
            return;
        }
        let Ok(directory) = super::default_directory() else {
            return;
        };
        let scoped =
            super::workspace_storage_directory(&directory, &super::canonical_workspace(root));
        let path = super::fork_cursor_store_path(&scoped, &store.session_id);
        // Snapshots (including the first turn and revocations) retain the
        // existing replacement path. In particular, do not contend with the
        // title writer for the observer lock when no append is possible.
        let filesystem = fs::best_effort_global();
        #[cfg(unix)]
        let guarded;
        #[cfg(unix)]
        let filesystem = if self.prefix.is_some()
            && let Some(observer) = &self.observer
        {
            // Reconstruction can replace the lease. Capture current authority
            // and release the writer before I/O. A queued fallback snapshot
            // retains the same lease as the failed append through recovery.
            let Ok(writer) = observer.0.lock() else {
                return;
            };
            let Ok(current) = writer.lock.filesystem() else {
                return;
            };
            guarded = current;
            &guarded
        } else {
            filesystem
        };
        if filesystem.create_dir_all(&scoped).is_ok() {
            self.persist(filesystem, &path, store);
        }
    }

    fn persist(&mut self, filesystem: &fs::Fs, path: &Path, store: &DurableForkCursorStore) {
        #[cfg(unix)]
        if let Some(mut prefix) = self.prefix.take()
            && let Some(entries) = store.entries.get(prefix.entries..)
            && !entries.is_empty()
            && let Ok(mut record) = serde_json::to_vec(entries)
        {
            let checksum = blake3::Hasher::new()
                .update(&prefix.bytes)
                .update(&record)
                .finalize();
            record.push(b'\t');
            record.extend_from_slice(checksum.to_hex().as_bytes());
            record.push(b'\n');
            if let Ok(Some(metadata)) =
                filesystem.try_append_private(path, &prefix.metadata, &prefix.bytes, &record)
            {
                prefix.bytes.extend_from_slice(&record);
                prefix.metadata = metadata;
                prefix.entries = store.entries.len();
                self.prefix = Some(prefix);
                return;
            }
        }

        let Ok(mut bytes) = serde_json::to_vec(store) else {
            return;
        };
        bytes.push(b'\n');
        if filesystem.replace_private(path, &bytes).is_ok() {
            #[cfg(unix)]
            if let Ok(metadata) = filesystem.metadata(path)
                && metadata.disk_identity().is_some()
            {
                self.prefix = Some(Prefix {
                    metadata,
                    bytes,
                    entries: store.entries.len(),
                });
            }
        }
    }
}

pub(super) fn decode(bytes: &[u8]) -> Option<DurableForkCursorStore> {
    let Some((header, tail)) = parts(bytes, b'\n') else {
        return migrate_snapshot(bytes);
    };
    let Ok(mut store) = serde_json::from_slice::<DurableForkCursorStore>(header) else {
        return migrate_snapshot(bytes);
    };
    if store.version != FORK_CURSOR_STORE_VERSION {
        return migrate_snapshot(bytes);
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(header).update(b"\n");
    for line in tail.split_inclusive(|&byte| byte == b'\n') {
        // A batch is visible only with its commit delimiter. Never continue
        // past an invalid complete record or accept another session's suffix.
        let Some(frame) = line.strip_suffix(b"\n") else {
            break;
        };
        // A torn write can persist its newline before earlier sectors. Only
        // replay the verified prefix, even when more lines follow the damage.
        let Some((payload, checksum)) = parts(frame, b'\t') else {
            break;
        };
        if hasher
            .clone()
            .update(payload)
            .finalize()
            .to_hex()
            .as_bytes()
            != checksum
        {
            break;
        }
        let batch: Vec<IssuedForkCursor> = serde_json::from_slice(payload).ok()?;
        store.entries.extend(batch);
        hasher.update(line);
    }
    Some(store)
}

fn migrate_snapshot(bytes: &[u8]) -> Option<DurableForkCursorStore> {
    let mut store: DurableForkCursorStore = serde_json::from_slice(bytes).ok()?;
    if store.version != 1 {
        return None;
    }
    store.version = FORK_CURSOR_STORE_VERSION;
    Some(store)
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
        assert!(decode(&serde_json::to_vec(&current).unwrap()).is_none());
        assert!(decode(br#"{"version":1,"version":2,"session_id":"s","entries":[]}"#).is_none());
        assert!(decode(br#"{"version":3,"session_id":"s","entries":[]}"#).is_none());
        assert!(decode(&[legacy.as_slice(), b"\n[]\n"].concat()).is_none());
        let mut snapshot = serde_json::to_vec(&current).unwrap();
        snapshot.push(b'\n');
        assert_eq!(decode(&snapshot), Some(current));
    }

    #[cfg(unix)]
    #[test]
    fn replay_only_whole_batches_and_repair_stale_prefix_by_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.cursors.v1.json");
        let fs = fs::Fs::new(std::sync::Arc::new(fs::DiskBackend));
        let mut journal = CursorJournal::default();
        let mut store = DurableForkCursorStore::empty("s", Some("one".into()));
        let entry = |id: &str| IssuedForkCursor {
            cursor_id: id.into(),
            kind: super::super::ForkCursorKind::AfterAgentMessage,
            entity_id: format!("entity-{id}"),
            occurrence_digest: format!("digest-{id}"),
            forkable: true,
        };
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
        assert_eq!(decode(&fs.read(path).unwrap()), Some(store));
    }
}
