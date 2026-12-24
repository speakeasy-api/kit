use super::*;
use std::sync::atomic::AtomicBool;

impl FileStore {
    fn import_wav(&self, session: &str, bytes: &[u8]) -> Result<FileReference> {
        let stage = tempfile::NamedTempFile::new().unwrap();
        disk::write(stage.path(), bytes).unwrap();
        let pending = self.import_staged_wav(session, stage.path(), &AtomicBool::new(false))?;
        let file = pending.reference.clone();
        pending.commit();
        Ok(file)
    }
}

fn pcm16() -> Vec<u8> {
    // Ten milliseconds of stereo silence, 48 kHz.
    let mut wav = b"RIFF\xa4\x07\0\0WAVEfmt \x10\0\0\0\x01\0\x02\0\x80\xbb\0\0\0\xee\x02\0\x04\0\x10\0data\x80\x07\0\0".to_vec();
    wav.resize(1964, 0);
    wav
}

#[test]
fn wav_round_trips_privately_and_never_delivers_image_or_audio_parts() {
    let f = Fixture::new();
    let bytes = pcm16();
    let reference = f.store.import_wav("session", &bytes).unwrap();
    let encoded = json!(reference);
    let export = Path::new(encoded["path"].as_str().unwrap());
    assert!(export.is_absolute());
    assert_eq!(export.extension().unwrap(), "wav");
    assert_eq!(disk::read(export).unwrap(), bytes);
    assert_eq!(encoded["mime_type"], "audio/wav");
    assert_eq!(encoded["size_bytes"], bytes.len());
    assert!(encoded.get("image").is_none());
    assert_eq!(
        encoded["audio"],
        json!({"channels":2,"sample_rate":48000,"bits_per_sample":16,"frames":480,"duration_ms":10})
    );
    let decoded = FileReference::from_value(&encoded).unwrap();
    assert_eq!(reference, decoded);
    assert!(f.store.resolve("session", &decoded).is_err());
    assert!(
        f.store
            .import_bytes("session", "image.png", &bytes, None)
            .is_err()
    );
    assert!(f.store.selected_parts("other", &encoded, None).is_err());
    disk::remove_file(export).unwrap();
    let reopened = FileStore {
        base: f.store.base.clone(),
    };
    let parts = reopened.selected_parts("session", &encoded, None).unwrap();
    assert!(
        matches!(parts.as_slice(),[Part::Text(label)] if label.text.contains(export.to_str().unwrap()))
    );
    assert_eq!(disk::read(export).unwrap(), bytes);
    disk::write(export, b"user edit").unwrap();
    reopened.verify_wav("session", &reference).unwrap();
    assert_eq!(disk::read(export).unwrap(), bytes);
    assert!(
        disk::read_dir(export.parent().unwrap())
            .unwrap()
            .flatten()
            .any(|f| disk::read(f.path()).unwrap() == b"user edit")
    );
    let mixed = f
        .select(&json!([encoded, f.import("hero.png"), encoded]))
        .unwrap();
    assert_eq!(mixed.len(), 3);
    assert!(
        matches!(&mixed[1], Part::Text(text) if text.text == "Image #1 at JSON Pointer \"/1\": hero.png")
    );
    let object = f.object(&reference);
    let mut payload = disk::read(&object).unwrap();
    *payload.last_mut().unwrap() ^= 1;
    disk::write(object, payload).unwrap();
    assert!(f.select(&encoded).is_err());
}

#[test]
fn concurrent_recovery_restores_one_export_and_preserves_each_edit_once() {
    let f = Fixture::new();
    let bytes = pcm16();
    let file = f.store.import_wav("session", &bytes).unwrap();
    let export = Path::new(file.path.as_ref().unwrap());
    let recover = || {
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    let store = FileStore {
                        base: f.store.base.clone(),
                    };
                    start.wait();
                    store.verify_wav("session", &file).unwrap();
                });
            }
        });
        assert_eq!(disk::read(export).unwrap(), bytes);
    };
    disk::remove_file(export).unwrap();
    recover();
    disk::write(export, b"user edit").unwrap();
    recover();
    let backups: Vec<_> = disk::read_dir(export.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path != export)
        .map(|path| disk::read(path).unwrap())
        .collect();
    assert_eq!(backups, [b"user edit".to_vec()]);
}

#[test]
fn rejects_conflicting_descriptors_and_forged_paths() {
    let f = Fixture::new();
    let encoded = json!(f.store.import_wav("session", &pcm16()).unwrap());
    for (field, value) in [
        ("mime_type", json!("image/png")),
        ("size_bytes", json!(wav::MAX_BYTES + 1)),
        ("size_bytes", json!(1963)),
        ("path", Value::Null),
        ("image", json!({"width":3,"height":2})),
        ("image", Value::Null),
        ("audio", Value::Null),
    ] {
        let mut changed = encoded.clone();
        changed[field] = value;
        assert!(
            serde_json::from_value::<FileReference>(changed).is_err(),
            "{field}"
        );
    }
    let mut bad = encoded.clone();
    bad["audio"]["duration_ms"] = json!(100);
    assert!(FileReference::from_value(&bad).is_err());
    let mut forged = encoded.clone();
    forged["path"] = json!(f.dir.path().canonicalize().unwrap().join("other.wav"));
    assert!(f.select(&forged).is_err());
    assert!(f.select(&json!([encoded, forged])).is_err());
}

#[test]
fn audio_budget_is_independent_of_image_limits_and_counts_unique_clips() {
    let f = Fixture::new();
    let mut full = json!(f.store.import_wav("session", &pcm16()).unwrap());
    full["size_bytes"] = json!(wav::MAX_BYTES);
    let image = f.import("hero.png");
    let selected = collect_selected_files(&json!([full, full, image]), None).unwrap();
    assert_eq!(selected.len(), 2);
    let other = f.store.import_wav("session", &pcm16()).unwrap();
    assert!(
        collect_selected_files(&json!([full, other]), None)
            .unwrap_err()
            .contains("audio")
    );
}

#[test]
fn rejects_invalid_pcm_and_handles_padded_chunks() {
    let f = Fixture::new();
    let good = pcm16();
    for (index, value) in [
        (0, 0),
        (4, 0),
        (8, 0),
        (16, 255),
        (20, 3),
        (22, 0),
        (24, 0),
        (28, 1),
        (32, 0),
        (34, 8),
        (36, 0),
        (40, 127),
        (40, 255),
    ] {
        let mut bad = good.clone();
        bad[index] = value;
        assert!(f.store.import_wav("session", &bad).is_err(), "{index}");
    }
    assert!(f.store.import_wav("session", &good[..43]).is_err());
    let mut wav = good;
    wav.splice(36..36, *b"JUNK\x01\0\0\0x\0");
    wav[4] += 10;
    f.store.import_wav("session", &wav).unwrap();
    wav[36..40].copy_from_slice(b"data");
    assert!(f.store.import_wav("session", &wav).is_err());
}

#[test]
fn distinguishes_extended_pcm_from_malformed_and_unsupported_layouts() {
    let f = Fixture::new();
    let mut extended = pcm16();
    extended[4] += 24;
    extended[16] = 40;
    extended[20..22].copy_from_slice(&0xfffe_u16.to_le_bytes());
    extended.splice(
        36..36,
        [
            22, 0, 16, 0, 3, 0, 0, 0, 1, 0, 0, 0, 0, 0, 16, 0, 128, 0, 0, 170, 0, 56, 155, 113,
        ],
    );
    let file = f.store.import_wav("session", &extended).unwrap();
    assert_eq!(
        serde_json::to_value(&file).unwrap()["audio"]["duration_ms"],
        10
    );
    extended[44] = 3;
    assert!(
        f.store
            .import_wav("session", &extended)
            .unwrap_err()
            .contains("unsupported")
    );
    let mut segmented = pcm16();
    segmented.splice(36..36, *b"LIST\x8c\x07\0\0wavl");
    segmented[4] += 12;
    assert!(
        f.store
            .import_wav("session", &segmented)
            .unwrap_err()
            .contains("unsupported WAV layout")
    );
    let mut padded = pcm16();
    padded.splice(36..36, *b"JUNK\x01\0\0\0xy");
    padded[4] += 10;
    assert!(
        f.store
            .import_wav("session", &padded)
            .unwrap_err()
            .contains("padding")
    );
}

#[test]
fn cancelled_or_invalid_staging_publishes_no_files() {
    let f = Fixture::new();
    let path = f.dir.path().join("staged");
    disk::write(&path, pcm16()).unwrap();
    assert!(
        f.store
            .import_staged_wav("session", &path, &AtomicBool::new(true))
            .unwrap_err()
            .contains("cancelled")
    );
    assert!(!f.store.session_directory("session").exists());
    assert!(f.store.import_wav("session", &[0; 44]).is_err());
    let directory = f.store.session_directory("session");
    assert_eq!(disk::read_dir(&directory).unwrap().count(), 1);
    assert_eq!(
        disk::read_dir(directory.join("exports")).unwrap().count(),
        0
    );
}

#[cfg(unix)]
#[test]
fn never_follows_symlinks_to_repair_the_export() {
    let f = Fixture::new();
    let file = f.store.import_wav("session", &pcm16()).unwrap();
    let export = file.path.as_ref().unwrap();
    disk::remove_file(export).unwrap();
    let outside = f.dir.path().join("other");
    disk::write(&outside, b"other").unwrap();
    std::os::unix::fs::symlink(&outside, export).unwrap();
    assert!(f.store.verify_wav("session", &file).is_err());
    assert_eq!(disk::read(outside).unwrap(), b"other");
}

#[tokio::test]
async fn wav_playback_path_survives_compose_spill() {
    use agentkit_core::ToolOutput;
    let dir = tempfile::tempdir().unwrap();
    let session = dir.path().to_str().unwrap();
    let store = FileStore::new(dir.path());
    let reference = store.import_wav(session, &pcm16()).unwrap();
    let path = reference.path.as_ref().unwrap();
    disk::remove_file(path).unwrap();
    let output = ToolOutput::structured(json!(["a".repeat(16000), reference, "b".repeat(16000)]));
    let value = crate::compose_output::finalize(dir.path(), session, dir.path(), output, None)
        .await
        .unwrap();
    let ToolOutput::Parts(parts) = value else {
        panic!("expected a spill and playback path")
    };
    assert_eq!(parts.len(), 2);
    assert!(matches!(&parts[0], Part::Structured(_)));
    assert!(matches!(&parts[1],Part::Text(text) if text.text.contains(path)));
    assert_eq!(disk::read(path).unwrap(), pcm16());
    assert!(dir.path().join("compose-output.json").is_file());
    disk::remove_dir_all(store.session_directory(session)).unwrap();
}
