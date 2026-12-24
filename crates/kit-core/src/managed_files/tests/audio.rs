use super::*;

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
    assert!(
        reopened
            .selected_parts("session", &encoded, None)
            .unwrap()
            .is_empty()
    );
    let mixed = f
        .select(&json!([encoded, f.import("hero.png"), encoded]))
        .unwrap();
    assert_eq!(mixed.len(), 2);
    assert!(
        matches!(&mixed[0], Part::Text(text) if text.text == "Image #1 at JSON Pointer \"/1\": hero.png")
    );
    let object = f.object(&reference);
    let mut payload = disk::read(&object).unwrap();
    *payload.last_mut().unwrap() ^= 1;
    disk::write(object, payload).unwrap();
    assert!(f.select(&encoded).is_err());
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
