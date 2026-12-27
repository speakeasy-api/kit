use super::*;
use serde_json::json;

fn block(name: &str, id: &str, mime: &str) -> Value {
    json!({"type":"resource_link", "name":name, "uri":format!("sediment://{id}"), "mimeType":mime,"size":100,"_meta":{"openai/downloadUrl":"https://sdmnttest.oaiusercontent.com/clip?signature=PRIVATE"}})
}

#[test]
fn skips_bad_candidates_and_checks_metadata_for_each_link() {
    let mut invalid = block("bad.wav", "wrong", "audio/wav");
    invalid["size"] = (MAX_WAV + 1).into();
    let raw = json!({"content":[
        invalid,
        block("bad.dat","invalid_wav","audio/wav"),
        block("ok.WAV","wav","Audio/WaV ; rate=48000"),
        block("notes.bin","unrelated","application/octet-stream"),
        block("ok.latents","state","APPLICATION/Octet-Stream; charset=binary"),
    ]});
    assert_eq!(Link::wav(&raw).unwrap().unwrap().file_id, "wav");
    assert_eq!(Link::continuation(&raw).unwrap()["file_id"], "state");
}

#[test]
fn accepts_untyped_wav_for_content_validation_but_requires_state_metadata() {
    let mut wav = block("audio.wav", "clip", "audio/wav");
    let mut state = block("clip.dat", "state", "application/octet-stream");
    for field in ["size", "mimeType"] {
        wav.as_object_mut().unwrap().remove(field);
        state.as_object_mut().unwrap().remove(field);
        let raw = json!({"content":[state,wav]});
        assert!(Link::continuation(&raw).is_none());
        let link = Link::wav(&raw).unwrap().unwrap();
        assert_eq!(link.file_id, "clip");
        assert_eq!(link.size, None);
    }
}

fn response(status: u16, body: Vec<u8>) -> reqwest::Response {
    reqwest::Response::from(
        axum::http::Response::builder()
            .status(status)
            .body(body)
            .unwrap(),
    )
}

#[tokio::test]
async fn staging_removes_temporary_files_and_rejects_partial_or_mismatched_downloads() {
    let download = |status| response(status, b"RIFF".to_vec());
    for size in [Some(4), None] {
        let temp = stage(download(200), size).await.unwrap();
        let path = temp.to_path_buf();
        assert_eq!(std::fs::read(&path).unwrap(), b"RIFF");
        drop(temp);
        assert!(!path.exists());
    }
    for size in [3, 5] {
        assert!(stage(download(200), Some(size)).await.is_err());
    }
    for status in [206, 307, 500] {
        assert!(stage(download(status), None).await.is_err());
    }
    assert!(stage(response(200, vec![]), None).await.is_err());
}

#[tokio::test]
async fn cached_wav_survives_export_loss_and_rotating_links_but_not_scope_changes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let session = root.to_str().unwrap();
    let clip = CachedClip::new(root, session, "account", Some("task"), "clip");
    // A single silent 48 kHz PCM16 frame.
    let bytes = b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80\xbb\0\0\0\x77\x01\0\x02\0\x10\0data\x02\0\0\0\0\0";
    let temp = stage(response(200, bytes.to_vec()), None).await.unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    drop(CancelOnDrop(Arc::clone(&flag)));
    assert!(clip.publish(&temp, &flag).is_err());
    assert!(clip.reopen(None).unwrap().is_none());
    let first = clip.publish(&temp, &AtomicBool::new(false)).unwrap();
    let path = Path::new(first["path"].as_str().unwrap());
    std::fs::remove_file(path).unwrap();
    std::fs::create_dir(path).unwrap();
    assert!(clip.reopen(None).is_err());
    std::fs::remove_dir(path).unwrap();
    let mut raw = json!({"content":[block("clip.wav","clip","audio/wav")]});
    raw["content"][0]["size"] = bytes.len().into();
    // Keep even a regressed cache miss offline: this URL cannot be fetched.
    let mut link = Link::wav(&raw).unwrap().unwrap();
    link.url = Url::parse("about:blank").unwrap();
    let second = deliver(link, root, session, "account", Some("task"))
        .await
        .unwrap();
    assert_eq!(first["id"], second["id"]);
    assert_eq!(
        std::fs::read(second["path"].as_str().unwrap()).unwrap(),
        bytes
    );
    assert!(clip.reopen(Some(1)).is_err());
    for foreign in [
        CachedClip::new(root, "other", "account", Some("task"), "clip"),
        CachedClip::new(root, session, "other", Some("task"), "clip"),
        CachedClip::new(root, session, "account", Some("other"), "clip"),
        CachedClip::new(root, session, "account", Some("task"), "other"),
    ] {
        assert!(foreign.reopen(None).unwrap().is_none());
    }
    // A directory at the locator destination makes the final atomic rename
    // fail. The import must not leak a second private snapshot or export.
    let blocked = CachedClip::new(root, session, "account", Some("task"), "blocked");
    std::fs::create_dir(blocked.directory.join(&blocked.key)).unwrap();
    let exports = path.parent().unwrap();
    let snapshots = exports.parent().unwrap();
    let counts = || {
        (
            std::fs::read_dir(exports).unwrap().count(),
            std::fs::read_dir(snapshots).unwrap().count(),
        )
    };
    let before = counts();
    let raced = clip.publish(&temp, &AtomicBool::new(false)).unwrap();
    assert_eq!(raced["id"], first["id"]);
    assert_eq!(counts(), before);
    assert!(blocked.publish(&temp, &AtomicBool::new(false)).is_err());
    assert_eq!(counts(), before);
    std::fs::remove_dir(blocked.directory.join(&blocked.key)).unwrap();
    let recovered = blocked.publish(&temp, &AtomicBool::new(false)).unwrap();
    assert_eq!(blocked.reopen(None).unwrap(), Some(recovered));
    let locator = clip.directory.join(&clip.key);
    let stored = std::fs::read_to_string(&locator).unwrap();
    assert!(!stored.contains("PRIVATE"));
    assert!(!stored.contains("https://"));
    std::fs::write(locator, b"not a file reference").unwrap();
    assert!(clip.reopen(None).is_err());
}
