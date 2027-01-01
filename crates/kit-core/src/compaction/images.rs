//! Bounded checkpoint entries, with image references in part order.
use std::{borrow::Cow, sync::Arc};

use agentkit_core::{DataRef, Item, Modality, Part, SessionId, TurnCancellation};
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};

use super::{
    USER_MESSAGE_PREFIX, USER_MESSAGES_HEADER, checkpoint_messages, is_compaction_summary,
};
use crate::{
    managed_files::{CheckpointImage, FileStore, MAX_CHECKPOINT_SOURCE_BYTES as MAX_SOURCE_BYTES},
    protocols::acp::ORIGINAL_COMMAND,
};

const MAX_REFERENCE_BYTES: usize = 2048;
const MAX_ENCODED_BYTES: usize = MAX_SOURCE_BYTES.div_ceil(3) * 4;
const UNAVAILABLE: &str = "[image unavailable]";

fn percent_bytes(payload: &str, limit: usize) -> Option<Cow<'_, [u8]>> {
    if payload.len() > limit * 3 {
        return None;
    }
    if !payload.contains('%') {
        return (payload.len() <= limit).then_some(Cow::Borrowed(payload.as_bytes()));
    }
    let mut bytes = payload.bytes();
    let mut decoded = Vec::with_capacity(payload.len().min(limit));
    while let Some(byte) = bytes.next() {
        if decoded.len() == limit {
            return None;
        }
        decoded.push(if byte == b'%' {
            let hi = char::from(bytes.next()?).to_digit(16)?;
            let lo = char::from(bytes.next()?).to_digit(16)?;
            (hi * 16 + lo) as u8
        } else {
            byte
        });
    }
    Some(Cow::Owned(decoded))
}

fn inline_bytes(data: &DataRef) -> Option<Cow<'_, [u8]>> {
    let mut encoded = match data {
        DataRef::InlineBytes(bytes) => {
            return (bytes.len() <= MAX_SOURCE_BYTES).then_some(Cow::Borrowed(bytes.as_slice()));
        }
        DataRef::InlineText(text) | DataRef::Uri(text) if super::is_data_url(text) => {
            let (header, payload) = text.split_once(',')?;
            let payload = payload.split('#').next()?;
            if !header
                .rsplit_once(';')
                .is_some_and(|(_, flag)| flag.trim().eq_ignore_ascii_case("base64"))
            {
                return percent_bytes(payload, MAX_SOURCE_BYTES);
            }
            percent_bytes(payload, MAX_ENCODED_BYTES)?
        }
        DataRef::InlineText(text) if text.len() <= MAX_ENCODED_BYTES => {
            Cow::Borrowed(text.as_bytes())
        }
        _ => return None,
    };
    if encoded.iter().any(u8::is_ascii_whitespace) {
        encoded.to_mut().retain(|b| !b.is_ascii_whitespace());
    }
    let engine = if encoded.ends_with(b"=") {
        &STANDARD
    } else {
        &STANDARD_NO_PAD
    };
    let bytes = engine.decode(encoded).ok()?;
    (bytes.len() <= MAX_SOURCE_BYTES).then_some(Cow::Owned(bytes))
}

fn image_type(mime: &str) -> Option<&str> {
    let essence = mime.split(';').next()?.trim();
    let (kind, subtype) = essence.split_once('/')?;
    (kind.eq_ignore_ascii_case("image")
        && (1..=127).contains(&subtype.len())
        && subtype.as_bytes()[0].is_ascii_alphanumeric()
        && subtype
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$&^_.+-".contains(&b)))
    .then_some(essence)
}

fn reference(
    store: &FileStore,
    session: &str,
    mime: &str,
    data: &DataRef,
) -> Option<(String, Option<CheckpointImage>)> {
    let (kind, value) = match data {
        DataRef::Uri(uri) if !super::is_data_url(uri) => ("external URI", uri.as_str()),
        DataRef::Handle(handle) => ("external handle", handle.as_str()),
        _ => {
            let image = store
                .prepare_checkpoint_image(session, &inline_bytes(data)?)
                .ok()?;
            let path = image.path.to_str()?;
            if path.len() > MAX_REFERENCE_BYTES || path.chars().any(char::is_control) {
                return None;
            }
            let stored_type = if path.ends_with(".png") {
                "image/png"
            } else {
                "image/jpeg"
            };
            return Some((format!("{stored_type}: {path}"), Some(image)));
        }
    };
    (value.len() <= MAX_REFERENCE_BYTES
        && !value.trim().is_empty()
        && !value.chars().any(char::is_control))
    .then(|| (format!("{mime} ({kind}): {value}"), None))
}

fn entry<'a>(
    store: &FileStore,
    session: &str,
    part: &'a Part,
) -> Option<(Cow<'a, str>, Option<CheckpointImage>)> {
    let (mime, data) = match part {
        Part::Text(text) => {
            let value = match text.metadata.get(ORIGINAL_COMMAND) {
                None => Cow::Borrowed(text.text.as_str()),
                Some(value) => match value.as_str() {
                    Some(command) if command.chars().nth(999).is_some() => {
                        let excerpt: String = command.chars().take(1000).collect();
                        Cow::Owned(format!("[command excerpt] {excerpt}"))
                    }
                    Some(command) if !command.is_empty() => Cow::Borrowed(command),
                    _ => Cow::Borrowed("[command unavailable]"),
                },
            };
            return Some((value, None));
        }
        Part::Media(media) if media.modality == Modality::Image => {
            (image_type(&media.mime_type).unwrap_or("image"), &media.data)
        }
        Part::File(file) => (image_type(file.mime_type.as_deref()?)?, &file.data),
        _ => return None,
    };
    Some(match reference(store, session, mime, data) {
        Some((label, image)) => (Cow::Owned(label), image),
        None => (Cow::Borrowed(UNAVAILABLE), None),
    })
}

// Stop at the first message that doesn't fit: never imply an older request
// was the latest, or keep an attachment separately from its message.
fn render_with_exports(
    users: &[Arc<Item>],
    session: &str,
    budget: usize,
    store: &FileStore,
    cancellation: Option<&TurnCancellation>,
    mut deferred: Option<&mut Vec<CheckpointImage>>,
) -> Vec<String> {
    let cancelled = || cancellation.is_some_and(TurnCancellation::is_cancelled);
    let mut remaining = budget.saturating_sub(USER_MESSAGES_HEADER.len());
    let mut messages = Vec::new();
    'users: for item in users.iter().rev() {
        if cancelled() {
            return Vec::new();
        }
        if is_compaction_summary(item) {
            for message in checkpoint_messages(item).into_iter().rev() {
                let Some(rest) = remaining.checked_sub(USER_MESSAGE_PREFIX.len() + message.len())
                else {
                    break;
                };
                remaining = rest;
                messages.push(message.to_owned());
            }
            break;
        }
        let Some(limit) = remaining.checked_sub(USER_MESSAGE_PREFIX.len()) else {
            break;
        };
        let mut message = String::new();
        let mut pending = Vec::new();
        for part in &item.parts {
            if cancelled() {
                return Vec::new();
            }
            let Some((label, image)) = entry(store, session, part) else {
                continue;
            };
            if !message.is_empty() {
                message.push_str("\n  ");
            }
            if message.len() + label.len() > limit {
                break 'users;
            }
            let start = message.len();
            message.push_str(&label);
            if let Some(image) = image {
                pending.push((start..message.len(), image));
            }
        }
        // Only persist complete messages. Replace failed references from the end
        // so shortening a label cannot invalidate any remaining byte ranges.
        for (range, image) in pending.into_iter().rev() {
            if cancelled() {
                return Vec::new();
            }
            if let Some(exports) = &mut deferred {
                exports.push(image);
            } else if image.persist().is_err() {
                message.replace_range(range, UNAVAILABLE);
            }
        }
        if !message.is_empty() {
            remaining = limit - message.len();
            messages.push(message);
        }
    }
    messages.reverse();
    messages
}

fn render(
    users: &[Arc<Item>],
    session: &str,
    budget: usize,
    store: &FileStore,
    cancellation: Option<&TurnCancellation>,
) -> Vec<String> {
    render_with_exports(users, session, budget, store, cancellation, None)
}

// A hook may deny compaction, supply a checkpoint, or redact individual
// references. Do not publish any bytes until the final text is known.
#[derive(Default)]
pub(super) struct PendingExports(Vec<CheckpointImage>);

impl PendingExports {
    pub(super) async fn preview(
        users: Vec<Arc<Item>>,
        session: SessionId,
        budget: usize,
        store: FileStore,
        cancellation: Option<TurnCancellation>,
    ) -> (Vec<String>, Self) {
        tokio::task::spawn_blocking(move || {
            let mut exports = Self::default();
            let messages = render_with_exports(
                &users,
                session.as_str(),
                budget,
                &store,
                cancellation.as_ref(),
                Some(&mut exports.0),
            );
            (messages, exports)
        })
        .await
        .unwrap_or_default()
    }

    pub(super) async fn publish(self, item: &mut Item, cancellation: Option<TurnCancellation>) {
        if self.0.is_empty() {
            return;
        }
        let Some(Part::Text(text)) = item.parts.first_mut() else {
            return;
        };
        let accepted = text.text.clone();
        let failed = tokio::task::spawn_blocking(move || {
            let mut failed = Vec::new();
            for image in self.0 {
                if cancellation
                    .as_ref()
                    .is_some_and(TurnCancellation::is_cancelled)
                {
                    break;
                }
                let Some(path) = image.path.to_str().map(str::to_owned) else {
                    continue;
                };
                if accepted.contains(&path) && image.persist().is_err() {
                    failed.push(path);
                }
            }
            failed
        })
        .await
        .unwrap_or_default();
        for path in failed {
            text.text = text.text.replace(&path, UNAVAILABLE);
            if let Some(entries) = item
                .metadata
                .get_mut(super::USER_MESSAGES_KEY)
                .and_then(|v| v.as_array_mut())
            {
                for value in entries {
                    if let Some(entry) = value.as_str() {
                        *value = entry.replace(&path, UNAVAILABLE).into();
                    }
                }
            }
        }
    }
}

pub(super) async fn user_messages(
    users: Vec<Arc<Item>>,
    session: SessionId,
    budget: usize,
    store: FileStore,
    cancellation: Option<TurnCancellation>,
) -> Vec<String> {
    tokio::task::spawn_blocking(move || {
        render(
            &users,
            session.as_str(),
            budget,
            &store,
            cancellation.as_ref(),
        )
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::compaction::{
        COMPACTION_SUMMARY_METADATA_KEY, append_user_messages, format_compaction_summary,
        prior_checkpoint_body,
    };
    use agentkit_core::ItemKind;
    use std::path::Path;

    fn user(parts: Vec<Part>) -> Arc<Item> {
        Arc::new(Item::new(ItemKind::User, parts))
    }
    fn photo(data: DataRef) -> Part {
        Part::media(Modality::Image, "image/png", data)
    }
    fn png() -> Vec<u8> {
        let mut output = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(2, 2)
            .write_to(&mut output, image::ImageFormat::Png)
            .unwrap();
        output.into_inner()
    }

    #[test]
    fn data_urls_are_binary_safe_and_bounded() {
        for url in [
            "data:image/png,%FF%00+",
            "DATA:image/png;BASE64,%2FwAr",
            "data:;base64,/w%20Ar",
        ] {
            assert_eq!(
                inline_bytes(&DataRef::uri(url)).unwrap().as_ref(),
                &[255, 0, b'+']
            );
        }
        for invalid in ["%", "%GG", "abc", "%ff%00%aa"] {
            assert!(percent_bytes(invalid, 2).is_none());
        }
    }

    #[test]
    fn unavailable_images_still_count_as_turns() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        for data in [
            DataRef::uri("data:image/png;base64,AAAA"),
            DataRef::inline_bytes(vec![]),
            DataRef::uri("x".repeat(MAX_REFERENCE_BYTES + 1)),
        ] {
            let users = [user(vec![Part::text("older")]), user(vec![photo(data)])];
            let budget = USER_MESSAGES_HEADER.len() + USER_MESSAGE_PREFIX.len() + UNAVAILABLE.len();
            assert_eq!(render(&users, "test", budget, &store, None), [UNAVAILABLE]);
        }
    }

    #[tokio::test]
    async fn pasted_images_can_be_reopened_after_repeated_compactions() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let png = png();
        let url = format!("data:image/png;BASE64,{}", STANDARD.encode(&png));
        let session = crate::session::new_id();
        let users = vec![
            user(vec![Part::text("look"), photo(DataRef::uri(url))]),
            user(vec![photo(DataRef::inline_bytes(png.clone()))]),
        ];
        let entries = user_messages(users, session.clone().into(), 8000, store.clone(), None).await;
        let path = entries[1].strip_prefix("image/png: ").unwrap();
        assert_eq!(entries[0], format!("look\n  image/png: {path}"));
        let file = store.import(&session, Path::new(path), None).unwrap();
        assert_eq!(store.resolve(&session, &file).unwrap(), png);
        let mut item = Item::text(ItemKind::User, format_compaction_summary("summary"));
        item.metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        append_user_messages(&mut item, entries.clone());
        assert_eq!(prior_checkpoint_body(&item), Some("summary"));
        assert_eq!(
            render(&[item.into()], &session, 8000, &store, None),
            entries
        );
    }

    #[test]
    fn failed_writes_replace_only_snapshot_labels() {
        let root = tempfile::NamedTempFile::new().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let users = [user(vec![
            photo(DataRef::inline_bytes(png())),
            Part::text("compare with"),
            photo(DataRef::inline_bytes(png())),
        ])];
        assert_eq!(
            render(&users, "test", 8000, &store, None),
            [format!("{UNAVAILABLE}\n  compare with\n  {UNAVAILABLE}")]
        );
    }

    #[tokio::test]
    async fn hook_preview_publishes_only_paths_in_the_accepted_text() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let session = crate::session::new_id();
        let bytes = png();
        let path = store
            .prepare_checkpoint_image(&session, &bytes)
            .unwrap()
            .path;
        for keep in [false, true] {
            let users = vec![user(vec![photo(DataRef::inline_bytes(bytes.clone()))])];
            let (entries, pending) =
                PendingExports::preview(users, session.clone().into(), 4096, store.clone(), None)
                    .await;
            assert!(!path.exists());
            let mut item = Item::text(
                agentkit_core::ItemKind::User,
                if keep {
                    entries[0].clone()
                } else {
                    "redacted".into()
                },
            );
            pending.publish(&mut item, None).await;
            assert_eq!(path.exists(), keep);
        }
    }

    #[test]
    fn rejection_and_cancellation_do_not_export() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let session = crate::session::new_id();
        let bytes = png();
        let path = store
            .prepare_checkpoint_image(&session, &bytes)
            .unwrap()
            .path
            .clone();
        let users = [user(vec![
            photo(DataRef::inline_bytes(bytes)),
            Part::text("x".repeat(4096)),
        ])];
        assert!(render(&users, &session, 4096, &store, None).is_empty());
        let controller = agentkit_core::CancellationController::new();
        let checkpoint = controller.handle().checkpoint();
        controller.interrupt();
        assert!(render(&users, &session, 8000, &store, Some(&checkpoint)).is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn references_share_the_message_budget_without_a_count_limit() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let mut parts = vec![Part::text("hello")];
        let mut expected = String::from("hello");
        for index in 0..5 {
            parts.push(photo(DataRef::uri(format!("file:///{index}.png"))));
            expected.push_str(&format!(
                "\n  image/png (external URI): file:///{index}.png"
            ));
        }
        let users = [user(vec![Part::text("older")]), user(parts)];
        let exact = USER_MESSAGES_HEADER.len() + USER_MESSAGE_PREFIX.len() + expected.len();
        assert_eq!(render(&users, "test", exact, &store, None), [expected]);
        assert!(render(&users, "test", exact - 1, &store, None).is_empty());
        assert!(render(&users, "test", 0, &store, None).is_empty());
    }

    #[test]
    fn file_media_types_and_handles_are_not_snapshot_paths() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let file = |mime: &str| {
            let mut part = Part::file(DataRef::uri("https://example.org/image"));
            if let Part::File(file) = &mut part {
                file.mime_type = Some(mime.into());
            }
            part
        };
        let users = [user(vec![
            file("image/"),
            file("image/not valid"),
            file("Image/PNG; foo=bar"),
            photo(DataRef::Handle(agentkit_core::ArtifactId::new("asset"))),
        ])];
        assert_eq!(
            render(&users, "test", 8000, &store, None),
            [
                "Image/PNG (external URI): https://example.org/image\n  image/png (external handle): asset"
            ]
        );
    }

    #[test]
    fn expanded_skills_use_original_commands_and_label_possible_truncation() {
        let root = tempfile::tempdir().unwrap();
        let store = FileStore::for_checkpoint_test(root.path());
        let skill = |command: &str| {
            let mut part = Part::text("private skill body".repeat(1000));
            if let Part::Text(text) = &mut part {
                text.metadata
                    .insert(ORIGINAL_COMMAND.into(), command.into());
            }
            user(vec![part])
        };
        let long = format!("/{}", "é".repeat(999));
        let users = [skill("/review"), skill(&long)];
        assert_eq!(
            render(&users, "test", 8000, &store, None),
            [String::from("/review"), format!("[command excerpt] {long}")]
        );
    }
}
