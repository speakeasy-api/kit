//! Bounded verbatim checkpoint entries, with image references in part order.
use std::{borrow::Cow, path::Path, sync::Arc};

use agentkit_core::{DataRef, Item, Modality, Part, SessionId};
use base64::{Engine as _, engine::general_purpose::STANDARD};

use super::{
    USER_MESSAGE_PREFIX, USER_MESSAGES_HEADER, checkpoint_messages, is_compaction_summary,
};
use crate::managed_files::{FileStore, MAX_FILE_BYTES};

const MAX_REFERENCE_BYTES: usize = 2048;

fn inline_bytes(data: &DataRef) -> Option<Cow<'_, [u8]>> {
    let encoded = match data {
        DataRef::InlineBytes(bytes) => return Some(Cow::Borrowed(bytes)),
        DataRef::InlineText(text) | DataRef::Uri(text) if super::is_data_url(text) => {
            let (header, payload) = text.split_once(',')?;
            header.ends_with(";base64").then_some(payload)?
        }
        DataRef::InlineText(text) => text.as_str(),
        _ => return None,
    };
    if encoded.len() > (MAX_FILE_BYTES as usize).div_ceil(3) * 4 {
        return None;
    }
    STANDARD.decode(encoded).ok().map(Cow::Owned)
}

fn reference(store: &FileStore, session: &str, data: &DataRef) -> Option<String> {
    let path = match data {
        DataRef::Uri(uri) if !super::is_data_url(uri) && uri.len() <= MAX_REFERENCE_BYTES => {
            url::Url::parse(uri)
                .ok()
                .and_then(|url| url.to_file_path().ok())
                .and_then(|path| path.into_os_string().into_string().ok())
                .unwrap_or_else(|| uri.clone())
        }
        DataRef::Handle(handle) if handle.len() <= MAX_REFERENCE_BYTES => handle.to_string(),
        _ => store
            .checkpoint_image(session, &inline_bytes(data)?)
            .ok()?
            .into_os_string()
            .into_string()
            .ok()?,
    };
    (!path.trim().is_empty() && !path.chars().any(char::is_control)).then_some(path)
}

fn entry<'a>(store: &FileStore, session: &str, part: &'a Part) -> Option<Cow<'a, str>> {
    let (mime, data) = match part {
        Part::Text(text) => return Some(Cow::Borrowed(&text.text)),
        Part::Media(media) if media.modality == Modality::Image => {
            (media.mime_type.as_str(), &media.data)
        }
        Part::File(file) => (
            file.mime_type
                .as_deref()
                .filter(|mime| mime.starts_with("image/"))?,
            &file.data,
        ),
        _ => return None,
    };
    if mime.chars().any(char::is_control) {
        return None;
    }
    let path = reference(store, session, data)?;
    Some(Cow::Owned(format!("{mime}: {path}")))
}

// Stop at the first message that doesn't fit: never imply an older request
// was the latest, or keep an attachment separately from its message.
fn render(users: &[Arc<Item>], session: &str, budget: usize) -> Vec<String> {
    let store = FileStore::new(Path::new("."));
    let mut remaining = budget.saturating_sub(USER_MESSAGES_HEADER.len());
    let mut messages = Vec::new();
    'users: for item in users.iter().rev() {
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
        for entry in item
            .parts
            .iter()
            .filter_map(|part| entry(&store, session, part))
        {
            if !message.is_empty() {
                message.push_str("\n  ");
            }
            if message.len() + entry.len() > limit {
                break 'users;
            }
            message.push_str(&entry);
        }
        if !message.is_empty() {
            remaining = limit - message.len();
            messages.push(message);
        }
    }
    messages.reverse();
    messages
}

pub(super) async fn user_messages(
    users: Vec<Arc<Item>>,
    session: SessionId,
    budget: usize,
) -> Vec<String> {
    tokio::task::spawn_blocking(move || render(&users, session.as_str(), budget))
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

    #[test]
    fn invalid_images_and_oversized_references_are_not_exported() {
        let store = FileStore::new(Path::new("."));
        for data in [
            DataRef::uri("data:image/png;base64,AAAA"),
            DataRef::uri("data:image/png,not-base64"),
            DataRef::inline_bytes(vec![]),
            DataRef::inline_bytes(vec![0; MAX_FILE_BYTES as usize + 1]),
            DataRef::uri("x".repeat(MAX_REFERENCE_BYTES + 1)),
        ] {
            assert!(reference(&store, "invalid", &data).is_none());
        }
    }

    #[tokio::test]
    async fn pasted_images_can_be_reopened_after_repeated_compactions() {
        let mut output = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(2, 2)
            .write_to(&mut output, image::ImageFormat::Png)
            .unwrap();
        let png = output.into_inner();
        let url = format!("data:image/png;base64,{}", STANDARD.encode(&png));
        let session = crate::session::new_id();
        let photo = |data| Part::media(Modality::Image, "image/png", data);
        let users = vec![
            Arc::new(Item::new(
                agentkit_core::ItemKind::User,
                vec![Part::text("look"), photo(DataRef::uri(url))],
            )),
            Arc::new(Item::new(
                agentkit_core::ItemKind::User,
                vec![photo(DataRef::inline_bytes(png.clone()))],
            )),
        ];
        let entries = user_messages(users, session.clone().into(), 8000).await;
        let path = entries[1].strip_prefix("image/png: ").unwrap();
        assert_eq!(entries[0], format!("look\n  image/png: {path}"));
        let store = FileStore::new(Path::new("."));
        let file = store.import(&session, Path::new(path), None).unwrap();
        assert_eq!(store.resolve(&session, &file).unwrap(), png);
        let mut item = Item::text(
            agentkit_core::ItemKind::User,
            format_compaction_summary("summary"),
        );
        item.metadata
            .insert(COMPACTION_SUMMARY_METADATA_KEY.into(), true.into());
        append_user_messages(&mut item, entries.clone());
        assert_eq!(prior_checkpoint_body(&item), Some("summary"));
        assert_eq!(render(&[item.into()], &session, 8000), entries);
    }

    #[test]
    fn references_share_the_message_budget_without_a_count_limit() {
        let mut parts = vec![Part::text("hello")];
        for index in 0..5 {
            parts.push(Part::media(
                Modality::Image,
                "image/png",
                DataRef::uri(format!("file:///{index}.png")),
            ));
        }
        let users = [
            Arc::new(Item::text(agentkit_core::ItemKind::User, "older")),
            Arc::new(Item::new(agentkit_core::ItemKind::User, parts)),
        ];
        let expected = "hello\n  image/png: /0.png\n  image/png: /1.png\n  image/png: /2.png\n  image/png: /3.png\n  image/png: /4.png";
        let exact = USER_MESSAGES_HEADER.len() + USER_MESSAGE_PREFIX.len() + expected.len();
        assert_eq!(render(&users, "test", exact), [expected]);
        assert!(render(&users, "test", exact - 1).is_empty());
        assert!(render(&users, "test", 0).is_empty());
    }
}
