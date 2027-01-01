//! Durable, session-authorized image and audio snapshots. File values are JSON
//! capabilities within their importing session; the path is a movable local copy.
use std::{
    collections::HashMap,
    io::{Cursor, Read as _},
    path::{Path, PathBuf},
};

use agentkit_core::{DataRef, Modality, Part, TurnCancellation};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::resilient_fs as fs;
use wav::AudioMetadata;

mod audio;
mod wav;

pub(crate) const MAX_FILE_BYTES: u64 = 8 * 1024 * 1024;
// Match the attachment and provider input budget before normalization.
pub(crate) const MAX_CHECKPOINT_SOURCE_BYTES: usize = 10 * 1024 * 1024;
const MAX_HEADER_BYTES: usize = 8192;
const MAX_DIMENSION: u32 = 8192;
const MAX_PIXELS: u64 = 16 * 1024 * 1024;
const MAX_DECODE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_DELIVERY_BYTES: u64 = 16 * 1024 * 1024;
const MAX_DELIVERY_PIXELS: u64 = 32 * 1024 * 1024;
const MAX_IMAGES: usize = 8;
pub(crate) const MAX_LABEL_BYTES: usize = 4 * 1024;
const MAX_OCCURRENCES: usize = 64;
const MAX_NODES: usize = 100_000;
const MAX_DEPTH: usize = 64;
const MAGIC: &[u8; 8] = b"KITFILE1";

type Result<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct FileReference {
    #[serde(rename = "$kit")]
    marker: String,
    version: u32,
    id: String,
    name: String,
    // Export path only: never opened to resolve or authorize a snapshot.
    path: Option<String>,
    pub(crate) mime_type: String,
    size_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<ImageDimensions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    audio: Option<AudioMetadata>,
}

// A missing media key denotes the other format; explicit nulls are invalid.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

// All JSON readers (including envelope headers and image_gen inputs) migrate
// the historical seven-field shape before strict decoding. A legacy reference
// has no local export; do not invent a path or rewrite stored objects on read.
impl<'de> Deserialize<'de> for FileReference {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(remote = "FileReference", deny_unknown_fields)]
        struct Current {
            #[serde(rename = "$kit")]
            marker: String,
            version: u32,
            id: String,
            name: String,
            #[serde(default)]
            path: Option<String>,
            mime_type: String,
            size_bytes: u64,
            #[serde(default, deserialize_with = "present")]
            image: Option<ImageDimensions>,
            #[serde(default, deserialize_with = "present")]
            audio: Option<AudioMetadata>,
        }
        let reference = Current::deserialize(deserializer)?;
        reference.validate().map_err(serde::de::Error::custom)?;
        Ok(reference)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct ImageDimensions {
    width: u32,
    height: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Header {
    file: FileReference,
    digest: String,
}

fn file_id() -> Result<String> {
    let mut random = [0_u8; 32];
    getrandom::fill(&mut random).map_err(display)?;
    Ok(format!(
        "file_{}",
        blake3::Hash::from_bytes(random).to_hex()
    ))
}

#[derive(Clone)]
pub(crate) struct FileStore {
    base: PathBuf,
}

pub(crate) struct CheckpointImage {
    pub(crate) path: PathBuf,
    bytes: Vec<u8>,
}

impl CheckpointImage {
    pub(crate) fn persist(self) -> Result<()> {
        let directory = self.path.parent().ok_or("missing attachment directory")?;
        fs::create_private_dir_all(directory).map_err(display)?;
        fs::require_disk(&self.path).map_err(display)?;
        if self.matches_export().unwrap_or(false) {
            return Ok(());
        }
        fs::replace_private(&self.path, &self.bytes).map_err(display)?;
        fs::require_disk(&self.path).map_err(display)
    }

    fn matches_export(&self) -> std::io::Result<bool> {
        if !std::fs::symlink_metadata(&self.path)?.is_file() {
            return Ok(false);
        }
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let file = options.open(&self.path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != self.bytes.len() as u64 {
            return Ok(false);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            if metadata.mode() & 0o077 != 0 {
                return Ok(false);
            }
        }
        let mut actual = Vec::with_capacity(self.bytes.len());
        file.take(metadata.len() + 1).read_to_end(&mut actual)?;
        Ok(actual == self.bytes)
    }
}

impl FileStore {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            base: crate::artifacts::base(root).with_file_name("files"),
        }
    }

    fn session_directory(&self, session: &str) -> PathBuf {
        self.base
            .join(blake3::hash(session.as_bytes()).to_hex().as_str())
    }

    pub(crate) fn import(
        &self,
        session: &str,
        path: &Path,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<FileReference> {
        check_cancelled(cancellation)?;
        // Check before opening as well as on the opened descriptor. Nonblocking
        // open on Unix prevents a replacement FIFO from blocking between checks.
        if !std::fs::metadata(path).map_err(display)?.is_file() {
            return Err("read_file requires a regular local file".into());
        }
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let file = options.open(path).map_err(display)?;
        let metadata = file.metadata().map_err(display)?;
        if !metadata.is_file() || metadata.len() > MAX_FILE_BYTES {
            return Err("read_file requires a regular file no larger than 8 MiB".into());
        }
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(MAX_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(display)?;
        if bytes.is_empty() || bytes.len() as u64 > MAX_FILE_BYTES {
            return Err("read_file image must contain 1 byte to 8 MiB".into());
        }
        check_cancelled(cancellation)?;
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or("file name must be UTF-8")?;
        let source = std::fs::canonicalize(path).map_err(display)?;
        self.persist_bytes(session, name, &bytes, Some(&source), cancellation)
    }

    // Checkpoints need a path for read_file, not a second managed envelope.
    pub(crate) fn prepare_checkpoint_image(
        &self,
        session: &str,
        bytes: &[u8],
    ) -> Result<CheckpointImage> {
        if bytes.is_empty() || bytes.len() > MAX_CHECKPOINT_SOURCE_BYTES {
            return Err("invalid checkpoint image size".into());
        }
        let format = image::guess_format(bytes).map_err(display)?;
        if !matches!(
            format,
            ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::WebP
        ) {
            return Err("unsupported checkpoint image format".into());
        }
        // Long screenshots can exceed one output axis, but never the source
        // pixel or decoded byte budget. Preserve original bytes whenever possible.
        let mut decoder = image_decoder(bytes, format, MAX_PIXELS as u32)?;
        let (width, height) = decoder.dimensions();
        let (bytes, extension) = if format != ImageFormat::WebP
            && bytes.len() as u64 <= MAX_FILE_BYTES
            && width.max(height) <= MAX_DIMENSION
        {
            DynamicImage::from_decoder(decoder).map_err(display)?;
            (
                bytes.to_vec(),
                if format == ImageFormat::Png {
                    "png"
                } else {
                    "jpg"
                },
            )
        } else {
            let orientation = decoder.orientation().map_err(display)?;
            let mut image = DynamicImage::from_decoder(decoder).map_err(display)?;
            image.apply_orientation(orientation);
            (checkpoint_png(image)?, "png")
        };
        let directory = std::path::absolute(self.session_directory(session).join("attachments"))
            .map_err(display)?;
        let path = directory.join(format!("{}.{extension}", blake3::hash(&bytes).to_hex()));
        Ok(CheckpointImage { path, bytes })
    }

    /// Validate and persist generated bytes using the same envelope as local imports.
    pub(crate) fn import_bytes(
        &self,
        session: &str,
        name: &str,
        bytes: &[u8],
        cancellation: Option<&TurnCancellation>,
    ) -> Result<FileReference> {
        self.persist_bytes(session, name, bytes, None, cancellation)
    }

    fn persist_bytes(
        &self,
        session: &str,
        name: &str,
        bytes: &[u8],
        source: Option<&Path>,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<FileReference> {
        check_cancelled(cancellation)?;
        if bytes.is_empty() || bytes.len() as u64 > MAX_FILE_BYTES {
            return Err("image must contain 1 byte to 8 MiB".into());
        }
        if !valid_name(name) {
            return Err(
                "file name must be nonempty UTF-8, at most 255 bytes, without control characters"
                    .into(),
            );
        }
        let (mime_type, image) = inspect_image(bytes)?;
        check_cancelled(cancellation)?;
        let name = name.to_owned();
        let id = file_id()?;
        let directory = std::path::absolute(self.session_directory(session)).map_err(display)?;
        let extension = if mime_type == "image/png" {
            "png"
        } else {
            "jpg"
        };
        let export = directory.join("exports").join(format!("{id}.{extension}"));
        let path = source
            .unwrap_or(&export)
            .to_str()
            .ok_or("file path must be UTF-8")?
            .to_owned();
        let reference = FileReference {
            marker: "file".into(),
            version: 1,
            id,
            name,
            path: Some(path),
            mime_type,
            size_bytes: bytes.len() as u64,
            image: Some(image),
            audio: None,
        };
        reference.validate()?;
        let header = serde_json::to_vec(&Header {
            file: reference.clone(),
            digest: blake3::hash(bytes).to_hex().to_string(),
        })
        .map_err(display)?;
        if header.len() > MAX_HEADER_BYTES {
            return Err("managed file header is too large".into());
        }
        let mut durability_directories = Vec::new();
        for ancestor in directory.ancestors() {
            durability_directories.push(ancestor);
            if fs::try_exists(ancestor).map_err(display)? {
                break;
            }
        }
        fs::create_private_dir_all(&directory).map_err(display)?;
        let destination = directory.join(&reference.id);
        // No descriptor is published until all durability barriers succeed.
        // Partial and cancelled imports may leave unreachable objects, never a
        // reference that claims an in-memory-only snapshot survived a restart.
        let mut envelope = Vec::with_capacity(MAGIC.len() + 4 + header.len() + bytes.len());
        envelope.extend_from_slice(MAGIC);
        envelope.extend_from_slice(&(header.len() as u32).to_le_bytes());
        envelope.extend_from_slice(&header);
        envelope.extend_from_slice(bytes);
        fs::create_new_private(&destination, &envelope).map_err(display)?;
        fs::require_disk(&destination).map_err(display)?;
        if source.is_none() {
            let exports = directory.join("exports");
            fs::create_private_dir_all(&exports).map_err(display)?;
            fs::create_new_private(&export, bytes).map_err(display)?;
            fs::require_disk(&export).map_err(display)?;
            fs::sync_directory(&exports).map_err(display)?;
            fs::require_disk(&exports).map_err(display)?;
        }
        // Include newly created ancestor entries, not just the object contents.
        for ancestor in durability_directories {
            fs::sync_directory(ancestor).map_err(display)?;
            fs::require_disk(ancestor).map_err(display)?;
        }
        check_cancelled(cancellation)?;
        Ok(reference)
    }

    pub(crate) fn resolve(&self, session: &str, selected: &FileReference) -> Result<Vec<u8>> {
        if selected.image.is_none() {
            return Err("image input requires a PNG or JPEG File reference".into());
        }
        let (file, digest) = self.open_payload(session, selected)?;
        let mut bytes = Vec::with_capacity(selected.size_bytes as usize);
        file.take(selected.size_bytes + 1)
            .read_to_end(&mut bytes)
            .map_err(display)?;
        if bytes.len() as u64 != selected.size_bytes
            || blake3::hash(&bytes).to_hex().as_str() != digest
        {
            return Err("managed file payload is truncated or corrupt".into());
        }
        Ok(bytes)
    }

    fn open_payload(&self, session: &str, selected: &FileReference) -> Result<(fs::File, String)> {
        selected.validate()?;
        let directory = self.session_directory(session);
        // A reference must never resolve an import still retained only in the
        // resilient filesystem's volatile write-back layer.
        fs::require_disk(directory.join(&selected.id)).map_err(display)?;
        let mut file = fs::open_beneath(&directory, Path::new(&selected.id)).map_err(|error| {
            format!("managed file is missing or inaccessible in this session: {error}")
        })?;
        let length = file.metadata().map_err(display)?.len();
        if length > selected.size_bytes + MAX_HEADER_BYTES as u64 + 12 {
            return Err("managed file exceeds its storage budget".into());
        }
        let mut prefix = [0_u8; 12];
        file.read_exact(&mut prefix).map_err(display)?;
        if &prefix[..8] != MAGIC {
            return Err("unsupported managed file envelope".into());
        }
        let header_length =
            u32::from_le_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]) as usize;
        if header_length == 0 || header_length > MAX_HEADER_BYTES {
            return Err("invalid managed file header length".into());
        }
        let mut header = vec![0; header_length];
        file.read_exact(&mut header).map_err(display)?;
        let header: Header = serde_json::from_slice(&header).map_err(display)?;
        header.file.validate()?;
        if !header.file.same_snapshot(selected) {
            return Err("selected file metadata does not match its stored object".into());
        }
        if length != 12 + header_length as u64 + selected.size_bytes {
            return Err("managed file envelope length does not match its payload".into());
        }
        Ok((file, header.digest))
    }

    #[cfg(test)]
    pub(crate) fn selected_parts(
        &self,
        session: &str,
        value: &Value,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Vec<Part>> {
        let selected = collect_selected_files(value, cancellation)?;
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        self.resolve_selected_parts(session, selected, cancellation)
    }

    pub(crate) fn resolve_selected_parts(
        &self,
        session: &str,
        selected: Vec<(String, FileReference)>,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<Vec<Part>> {
        let mut parts = Vec::with_capacity(selected.len() * 2);
        for (label, reference) in selected {
            check_cancelled(cancellation)?;
            if reference.audio.is_some() {
                self.verify_wav(session, &reference)?;
                parts.push(Part::text(label));
                continue;
            }
            let data = self.resolve(session, &reference)?;
            parts.push(Part::text(label));
            parts.push(Part::media(
                Modality::Image,
                reference.mime_type,
                DataRef::InlineBytes(data),
            ));
        }
        check_cancelled(cancellation)?;
        Ok(parts)
    }
}

/// Pure in-memory traversal and budget preflight for managed `$kit: "file"`
/// references in a compose return value. Callers can skip blocking storage
/// resolution completely when the returned list is empty.
pub(crate) fn collect_selected_files(
    value: &Value,
    cancellation: Option<&TurnCancellation>,
) -> Result<Vec<(String, FileReference)>> {
    let mut selection = Selection::default();
    let mut path = Vec::new();
    selection.walk(value, &mut path, 0, 0, cancellation)?;
    if selection.files.is_empty() {
        return Ok(Vec::new());
    }
    check_cancelled(cancellation)?;
    let mut validated: HashMap<String, FileReference> = HashMap::new();
    let mut selected = Vec::new();
    let mut label_bytes = 0_usize;
    let mut bytes = 0_u64;
    let mut pixels = 0_u64;
    let mut images = 0;
    let mut audio_bytes = 0;
    for (pointer, reference) in selection.files {
        check_cancelled(cancellation)?;
        reference.validate()?;
        if let Some(previous) = validated.get(&reference.id) {
            if !previous.same_snapshot(&reference) {
                return Err("duplicate file reference has contradictory metadata".into());
            }
            continue;
        }
        if reference.audio.is_some() {
            audio_bytes += reference.size_bytes;
            if audio_bytes > wav::MAX_BYTES {
                return Err("selected audio exceeds the 116 MB delivery budget".into());
            }
            validated.insert(reference.id.clone(), reference.clone());
            // The ordinary JSON may spill. Deliver a byte-free playback path
            // with the other selected parts, under their shared text budget.
            let label = format!(
                "WAV at JSON Pointer {}: {}",
                serde_json::to_string(&pointer).map_err(display)?,
                serde_json::to_string(&reference.path).map_err(display)?
            );
            label_bytes += label.len();
            if label_bytes > MAX_LABEL_BYTES {
                return Err("selected file labels exceed the 4 KiB label budget".into());
            }
            selected.push((label, reference));
            continue;
        }
        images += 1;
        bytes += reference.size_bytes;
        pixels += reference.pixels();
        if images > MAX_IMAGES || bytes > MAX_DELIVERY_BYTES || pixels > MAX_DELIVERY_PIXELS {
            return Err(
                "selected images exceed delivery budget (8 images, 16 MiB, 32 megapixels)".into(),
            );
        }
        let label = format!(
            "Image #{} at JSON Pointer {}: {}",
            images,
            serde_json::to_string(&pointer).map_err(display)?,
            reference.name
        );
        label_bytes += label.len();
        if label_bytes > MAX_LABEL_BYTES {
            return Err("selected image labels exceed the 4 KiB label budget".into());
        }
        validated.insert(reference.id.clone(), reference.clone());
        selected.push((label, reference));
    }
    Ok(selected)
}

impl FileReference {
    fn from_value(value: &Value) -> Result<Self> {
        // Bound descriptor strings before deserialization copies them. A marker
        // does not make an arbitrarily large object a bounded File value.
        let object = value
            .as_object()
            .ok_or("File reference must be an object")?;
        if !(7..=8).contains(&object.len())
            || object.get("path").is_some_and(|path| {
                !path.is_null() && path.as_str().is_none_or(|path| !valid_path(path))
            })
            || object
                .get("id")
                .and_then(Value::as_str)
                .is_none_or(|id| id.len() != 69)
            || !object
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(valid_name)
            || object
                .get("mime_type")
                .and_then(Value::as_str)
                .is_none_or(|mime| mime.len() > 10)
        {
            return Err("invalid managed File reference shape or string budget".into());
        }
        let reference = Self::deserialize(value).map_err(display)?;
        reference.validate()?;
        Ok(reference)
    }

    fn same_snapshot(&self, other: &Self) -> bool {
        // Only images have legacy descriptors without a path. Require the
        // original audio export path even though it need not still exist.
        self.marker == other.marker
            && self.version == other.version
            && self.id == other.id
            && self.name == other.name
            && self.mime_type == other.mime_type
            && self.size_bytes == other.size_bytes
            && self.image == other.image
            && self.audio == other.audio
            && (self.audio.is_none() || self.path == other.path)
    }

    fn pixels(&self) -> u64 {
        self.image
            .as_ref()
            .map_or(0, |image| u64::from(image.width) * u64::from(image.height))
    }

    fn valid_media(&self) -> bool {
        match (&self.image, &self.audio, self.mime_type.as_str()) {
            (Some(image), None, "image/png" | "image/jpeg") => {
                (1..=MAX_FILE_BYTES).contains(&self.size_bytes)
                    && (1..=MAX_DIMENSION).contains(&image.width)
                    && (1..=MAX_DIMENSION).contains(&image.height)
                    && self.pixels() <= MAX_PIXELS
            }
            (None, Some(audio), "audio/wav") => self.path.is_some() && audio.valid(self.size_bytes),
            _ => false,
        }
    }

    fn validate(&self) -> Result<()> {
        let suffix = self
            .id
            .strip_prefix("file_")
            .ok_or("invalid managed file ID")?;
        if self.marker != "file" || self.version != 1 {
            return Err("unsupported managed File reference version".into());
        }
        if suffix.len() != 64
            || !suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || self.path.as_deref().is_some_and(|path| !valid_path(path))
            || !valid_name(&self.name)
            || !self.valid_media()
        {
            return Err("invalid managed File reference metadata".into());
        }
        Ok(())
    }
}

fn valid_path(path: &str) -> bool {
    path.len() <= 4096 && !path.contains('\0') && Path::new(path).is_absolute()
}

#[derive(Default)]
struct Selection {
    nodes: usize,
    files: Vec<(String, FileReference)>,
}

impl Selection {
    fn walk<'a>(
        &mut self,
        value: &'a Value,
        path: &mut Vec<PathSegment<'a>>,
        pointer_len: usize,
        depth: usize,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<()> {
        if !self.files.is_empty() {
            check_cancelled(cancellation)?;
        }
        self.nodes += 1;
        if self.nodes > MAX_NODES || depth > MAX_DEPTH || pointer_len > 2048 {
            return Err("compose return exceeds file-selection traversal budget".into());
        }
        match value {
            Value::Object(object) if object.get("$kit").and_then(Value::as_str) == Some("file") => {
                check_cancelled(cancellation)?;
                if self.files.len() >= MAX_OCCURRENCES {
                    return Err("compose return exceeds 64 File reference occurrences".into());
                }
                self.files.push((
                    format_pointer(path, pointer_len),
                    FileReference::from_value(value)?,
                ));
            }
            Value::Object(object) => {
                // Check before allocating a sorted traversal frontier.
                if object.len() > MAX_NODES - self.nodes {
                    return Err("compose return exceeds file-selection traversal budget".into());
                }
                let mut prev: Option<&str> = None;
                let already_sorted = object.keys().all(|key| {
                    let ok = prev.is_none_or(|prev| prev <= key.as_str());
                    prev = Some(key.as_str());
                    ok
                });
                if already_sorted {
                    for (key, child) in object.iter() {
                        self.walk_object_entry(key, child, path, pointer_len, depth, cancellation)?;
                    }
                } else {
                    let mut entries = object.iter().collect::<Vec<_>>();
                    entries.sort_unstable_by_key(|(a, _)| *a);
                    for (key, child) in entries {
                        self.walk_object_entry(key, child, path, pointer_len, depth, cancellation)?;
                    }
                }
            }
            Value::Array(array) => {
                if array.len() > MAX_NODES - self.nodes {
                    return Err("compose return exceeds file-selection traversal budget".into());
                }
                let scalar_pointer_safe = pointer_len + 1 + 20 <= 2048;
                for (index, child) in array.iter().enumerate() {
                    if matches!(child, Value::Object(_) | Value::Array(_)) {
                        let child_pointer_len = pointer_len + 1 + decimal_digits(index);
                        path.push(PathSegment::Index(index));
                        let result =
                            self.walk(child, path, child_pointer_len, depth + 1, cancellation);
                        path.pop();
                        result?;
                    } else {
                        if !self.files.is_empty() {
                            check_cancelled(cancellation)?;
                        }
                        self.nodes += 1;
                        if self.nodes > MAX_NODES
                            || depth + 1 > MAX_DEPTH
                            || (!scalar_pointer_safe
                                && pointer_len + 1 + decimal_digits(index) > 2048)
                        {
                            return Err(
                                "compose return exceeds file-selection traversal budget".into()
                            );
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn walk_object_entry<'a>(
        &mut self,
        key: &'a str,
        child: &'a Value,
        path: &mut Vec<PathSegment<'a>>,
        pointer_len: usize,
        depth: usize,
        cancellation: Option<&TurnCancellation>,
    ) -> Result<()> {
        if key.len() > MAX_HEADER_BYTES {
            return Err("compose return key exceeds file-selection label budget".into());
        }
        if matches!(child, Value::Object(_) | Value::Array(_)) {
            let child_pointer_len = pointer_len + 1 + escaped_key_len(key);
            path.push(PathSegment::Key(key));
            let result = self.walk(child, path, child_pointer_len, depth + 1, cancellation);
            path.pop();
            result
        } else {
            if !self.files.is_empty() {
                check_cancelled(cancellation)?;
            }
            self.nodes += 1;
            if self.nodes > MAX_NODES
                || depth + 1 > MAX_DEPTH
                || (pointer_len + 1 + key.len() * 2 > 2048
                    && pointer_len + 1 + escaped_key_len(key) > 2048)
            {
                return Err("compose return exceeds file-selection traversal budget".into());
            }
            Ok(())
        }
    }
}

#[derive(Clone, Copy)]
enum PathSegment<'a> {
    Key(&'a str),
    Index(usize),
}

fn escaped_key_len(key: &str) -> usize {
    let escapes = key
        .as_bytes()
        .iter()
        .filter(|&&byte| byte == b'~' || byte == b'/')
        .count();
    key.len() + escapes
}

fn decimal_digits(n: usize) -> usize {
    if n == 0 { 1 } else { n.ilog10() as usize + 1 }
}

fn format_pointer(path: &[PathSegment<'_>], pointer_len: usize) -> String {
    let mut pointer = String::with_capacity(pointer_len);
    for segment in path {
        pointer.push('/');
        match *segment {
            PathSegment::Key(key) => {
                if key.contains(['~', '/']) {
                    for ch in key.chars() {
                        match ch {
                            '~' => pointer.push_str("~0"),
                            '/' => pointer.push_str("~1"),
                            _ => pointer.push(ch),
                        }
                    }
                } else {
                    pointer.push_str(key);
                }
            }
            PathSegment::Index(index) => {
                use std::fmt::Write as _;
                let _ = write!(pointer, "{index}");
            }
        }
    }
    pointer
}

fn inspect_image(bytes: &[u8]) -> Result<(String, ImageDimensions)> {
    let format = image::guess_format(bytes).map_err(display)?;
    if !matches!(format, ImageFormat::Png | ImageFormat::Jpeg) {
        return Err("read_file supports only nonanimated PNG and JPEG images".into());
    }
    let decoder = image_decoder(bytes, format, MAX_DIMENSION)?;
    let (width, height) = decoder.dimensions();
    DynamicImage::from_decoder(decoder).map_err(display)?;
    Ok((
        format.to_mime_type().into(),
        ImageDimensions { width, height },
    ))
}

fn checkpoint_png(mut image: DynamicImage) -> Result<Vec<u8>> {
    if image.width().max(image.height()) > MAX_DIMENSION {
        image = image.thumbnail(MAX_DIMENSION, MAX_DIMENSION);
    }
    loop {
        let mut output = Cursor::new(Vec::new());
        image
            .write_to(&mut output, ImageFormat::Png)
            .map_err(display)?;
        if output.position() <= MAX_FILE_BYTES {
            return Ok(output.into_inner());
        }
        // Halve both axes on each retry, preserving transparency and aspect ratio.
        image = image.thumbnail(image.width().div_ceil(2), image.height().div_ceil(2));
    }
}

fn image_decoder(
    bytes: &[u8],
    format: ImageFormat,
    axis_limit: u32,
) -> Result<Box<dyn ImageDecoder + '_>> {
    let mut limits = Limits::default();
    limits.max_image_width = Some(axis_limit);
    limits.max_image_height = Some(axis_limit);
    limits.max_alloc = Some(MAX_DECODE_BYTES);
    let decoder: Box<dyn ImageDecoder> = if format == ImageFormat::Png {
        let decoder = image::codecs::png::PngDecoder::with_limits(Cursor::new(bytes), limits)
            .map_err(display)?;
        if decoder.is_apng().map_err(display)? {
            return Err("animated PNG images are not supported by read_file".into());
        }
        Box::new(decoder)
    } else if format == ImageFormat::WebP {
        // WebP orientation can allocate from the declared EXIF chunk size.
        // Bound each chunk by the input before asking the codec for metadata.
        let mut chunks = bytes.get(12..).ok_or("invalid WebP header")?;
        if bytes[4..8] != ((bytes.len() - 8) as u32).to_le_bytes() {
            return Err("invalid WebP container size".into());
        }
        while !chunks.is_empty() {
            if chunks.starts_with(b"ANMF") {
                return Err("animated WebP images are not supported".into());
            }
            let size = chunks
                .get(4..8)
                .and_then(|n| n.try_into().ok())
                .map(u32::from_le_bytes)
                .ok_or("invalid WebP chunk")? as usize;
            chunks = chunks[8..]
                .get(size..)
                .and_then(|tail| tail.get(size % 2..))
                .ok_or("invalid WebP chunk size")?;
        }
        let mut decoder =
            image::codecs::webp::WebPDecoder::new(Cursor::new(bytes)).map_err(display)?;
        if decoder.has_animation() {
            return Err("animated WebP images are not supported".into());
        }
        decoder.set_limits(limits).map_err(display)?;
        Box::new(decoder)
    } else {
        let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
        reader.limits(limits);
        Box::new(reader.into_decoder().map_err(display)?)
    };
    let (width, height) = decoder.dimensions();
    if width == 0
        || height == 0
        || u64::from(width) * u64::from(height) > MAX_PIXELS
        || decoder.total_bytes() > MAX_DECODE_BYTES
    {
        return Err("image exceeds decoded pixel or allocation budget".into());
    }
    Ok(decoder)
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 255 && !name.chars().any(char::is_control)
}

fn check_cancelled(cancellation: Option<&TurnCancellation>) -> Result<()> {
    if cancellation.is_some_and(TurnCancellation::is_cancelled) {
        Err("managed file operation cancelled".into())
    } else {
        Ok(())
    }
}

fn display(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests;
