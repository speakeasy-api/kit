use std::{
    borrow::Cow,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use agentkit_core::{ToolOutput, ToolResultPart};
use agentkit_tools_core::{
    Tool, ToolAnnotations, ToolContext, ToolError, ToolName, ToolRequest, ToolResult, ToolSpec,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Map, Value};

static NEXT_TEMP: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub struct EditTool {
    root: PathBuf,
    spec: ToolSpec,
}

impl EditTool {
    pub fn new(root: PathBuf) -> Self {
        let input_schema = Value::Object(Map::from_iter([
            ("type".into(), Value::from("object")),
            (
                "oneOf".into(),
                Value::Array(vec![
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("object")),
                        (
                            "properties".into(),
                            Value::Object(Map::from_iter([
                                (
                                    "op".into(),
                                    Value::Object(Map::from_iter([
                                        ("type".into(), Value::from("string")),
                                        ("enum".into(), Value::Array(vec![Value::from("add")])),
                                    ])),
                                ),
                                (
                                    "path".into(),
                                    Value::Object(Map::from_iter([(
                                        "type".into(),
                                        Value::from("string"),
                                    )])),
                                ),
                                (
                                    "content".into(),
                                    Value::Object(Map::from_iter([(
                                        "type".into(),
                                        Value::from("string"),
                                    )])),
                                ),
                            ])),
                        ),
                        (
                            "required".into(),
                            Value::Array(vec![
                                Value::from("op"),
                                Value::from("path"),
                                Value::from("content"),
                            ]),
                        ),
                        ("additionalProperties".into(), Value::from(false)),
                    ])),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("object")),
                        (
                            "properties".into(),
                            Value::Object(Map::from_iter([
                                (
                                    "op".into(),
                                    Value::Object(Map::from_iter([
                                        ("type".into(), Value::from("string")),
                                        ("enum".into(), Value::Array(vec![Value::from("edit")])),
                                    ])),
                                ),
                                (
                                    "path".into(),
                                    Value::Object(Map::from_iter([(
                                        "type".into(),
                                        Value::from("string"),
                                    )])),
                                ),
                                (
                                    "hunks".into(),
                                    Value::Object(Map::from_iter([
                                        ("type".into(), Value::from("array")),
                                        ("minItems".into(), Value::from(1)),
                                        (
                                            "items".into(),
                                            Value::Object(Map::from_iter([
                                                ("type".into(), Value::from("object")),
                                                (
                                                    "properties".into(),
                                                    Value::Object(Map::from_iter([
                                                        (
                                                            "context_before".into(),
                                                            Value::Object(Map::from_iter([
                                                                (
                                                                    "type".into(),
                                                                    Value::from("string"),
                                                                ),
                                                                ("default".into(), Value::from("")),
                                                            ])),
                                                        ),
                                                        (
                                                            "old".into(),
                                                            Value::Object(Map::from_iter([(
                                                                "type".into(),
                                                                Value::from("string"),
                                                            )])),
                                                        ),
                                                        (
                                                            "new".into(),
                                                            Value::Object(Map::from_iter([(
                                                                "type".into(),
                                                                Value::from("string"),
                                                            )])),
                                                        ),
                                                        (
                                                            "context_after".into(),
                                                            Value::Object(Map::from_iter([
                                                                (
                                                                    "type".into(),
                                                                    Value::from("string"),
                                                                ),
                                                                ("default".into(), Value::from("")),
                                                            ])),
                                                        ),
                                                    ])),
                                                ),
                                                (
                                                    "required".into(),
                                                    Value::Array(vec![
                                                        Value::from("old"),
                                                        Value::from("new"),
                                                    ]),
                                                ),
                                                ("additionalProperties".into(), Value::from(false)),
                                            ])),
                                        ),
                                    ])),
                                ),
                            ])),
                        ),
                        (
                            "required".into(),
                            Value::Array(vec![
                                Value::from("op"),
                                Value::from("path"),
                                Value::from("hunks"),
                            ]),
                        ),
                        ("additionalProperties".into(), Value::from(false)),
                    ])),
                    Value::Object(Map::from_iter([
                        ("type".into(), Value::from("object")),
                        (
                            "properties".into(),
                            Value::Object(Map::from_iter([
                                (
                                    "op".into(),
                                    Value::Object(Map::from_iter([
                                        ("type".into(), Value::from("string")),
                                        ("enum".into(), Value::Array(vec![Value::from("delete")])),
                                    ])),
                                ),
                                (
                                    "path".into(),
                                    Value::Object(Map::from_iter([(
                                        "type".into(),
                                        Value::from("string"),
                                    )])),
                                ),
                            ])),
                        ),
                        (
                            "required".into(),
                            Value::Array(vec![Value::from("op"), Value::from("path")]),
                        ),
                        ("additionalProperties".into(), Value::from(false)),
                    ])),
                ]),
            ),
        ]));
        let output_schema = Value::Object(Map::from_iter([
            ("type".into(), Value::from("object")),
            (
                "properties".into(),
                Value::Object(Map::from_iter([
                    (
                        "path".into(),
                        Value::Object(Map::from_iter([("type".into(), Value::from("string"))])),
                    ),
                    (
                        "status".into(),
                        Value::Object(Map::from_iter([
                            ("type".into(), Value::from("string")),
                            (
                                "enum".into(),
                                Value::Array(vec![
                                    Value::from("added"),
                                    Value::from("edited"),
                                    Value::from("deleted"),
                                ]),
                            ),
                        ])),
                    ),
                ])),
            ),
            (
                "required".into(),
                Value::Array(vec![Value::from("path"), Value::from("status")]),
            ),
            ("additionalProperties".into(), Value::from(false)),
        ]));
        Self {
            root,
            spec: ToolSpec::new(
                ToolName::new("edit"),
                "Apply exact, git-style text hunks to one file. Anchors must match exactly once.",
                input_schema,
            )
            .with_output_schema(output_schema)
            .with_annotations(ToolAnnotations::new()),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum EditInput {
    Add { path: String, content: String },
    Edit { path: String, hunks: Vec<Hunk> },
    Delete { path: String },
}

#[derive(Deserialize)]
struct Hunk {
    #[serde(default)]
    context_before: String,
    old: String,
    new: String,
    #[serde(default)]
    context_after: String,
}

#[async_trait]
impl Tool for EditTool {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        mut request: ToolRequest,
        _context: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input: EditInput = serde_json::from_value(std::mem::take(&mut request.input))
            .map_err(|error| ToolError::InvalidInput(error.to_string()))?;
        let path = match &input {
            EditInput::Add { path, .. }
            | EditInput::Edit { path, .. }
            | EditInput::Delete { path } => rooted(&self.root, path)?,
        };
        let (request, path, status, projection) =
            tokio::task::spawn_blocking(move || execute_edit(request, input, path))
                .await
                .map_err(|error| ToolError::Internal(error.to_string()))??;
        if let Some(line) = projection.location {
            crate::protocols::acp::tool_projection::location(&request, &path, line);
        }
        if let Some((old, new)) = projection.diff {
            crate::protocols::acp::tool_projection::diff(
                &request,
                &path,
                old.as_deref(),
                new.as_deref(),
            );
        }
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(Value::Object(Map::from_iter([
                (
                    "path".into(),
                    serde_json::to_value(path.strip_prefix(&self.root).unwrap_or(&path))
                        .map_err(|error| ToolError::Internal(error.to_string()))?,
                ),
                ("status".into(), Value::from(status)),
            ]))),
        )))
    }
}

#[derive(Default)]
struct EditProjection {
    location: Option<u32>,
    diff: Option<(Option<String>, Option<String>)>,
}

fn execute_edit(
    request: ToolRequest,
    input: EditInput,
    path: PathBuf,
) -> Result<(ToolRequest, PathBuf, &'static str, EditProjection), ToolError> {
    let mut projection = EditProjection::default();
    let status = match input {
        EditInput::Add { content, .. } => {
            if path.exists() {
                return Err(ToolError::ExecutionFailed(format!(
                    "{} already exists",
                    path.display()
                )));
            }
            write_atomic(&path, content.as_bytes())?;
            if crate::protocols::acp::tool_projection::wants_diff(&request, 0) {
                projection.diff = Some((None, Some(content)));
            }
            "added"
        }
        EditInput::Edit { hunks, .. } => {
            let original = fs::read_to_string(&path).map_err(io_error)?;
            let keep_original =
                crate::protocols::acp::tool_projection::wants_diff(&request, original.len());
            let crlf = original.contains("\r\n");
            let (saved_original, mut content) = if crlf {
                let normalized = normalize_newlines(&original).into_owned();
                (keep_original.then_some(original), normalized)
            } else if keep_original {
                let cloned = original.clone();
                (Some(original), cloned)
            } else {
                (None, original)
            };
            let mut first_line = None;
            for hunk in hunks {
                let (updated, line) = apply_hunk(content, hunk)?;
                content = updated;
                first_line.get_or_insert(line);
            }
            if crlf {
                content = content.replace('\n', "\r\n");
            }
            write_atomic(&path, content.as_bytes())?;
            projection.location = first_line;
            if let Some(original) = saved_original {
                projection.diff = Some((Some(original), Some(content)));
            }
            "edited"
        }
        EditInput::Delete { .. } => {
            let original = crate::protocols::acp::tool_projection::deletion_text(&request, &path);
            fs::remove_file(&path).map_err(io_error)?;
            if let Some(original) = original {
                projection.diff = Some((Some(original), None));
            }
            "deleted"
        }
    };
    Ok((request, path, status, projection))
}

fn apply_hunk(mut content: String, hunk: Hunk) -> Result<(String, u32), ToolError> {
    let before = normalize_newlines(&hunk.context_before);
    let old = normalize_newlines(&hunk.old);
    let new = normalize_newlines(&hunk.new);
    let after = normalize_newlines(&hunk.context_after);
    let anchor: Cow<'_, str> = if before.is_empty() && after.is_empty() {
        Cow::Borrowed(old.as_ref())
    } else {
        Cow::Owned(format!("{before}{old}{after}"))
    };
    if anchor.is_empty() {
        return Err(ToolError::InvalidInput(
            "an edit hunk needs an anchor".into(),
        ));
    }
    let mut matches = content
        .match_indices(anchor.as_ref())
        .map(|(index, _)| index);
    let Some(start) = matches.next() else {
        return Err(ToolError::ExecutionFailed(
            "hunk anchor did not match".into(),
        ));
    };
    if matches.next().is_some() {
        return Err(ToolError::ExecutionFailed(
            "hunk anchor is ambiguous".into(),
        ));
    }
    let old_start = start + before.len();
    let line = u32::try_from(
        content[..old_start]
            .bytes()
            .filter(|byte| *byte == b'\n')
            .count(),
    )
    .unwrap_or(u32::MAX)
    .saturating_add(1);
    content.replace_range(old_start..old_start + old.len(), &new);
    Ok((content, line))
}

fn rooted(root: &Path, value: &str) -> Result<PathBuf, ToolError> {
    if value.is_empty() {
        return Err(ToolError::InvalidInput("path must be non-empty".into()));
    }
    let path = Path::new(value);
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        root.join(path)
    })
}

fn normalize_newlines(value: &str) -> Cow<'_, str> {
    if value.contains("\r\n") {
        Cow::Owned(value.replace("\r\n", "\n"))
    } else {
        Cow::Borrowed(value)
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), ToolError> {
    let parent = path
        .parent()
        .ok_or_else(|| ToolError::InvalidInput("file has no parent directory".into()))?;
    fs::create_dir_all(parent).map_err(io_error)?;
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("edit");
    let temp = parent.join(format!(
        ".{name}.kit-{}-{}",
        std::process::id(),
        NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
    ));
    fs::write(&temp, bytes).map_err(io_error)?;
    if let Ok(metadata) = fs::metadata(path)
        && let Err(error) = fs::set_permissions(&temp, metadata.permissions())
    {
        let _ = fs::remove_file(&temp);
        return Err(io_error(error));
    }
    if let Err(error) = fs::rename(&temp, path) {
        let _ = fs::remove_file(&temp);
        return Err(io_error(error));
    }
    Ok(())
}

fn io_error(error: std::io::Error) -> ToolError {
    ToolError::ExecutionFailed(error.to_string())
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
    fn hunk_requires_one_exact_anchor() {
        let hunk = || Hunk {
            context_before: "a\n".into(),
            old: "b\n".into(),
            new: "x\n".into(),
            context_after: "c\n".into(),
        };
        assert_eq!(
            apply_hunk("a\nb\nc\n".into(), hunk()).unwrap(),
            ("a\nx\nc\n".into(), 2)
        );
        assert!(apply_hunk("missing\n".into(), hunk()).is_err());
        assert!(apply_hunk("a\nb\nc\na\nb\nc\n".into(), hunk()).is_err());
    }

    #[test]
    fn accepts_paths_outside_root() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        assert_eq!(
            rooted(root.path(), "../outside").unwrap(),
            root.path().join("../outside")
        );
        assert_eq!(
            rooted(root.path(), outside.path().to_str().unwrap()).unwrap(),
            outside.path()
        );
        assert!(rooted(root.path(), "").is_err());
    }

    #[tokio::test]
    async fn invoke_adds_edits_and_deletes() {
        use std::sync::Arc;

        use agentkit_core::{MetadataMap, SessionId, ToolCallId, TurnId};
        use agentkit_tools_core::{AllowAllPermissions, OwnedToolContext};

        let root = tempfile::tempdir().unwrap();
        let tool = EditTool::new(root.path().to_path_buf());
        let session = SessionId::new("sess-edit");
        let turn = TurnId::new("turn-1");
        let context = OwnedToolContext {
            session_id: session.clone(),
            turn_id: turn.clone(),
            metadata: MetadataMap::new(),
            permissions: Arc::new(AllowAllPermissions),
            resources: Arc::new(()),
            cancellation: None,
            execution_scope: None,
            approved_request: None,
        };

        let make_request = |input| {
            ToolRequest::new(
                ToolCallId::new("call-1"),
                ToolName::new("edit"),
                input,
                session.clone(),
                turn.clone(),
            )
        };

        tool.invoke(
            make_request(serde_json::json!({
                "op": "add",
                "path": "hello.txt",
                "content": "one\ntwo\nthree\n"
            })),
            &mut context.borrowed(),
        )
        .await
        .unwrap();
        assert_eq!(
            fs::read_to_string(root.path().join("hello.txt")).unwrap(),
            "one\ntwo\nthree\n"
        );

        tool.invoke(
            make_request(serde_json::json!({
                "op": "edit",
                "path": "hello.txt",
                "hunks": [{"old": "two\n", "new": "TWO\n"}]
            })),
            &mut context.borrowed(),
        )
        .await
        .unwrap();
        assert_eq!(
            fs::read_to_string(root.path().join("hello.txt")).unwrap(),
            "one\nTWO\nthree\n"
        );

        tool.invoke(
            make_request(serde_json::json!({
                "op": "delete",
                "path": "hello.txt"
            })),
            &mut context.borrowed(),
        )
        .await
        .unwrap();
        assert!(!root.path().join("hello.txt").exists());
    }
}
