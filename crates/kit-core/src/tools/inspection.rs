//! Discovery's complete tool surface, including nested Runlet calls.
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};

use agentkit_core::{ToolOutput, ToolResultPart};
use agentkit_tools_core::{
    Tool, ToolAnnotations, ToolContext, ToolError, ToolName, ToolRegistry, ToolRequest, ToolResult,
    ToolSpec,
};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use super::{Observed, ReadFileTool};

const MAX_OUTPUT: usize = 16 * 1024;
const MAX_FILE: usize = 1024 * 1024;

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub(crate) fn registry(root: &Path) -> ToolRegistry {
    let spec = ToolSpec::new(
        ToolName::new("inspect"),
        "List files recursively under a workspace directory, or read numbered lines of a UTF-8 file. \
         Supply query to search either for literal text. Use start_line (1-based) to continue a file. \
         Bounded to 2048 entries, 1 MiB per file, 8 MiB total input and 16 KiB output; narrow path if truncated.",
        object([
            ("type", "object".into()),
            ("properties", object([
                ("path", object([("type", "string".into()), ("minLength", 1.into()), ("maxLength", 4096.into())])),
                ("query", object([("type", "string".into()), ("minLength", 1.into()), ("maxLength", 256.into())])),
                ("start_line", object([("type", "integer".into()), ("minimum", 1.into())])),
            ])),
            ("required", vec!["path"].into()),
            ("additionalProperties", false.into()),
        ]),
    )
    .with_output_schema(object([
        ("type", "object".into()),
        ("properties", object([
            ("content", object([("type", "string".into())])),
            ("truncated", object([("type", "boolean".into())])),
        ])),
        ("required", vec!["content", "truncated"].into()),
        ("additionalProperties", false.into()),
    ]))
    .with_annotations(ToolAnnotations::read_only());
    ToolRegistry::new()
        .with(Observed::new(Inspect {
            root: root.to_owned(),
            spec,
        }))
        .with(Observed::new(ReadFileTool::new(root.to_owned())).with_root(root.to_owned()))
}

struct Inspect {
    root: PathBuf,
    spec: ToolSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    path: String,
    query: Option<String>,
    start_line: Option<usize>,
}

#[async_trait]
impl Tool for Inspect {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input: Input = serde_json::from_value(request.input)
            .map_err(|e| ToolError::InvalidInput(e.to_string()))?;
        let root = self.root.clone();
        let (content, truncated) = tokio::task::spawn_blocking(move || inspect(&root, input))
            .await
            .map_err(|e| ToolError::Internal(e.to_string()))?
            .map_err(|e| ToolError::ExecutionFailed(e.to_string()))?;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(object([
                ("content", content.into()),
                ("truncated", truncated.into()),
            ])),
        )))
    }
}

fn inspect(root: &Path, input: Input) -> std::io::Result<(String, bool)> {
    let root = root.canonicalize()?;
    let path = root.join(input.path).canonicalize()?;
    if !path.starts_with(&root) || !(path.is_dir() || path.is_file()) {
        return Err(std::io::Error::other(
            "expected a workspace directory or regular file",
        ));
    }
    let listing = path.is_dir() && input.query.is_none();
    let mut content = String::new();
    let mut remaining = 8 * MAX_FILE;
    let mut truncated = false;
    for (index, entry) in ignore::WalkBuilder::new(&path).build().enumerate() {
        if index >= 2048 || remaining == 0 {
            return Ok((content, true));
        }
        let Ok(entry) = entry else {
            truncated = true;
            continue;
        };
        if !entry.file_type().is_some_and(|ty| ty.is_file()) {
            continue;
        }
        let file = entry.path();
        let name = file.strip_prefix(&root).unwrap_or(file).display();
        if listing {
            content.push_str(&format!("{name}\n"));
        } else {
            let mut bytes = Vec::new();
            let limit = remaining.min(MAX_FILE);
            let result =
                File::open(file).and_then(|file| file.take(limit as u64).read_to_end(&mut bytes));
            remaining -= bytes.len();
            if let Err(error) = result {
                if file == path {
                    return Err(error);
                }
                truncated = true;
                continue;
            }
            truncated |= bytes.len() == limit;
            if bytes.contains(&0) {
                continue;
            }
            let text = String::from_utf8_lossy(&bytes);
            for (i, line) in text
                .lines()
                .enumerate()
                .skip(input.start_line.unwrap_or(1).saturating_sub(1))
            {
                if input.query.as_ref().is_none_or(|q| line.contains(q)) {
                    content.push_str(&format!("{name}:{}:{line}\n", i + 1));
                    if content.len() >= MAX_OUTPUT {
                        break;
                    }
                }
            }
        }
        if content.len() >= MAX_OUTPUT {
            content.truncate(content.floor_char_boundary(MAX_OUTPUT));
            return Ok((content, true));
        }
    }
    Ok((content, truncated))
}

#[cfg(test)]
#[allow(clippy::disallowed_macros, clippy::disallowed_methods)]
mod tests {
    use super::*;

    #[test]
    fn only_inspection_tools_resolve() {
        let registry = registry(Path::new("."));
        assert_eq!(registry.specs().len(), 2);
        for name in ["inspect", "read_file"] {
            assert!(registry.get(&ToolName::new(name)).is_some());
        }
        for name in ["shell", "edit", "subagent", "tool", "ask_user"] {
            assert!(registry.get(&ToolName::new(name)).is_none());
        }
    }

    #[test]
    fn inspect_lists_searches_and_bounds_workspace_reads() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let read = |path: &str, query: Option<&str>| {
            inspect(
                root,
                Input {
                    path: path.into(),
                    query: query.map(str::to_owned),
                    start_line: None,
                },
            )
        };
        std::fs::write(root.join("a"), "first\nsecond\n").unwrap();
        assert_eq!(read(".", None).unwrap().0, "a\n");
        assert_eq!(read(".", Some("eco")).unwrap().0, "a:2:second\n");
        assert_eq!(read("a", None).unwrap().0, "a:1:first\na:2:second\n");
        assert!(read("..", None).is_err());
        std::fs::write(root.join("a"), "界".repeat(MAX_OUTPUT)).unwrap();
        let (text, truncated) = read("a", None).unwrap();
        assert!(truncated && text.len() <= MAX_OUTPUT);
    }
}
