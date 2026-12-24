//! Bounded, lossless discovery: the catalog remains canonical; projections never
//! enter the execution registry. References are content-derived, not stored state.
use super::*;

const PREVIEW_BYTES: usize = 512;
const INLINE_BYTES: usize = 4096;

fn object<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Object(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

pub(super) struct DiscoveryScope {
    session: String,
    directory: PathBuf,
}

impl DiscoveryScope {
    pub(super) fn new(artifact_root: &Path, request: &ToolRequest) -> Self {
        Self {
            session: request.session_id.to_string(),
            directory: crate::artifacts::session_directory(
                &crate::artifacts::session_directory(artifact_root, &request.session_id.0),
                &request.call_id.0,
            ),
        }
    }

    #[cfg(test)]
    pub(super) fn testing() -> Self {
        Self {
            session: "test".into(),
            directory: std::env::temp_dir().join("kit-schema-tests"),
        }
    }

    fn reference(&self, server: &str, fingerprint: &[u8], spec: &ToolSpec) -> String {
        let schema = spec.input_schema.to_string();
        let mut digest = blake3::Hasher::new();
        for bytes in [
            self.session.as_bytes(),
            server.as_bytes(),
            fingerprint,
            spec.name.0.as_bytes(),
            spec.description.as_bytes(),
            schema.as_bytes(),
        ] {
            digest.update(&(bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
        }
        format!("schema_v1_{}", digest.finalize().to_hex())
    }

    // All callers run on a blocking task. ArtifactTool enforces session ownership
    // and reads both disk-backed and resilient-filesystem retained bytes.
    fn text(&self, output: &mut Value, field: &str, text: &str) -> Result<(), ToolError> {
        let mut end = text.len().min(PREVIEW_BYTES);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        output[field] = Value::from(&text[..end]);
        if end != text.len() {
            let digest = blake3::hash(text.as_bytes());
            let path = crate::artifacts::write(
                &self
                    .directory
                    .join(format!("schema-{}.txt", digest.to_hex())),
                text.as_bytes(),
            )
            .map_err(|error| {
                ToolError::ExecutionFailed(format!("could not retain schema text: {error}"))
            })?;
            output[format!("{field}_truncated")] = Value::Bool(true);
            output[format!("{field}_artifact")] = object([
                (
                    "path",
                    path.to_str()
                        .ok_or_else(|| {
                            ToolError::ExecutionFailed("schema artifact path is not UTF-8".into())
                        })?
                        .into(),
                ),
                ("total_bytes", text.len().into()),
            ]);
        }
        Ok(())
    }
}

pub(super) fn search_entry(
    scope: &DiscoveryScope,
    server: &str,
    fingerprint: &[u8],
    spec: &ToolSpec,
) -> Result<Value, ToolError> {
    let mut entry = Value::Object(Map::new());
    scope.text(&mut entry, "name", &spec.name.0)?;
    scope.text(&mut entry, "description", &spec.description)?;
    if crate::compose_output::value_json_bytes_within(&spec.input_schema, INLINE_BYTES).is_some()
        && !has_long_description(&spec.input_schema)
    {
        entry["input_schema"] = spec.input_schema.clone();
    } else {
        entry["schema_ref"] = Value::from(scope.reference(server, fingerprint, spec));
        entry["schema_incomplete"] = Value::Bool(true);
    }
    Ok(entry)
}

// A small schema may still contain disproportionately long prose. Defer it to
// the walker too, so nested descriptions use the same lossless artifact path.
fn has_long_description(value: &Value) -> bool {
    match value {
        Value::Object(values) => values.iter().any(|(key, value)| {
            (key == "description"
                && value
                    .as_str()
                    .is_some_and(|text| text.len() > PREVIEW_BYTES))
                || has_long_description(value)
        }),
        Value::Array(values) => values.iter().any(has_long_description),
        _ => false,
    }
}

#[derive(Clone)]
pub struct ToolSchema {
    runtime: McpRuntime,
    artifact_root: PathBuf,
    spec: ToolSpec,
}

impl ToolSchema {
    pub fn new(runtime: McpRuntime, artifact_root: PathBuf) -> Self {
        let string = object([("type", "string".into())]);
        let integer = object([("type", "integer".into())]);
        let boolean = object([("type", "boolean".into())]);
        let node = object([("type", "object".into())]);
        let input_schema = object([
            ("type", "object".into()),
            (
                "properties",
                object([
                    ("schema_ref", string.clone()),
                    (
                        "pointer",
                        object([("type", "string".into()), ("default", "".into())]),
                    ),
                    (
                        "offset",
                        object([
                            ("type", "integer".into()),
                            ("minimum", 0.into()),
                            ("default", 0.into()),
                        ]),
                    ),
                    (
                        "limit",
                        object([
                            ("type", "integer".into()),
                            ("minimum", 1.into()),
                            ("maximum", 32.into()),
                            ("default", 16.into()),
                        ]),
                    ),
                ]),
            ),
            ("required", vec![Value::from("schema_ref")].into()),
            ("additionalProperties", false.into()),
        ]);
        let output_schema = object([
            ("type", "object".into()),
            (
                "properties",
                object([
                    ("schema_ref", string.clone()),
                    ("pointer", string),
                    ("node", node.clone()),
                    (
                        "children",
                        object([("type", "array".into()), ("items", node)]),
                    ),
                    ("total_children", integer.clone()),
                    ("next_offset", integer),
                    ("incomplete", boolean.clone()),
                    ("children_incomplete", boolean),
                ]),
            ),
            (
                "required",
                [
                    "schema_ref",
                    "node",
                    "children",
                    "total_children",
                    "incomplete",
                    "children_incomplete",
                ]
                .into_iter()
                .map(Value::from)
                .collect::<Vec<_>>()
                .into(),
            ),
        ]);
        Self {
            runtime,
            artifact_root,
            spec: ToolSpec::new(ToolName::new("tool_schema"),
                "Inspect a tool’s input schema using the schema_ref returned by tool_search. Omit pointer to list the root’s children. To explore a nested object or array, pass a child’s returned JSON Pointer as pointer (for example, /properties/command). Use next_offset as offset with the same pointer to list more children; limit defaults to 16, maximum 32. Views are shallow: follow child pointers to inspect types, required fields, constraints, and alternatives before constructing tool arguments. Schema references such as $ref are not expanded; inspect local targets with the same schema_ref (for example, #/$defs/Query becomes /$defs/Query). Truncated text includes an artifact path for reading the full content with artifact; do not use truncated pointer previews as addresses. If schema_ref is rejected, run tool_search again.",
                input_schema).with_output_schema(output_schema),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaInput {
    schema_ref: String,
    #[serde(default)]
    pointer: String,
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_limit")]
    limit: usize,
}
fn default_limit() -> usize {
    16
}

#[async_trait]
impl Tool for ToolSchema {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn invoke(
        &self,
        request: ToolRequest,
        _: &mut ToolContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        let input: SchemaInput = <SchemaInput as serde::Deserialize>::deserialize(&request.input)
            .map_err(|error| ToolError::InvalidInput(error.to_string()))?;
        if !(1..=32).contains(&input.limit) {
            return Err(ToolError::InvalidInput(
                "limit must be between 1 and 32".into(),
            ));
        }
        let scope = DiscoveryScope::new(&self.artifact_root, &request);
        let mut catalog = self
            .runtime
            .discovery_catalog(false, super::login::Reload::Discover)
            .await?;
        self.runtime
            .inner
            .sound
            .include_cached(&self.runtime.inner.credential_storage, &mut catalog)
            .await;
        let output = tokio::task::spawn_blocking(move || {
            for (server, tools) in catalog.tools {
                for spec in tools.iter() {
                    if scope.reference(&server, &catalog.records[&server].fingerprint, spec)
                        == input.schema_ref
                    {
                        return walk(&scope, &spec.input_schema, &input);
                    }
                }
            }
            Err(ToolError::InvalidInput(
                "stale or out-of-scope schema_ref; run tool_search again".into(),
            ))
        })
        .await
        .map_err(|error| ToolError::ExecutionFailed(error.to_string()))??;
        Ok(ToolResult::new(ToolResultPart::success(
            request.call_id,
            ToolOutput::structured(output),
        )))
    }
}

fn summary(scope: &DiscoveryScope, value: &Value, pointer: &str) -> Result<Value, ToolError> {
    let kind = match value {
        Value::Object(_) => "object",
        Value::Array(_) => "array",
        Value::String(_) => "string",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::Null => "null",
    };
    let mut result = object([("kind", kind.into()), ("incomplete", false.into())]);
    scope.text(&mut result, "pointer", pointer)?;
    match value {
        Value::Object(children) => {
            result["child_count"] = children.len().into();
            result["incomplete"] = (!children.is_empty()).into();
            if let Some(Value::String(description)) = children.get("description") {
                scope.text(&mut result, "description", description)?;
            }
        }
        Value::Array(children) => {
            result["child_count"] = children.len().into();
            result["incomplete"] = (!children.is_empty()).into();
        }
        Value::String(text) => {
            let field = if pointer.ends_with("/description") {
                "description"
            } else {
                "value"
            };
            scope.text(&mut result, field, text)?;
            result["incomplete"] = (text.len() > PREVIEW_BYTES).into();
        }
        scalar => result["value"] = scalar.clone(),
    }
    result["incomplete"] =
        (result["incomplete"] == true || result["pointer_truncated"] == true).into();
    Ok(result)
}

fn walk(scope: &DiscoveryScope, schema: &Value, input: &SchemaInput) -> Result<Value, ToolError> {
    // serde_json's pointer walker accepts ~ escapes permissively; reject malformed
    // RFC 6901 tokens explicitly rather than silently addressing a different key.
    if (!input.pointer.is_empty() && !input.pointer.starts_with('/'))
        || input
            .pointer
            .split('~')
            .skip(1)
            .any(|part| !part.starts_with(['0', '1']))
    {
        return Err(ToolError::InvalidInput("invalid JSON Pointer".into()));
    }
    let node = schema
        .pointer(&input.pointer)
        .ok_or_else(|| ToolError::InvalidInput("JSON Pointer does not exist".into()))?;
    let total = match node {
        Value::Object(v) => v.len(),
        Value::Array(v) => v.len(),
        _ => 0,
    };
    if input.offset > total {
        return Err(ToolError::InvalidInput("offset exceeds child count".into()));
    }
    let mut output = object([
        ("schema_ref", input.schema_ref.clone().into()),
        ("node", summary(scope, node, &input.pointer)?),
        ("children", Value::Array(Vec::new())),
        ("total_children", total.into()),
        ("incomplete", false.into()),
        ("children_incomplete", false.into()),
    ]);
    scope.text(&mut output, "pointer", &input.pointer)?;
    let mut used = crate::compose_output::value_json_bytes_within(&output, SEARCH_RESULT_BYTE_CAP)
        .unwrap_or(SEARCH_RESULT_BYTE_CAP + 1);
    let mut children = Vec::new();
    let mut child_pointer = String::with_capacity(input.pointer.len() + 32);
    child_pointer.push_str(&input.pointer);
    child_pointer.push('/');
    let prefix_len = child_pointer.len();
    let mut append_child = |child_ptr: &str, value: &Value| -> Result<bool, ToolError> {
        let child = summary(scope, value, child_ptr)?;
        // Reserve envelope/continuation room. Each single summary is bounded;
        // escaped UTF-8 and artifact paths count toward the actual JSON budget.
        let Some(remaining) = SEARCH_RESULT_BYTE_CAP.checked_sub(used.saturating_add(256)) else {
            return Ok(false);
        };
        let Some(child_bytes) = crate::compose_output::value_json_bytes_within(&child, remaining)
        else {
            return Ok(false);
        };
        used += child_bytes + 1;
        children.push(child);
        Ok(true)
    };
    match node {
        Value::Object(values) => {
            for (key, value) in values.iter().skip(input.offset).take(input.limit) {
                if key.contains(['~', '/']) {
                    for ch in key.chars() {
                        match ch {
                            '~' => child_pointer.push_str("~0"),
                            '/' => child_pointer.push_str("~1"),
                            _ => child_pointer.push(ch),
                        }
                    }
                } else {
                    child_pointer.push_str(key);
                }
                let kept = append_child(&child_pointer, value)?;
                child_pointer.truncate(prefix_len);
                if !kept {
                    break;
                }
            }
        }
        Value::Array(values) => {
            for (index, value) in values
                .iter()
                .enumerate()
                .skip(input.offset)
                .take(input.limit)
            {
                use std::fmt::Write as _;
                let _ = write!(child_pointer, "{index}");
                let kept = append_child(&child_pointer, value)?;
                child_pointer.truncate(prefix_len);
                if !kept {
                    break;
                }
            }
        }
        _ => {}
    }
    let next = input.offset + children.len();
    let children_incomplete = input.offset != 0 || next < total;
    output["incomplete"] = (output["pointer_truncated"] == true
        || children_incomplete
        || children.iter().any(|v| v["incomplete"] == true)
        || (total == 0 && output["node"]["incomplete"] == true))
        .into();
    output["children_incomplete"] = children_incomplete.into();
    output["children"] = children.into();
    if next < total {
        if next == input.offset {
            return Err(ToolError::ExecutionFailed(
                "schema child exceeds response budget".into(),
            ));
        }
        output["next_offset"] = next.into();
    }
    if crate::compose_output::value_json_bytes_within(&output, SEARCH_RESULT_BYTE_CAP).is_none() {
        return Err(ToolError::ExecutionFailed(
            "schema response exceeds byte cap".into(),
        ));
    }
    Ok(output)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn schema_walk_bounds_escaped_strings_and_long_pointers() {
        let directory = tempfile::tempdir().unwrap();
        let scope = DiscoveryScope {
            session: "bounded".into(),
            directory: directory.path().to_path_buf(),
        };
        let key = format!("~/{}", "é\u{0001}".repeat(1000));
        let object = Value::Object(
            (0..40)
                .map(|index| {
                    (
                        format!("{key}{index}"),
                        json!({"description":"🦀\u{0001}".repeat(2000)}),
                    )
                })
                .collect(),
        );
        let input = SchemaInput {
            schema_ref: "ref".into(),
            pointer: String::new(),
            offset: 0,
            limit: 32,
        };
        let result = walk(&scope, &object, &input).unwrap();
        assert!(result.to_string().len() <= SEARCH_RESULT_BYTE_CAP);
        assert!(result["next_offset"].as_u64().unwrap() > 0);
        let child = &result["children"][0];
        assert_eq!(child["pointer_truncated"], true);
        assert_eq!(child["description_truncated"], true);
        assert_eq!(child["description_artifact"]["total_bytes"], 10000);
        assert_eq!(result["incomplete"], true);
        assert_eq!(object.as_object().unwrap().len(), 40);
    }

    #[test]
    fn schema_walk_marks_truncated_scalar_pointers_incomplete() {
        let directory = tempfile::tempdir().unwrap();
        let scope = DiscoveryScope {
            session: "pointer".into(),
            directory: directory.path().to_path_buf(),
        };
        let schema = json!({"x".repeat(600): true});
        let result = walk(
            &scope,
            &schema,
            &SchemaInput {
                schema_ref: "ref".into(),
                pointer: String::new(),
                offset: 0,
                limit: 16,
            },
        )
        .unwrap();
        assert_eq!(result["children"][0]["pointer_truncated"], true);
        assert_eq!(result["children"][0]["incomplete"], true);
        assert_eq!(result["incomplete"], true);
    }

    #[test]
    fn schema_walk_validates_pointers_and_offsets() {
        let scope = DiscoveryScope::testing();
        let schema = json!({"~/":{"enum":["one",false,null]},"ref":{"$ref":"#/ref"},"empty":{}});
        for pointer in ["not-root", "/~", "/~2", "/missing", "/~0~1/enum/01"] {
            assert!(
                walk(
                    &scope,
                    &schema,
                    &SchemaInput {
                        schema_ref: "ref".into(),
                        pointer: pointer.into(),
                        offset: 0,
                        limit: 16
                    }
                )
                .is_err(),
                "{pointer}"
            );
        }
        let result = walk(
            &scope,
            &schema,
            &SchemaInput {
                schema_ref: "ref".into(),
                pointer: "/~0~1/enum/1".into(),
                offset: 0,
                limit: 16,
            },
        )
        .unwrap();
        assert_eq!(result["node"]["value"], false);
        assert_eq!(result["incomplete"], false);
        let result = walk(
            &scope,
            &schema,
            &SchemaInput {
                schema_ref: "ref".into(),
                pointer: "/ref".into(),
                offset: 0,
                limit: 16,
            },
        )
        .unwrap();
        assert_eq!(result["children"][0]["value"], "#/ref");
        assert_eq!(result["incomplete"], false);
    }

    #[test]
    fn schema_walk_escapes_child_pointers_and_respects_budget_incrementally() {
        let scope = DiscoveryScope::testing();
        let mut props = Map::new();
        for i in 0..32 {
            props.insert(
                format!("a~b/c_{i:02}"),
                json!({
                    "type": "string",
                    "description": "\\".repeat(PREVIEW_BYTES),
                }),
            );
        }
        let schema = Value::Object(props);
        let result = walk(
            &scope,
            &schema,
            &SchemaInput {
                schema_ref: "schema_v1_test".into(),
                pointer: String::new(),
                offset: 0,
                limit: 32,
            },
        )
        .unwrap();
        let children = result["children"].as_array().unwrap();
        assert!(!children.is_empty() && children.len() < 32);
        assert_eq!(children[0]["pointer"], "/a~0b~1c_00");
        assert_eq!(result["next_offset"], children.len());
        assert_eq!(result["children_incomplete"], true);
        assert!(serde_json::to_vec(&result).unwrap().len() <= SEARCH_RESULT_BYTE_CAP);
    }
}
