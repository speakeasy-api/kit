use std::{path::Path, sync::Arc};

use agentkit_core::{Part, ToolOutput, TurnCancellation};
use agentkit_tools_core::ToolError;
use serde_json::{Map, Value};

pub(crate) const MAX_MODEL_OUTPUT_BYTES: usize = 8 * 1024;

// Direct Runlet returns of text are delivered as JSON strings. A serialized
// JSON fragment can be charged separately by subtracting its two outer quotes.
pub(crate) fn model_json_string_bytes(value: &Value) -> usize {
    2usize.saturating_add(value_json_bytes_inner(value, true, usize::MAX).unwrap_or(usize::MAX))
}

#[doc(hidden)]
pub fn value_json_bytes_within(value: &Value, budget: usize) -> Option<usize> {
    value_json_bytes_inner(value, false, budget)
}

pub(crate) fn map_json_bytes_within(entries: &Map<String, Value>, budget: usize) -> Option<usize> {
    let mut total = 0;
    object_json_bytes_visit(entries, false, budget, &mut total).then_some(total)
}

pub(crate) fn string_json_bytes_within(text: &str, budget: usize) -> Option<usize> {
    json_string_bytes_within(text, false, budget)
}

const SINGLE_EXTRA: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        table[i] = 5;
        i += 1;
    }
    table[b'"' as usize] = 1;
    table[b'\\' as usize] = 1;
    table[0x08] = 1;
    table[0x0C] = 1;
    table[b'\n' as usize] = 1;
    table[b'\r' as usize] = 1;
    table[b'\t' as usize] = 1;
    table
};

const DOUBLE_EXTRA: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        table[i] = 6;
        i += 1;
    }
    table[b'"' as usize] = 3;
    table[b'\\' as usize] = 3;
    table[0x08] = 2;
    table[0x0C] = 2;
    table[b'\n' as usize] = 2;
    table[b'\r' as usize] = 2;
    table[b'\t' as usize] = 2;
    table
};

fn json_string_bytes_within(text: &str, double_escape: bool, remaining: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    let (base, table) = if double_escape {
        (4usize, &DOUBLE_EXTRA)
    } else {
        (2usize, &SINGLE_EXTRA)
    };
    let mut total = base.saturating_add(bytes.len());
    if total > remaining {
        return None;
    }
    for chunk in bytes.chunks(256) {
        let mut extra = 0usize;
        for &byte in chunk {
            extra += usize::from(table[byte as usize]);
        }
        total = total.saturating_add(extra);
        if total > remaining {
            return None;
        }
    }
    Some(total)
}

fn json_number_bytes(number: &serde_json::Number) -> usize {
    if let Some(unsigned) = number.as_u64() {
        return if unsigned == 0 {
            1
        } else {
            unsigned.ilog10() as usize + 1
        };
    }
    if let Some(signed) = number.as_i64() {
        // `as_u64()` already handled non-negative integers.
        return 2 + signed.unsigned_abs().ilog10() as usize;
    }
    struct FmtCounter(usize);
    impl std::fmt::Write for FmtCounter {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            self.0 = self.0.saturating_add(s.len());
            Ok(())
        }
    }
    let mut counter = FmtCounter(0);
    let _ = std::fmt::Write::write_fmt(&mut counter, format_args!("{number}"));
    counter.0
}

fn object_json_bytes_visit(
    entries: &Map<String, Value>,
    double_escape: bool,
    budget: usize,
    total: &mut usize,
) -> bool {
    // `{}` + `,` between entries + `:` after each key.
    let overhead = 2usize
        .saturating_add(entries.len().saturating_sub(1))
        .saturating_add(entries.len());
    *total = total.saturating_add(overhead);
    if *total > budget {
        return false;
    }
    for (key, entry) in entries {
        let remaining = budget - *total;
        let Some(key_bytes) = json_string_bytes_within(key, double_escape, remaining) else {
            return false;
        };
        *total += key_bytes;
        if !value_json_bytes_visit(entry, double_escape, budget, total) {
            return false;
        }
    }
    true
}

fn value_json_bytes_visit(
    value: &Value,
    double_escape: bool,
    budget: usize,
    total: &mut usize,
) -> bool {
    let added = match value {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(number) => json_number_bytes(number),
        Value::String(text) => {
            let remaining = budget - *total;
            let Some(added) = json_string_bytes_within(text, double_escape, remaining) else {
                return false;
            };
            *total += added;
            return true;
        }
        Value::Array(items) => {
            let overhead = 2usize.saturating_add(items.len().saturating_sub(1));
            *total = total.saturating_add(overhead);
            if *total > budget {
                return false;
            }
            for item in items {
                if !value_json_bytes_visit(item, double_escape, budget, total) {
                    return false;
                }
            }
            return true;
        }
        Value::Object(entries) => {
            return object_json_bytes_visit(entries, double_escape, budget, total);
        }
    };
    *total = total.saturating_add(added);
    *total <= budget
}

fn value_json_bytes_inner(value: &Value, double_escape: bool, budget: usize) -> Option<usize> {
    let mut total = 0;
    value_json_bytes_visit(value, double_escape, budget, &mut total).then_some(total)
}

fn fits_json_budget<T: serde::Serialize>(value: &T, budget: usize) -> Result<bool, ToolError> {
    struct BoundedCounter {
        count: usize,
        limit: usize,
    }

    impl std::io::Write for BoundedCounter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.count = self.count.saturating_add(buf.len());
            if self.count > self.limit {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "output exceeds inline budget",
                ));
            }
            Ok(buf.len())
        }

        fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
            self.write(buf).map(|_| ())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut counter = BoundedCounter {
        count: 0,
        limit: budget,
    };
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => Ok(true),
        Err(_) if counter.count > budget => Ok(false),
        Err(error) => Err(ToolError::Internal(error.to_string())),
    }
}

/// Resolve only the final Runlet JSON value. Both foreground and detached
/// completions use this boundary; resolving a reference never reimports its path.
pub(crate) async fn finalize(
    root: &Path,
    session: &str,
    artifact_directory: &Path,
    output: ToolOutput,
    cancellation: Option<TurnCancellation>,
) -> Result<ToolOutput, ToolError> {
    let output = if let ToolOutput::Structured(value) = output {
        let selected_files =
            crate::managed_files::collect_selected_files(&value, cancellation.as_ref())
                .map_err(delivery_failed)?;
        if selected_files.is_empty() {
            ToolOutput::Structured(value)
        } else {
            let store = crate::managed_files::FileStore::new(root);
            let session = session.to_owned();
            let selected = tokio::task::spawn_blocking(move || {
                store.resolve_selected_parts(&session, selected_files, cancellation.as_ref())
            })
            .await
            .map_err(|error| delivery_failed(error.to_string()))?
            .map_err(delivery_failed)?;
            // Keep each position label adjacent to its image, even when the
            // ordinary JSON spills. Reserve label bytes from the text budget.
            let label_bytes = selected
                .iter()
                .filter_map(|part| match part {
                    Part::Text(text) => Some(text.text.len()),
                    _ => None,
                })
                .sum::<usize>();
            if label_bytes > MAX_MODEL_OUTPUT_BYTES / 2 {
                return Err(delivery_failed(
                    "selected image labels exceed the 4 KiB label budget".into(),
                ));
            }
            let text = guard_text(
                artifact_directory,
                ToolOutput::Structured(value),
                MAX_MODEL_OUTPUT_BYTES - label_bytes,
            )
            .await?;
            let mut parts = match text {
                ToolOutput::Structured(value) => vec![Part::structured(value)],
                ToolOutput::Text(text) => vec![Part::text(text)],
                ToolOutput::Parts(parts) => parts,
                ToolOutput::Files(files) => files.into_iter().map(Part::File).collect(),
            };
            parts.extend(selected);
            return Ok(ToolOutput::Parts(parts));
        }
    } else {
        output
    };
    guard(artifact_directory, output).await
}

fn delivery_failed(detail: String) -> ToolError {
    ToolError::ExecutionFailed(format!(
        "compose program completed; selected File delivery failed: {detail}. Side effects may have occurred; do not rerun blindly."
    ))
}

pub(crate) async fn guard(
    artifact_directory: &Path,
    output: ToolOutput,
) -> Result<ToolOutput, ToolError> {
    // Never serialize typed media into a spill artifact or count it as text.
    let (output, media) = match output {
        ToolOutput::Parts(parts) => {
            let (media, text): (Vec<_>, Vec<_>) = parts
                .into_iter()
                .partition(|part| matches!(part, Part::Media(_)));
            (ToolOutput::Parts(text), media)
        }
        output => (output, Vec::new()),
    };
    let text = guard_text(artifact_directory, output, MAX_MODEL_OUTPUT_BYTES).await?;
    if media.is_empty() {
        return Ok(text);
    }
    let mut parts = match text {
        ToolOutput::Text(text) => vec![Part::text(text)],
        ToolOutput::Structured(value) => vec![Part::structured(value)],
        ToolOutput::Parts(parts) => parts,
        ToolOutput::Files(files) => files.into_iter().map(Part::File).collect(),
    };
    parts.extend(media);
    Ok(ToolOutput::Parts(parts))
}

async fn guard_text(
    artifact_directory: &Path,
    output: ToolOutput,
    budget: usize,
) -> Result<ToolOutput, ToolError> {
    let fits = match &output {
        ToolOutput::Text(text) => text.len() <= budget,
        ToolOutput::Structured(value) => value_json_bytes_inner(value, false, budget).is_some(),
        other => fits_json_budget(other, budget)?,
    };
    if fits {
        return Ok(output);
    }

    let body =
        match output {
            ToolOutput::Text(text) => text,
            ToolOutput::Structured(value) => serde_json::to_string(&value)
                .map_err(|error| ToolError::Internal(error.to_string()))?,
            other => serde_json::to_string(&other)
                .map_err(|error| ToolError::Internal(error.to_string()))?,
        };
    let original_bytes = body.len();

    let body = Arc::new(body);
    let artifact_body = Arc::clone(&body);
    let path = artifact_directory.join("compose-output.json");
    let stored = tokio::task::spawn_blocking(move || {
        crate::artifacts::write(&path, artifact_body.as_bytes())
    })
    .await
    .map_err(|error| ToolError::Internal(error.to_string()))?;
    let (artifact, artifact_error) = match stored {
        Ok(path) => (Some(path.display().to_string()), None),
        Err(error) => (None, Some(prefix(&error.to_string(), 256).to_owned())),
    };
    // Artifact storage must not turn an already-executed tool into a failed
    // tool call: retrying that call could duplicate its side effects.
    let stored = artifact.is_some();
    let marker = |start: usize, end: usize| {
        if stored {
            format!(
                "\n...[compose output spilled: bytes {start}..{end} of {original_bytes} omitted here; read them with artifact({{path, offset: {start}}})]...\n"
            )
        } else {
            format!(
                "\n...[tool completed; output truncated: bytes {start}..{end} of {original_bytes} omitted here; artifact storage failed]...\n"
            )
        }
    };
    let marker_bytes = marker(original_bytes, original_bytes).len();
    let mut preview_budget = budget;
    loop {
        let preview = preview(&body, marker, marker_bytes, preview_budget);
        let replacement = Value::Object(Map::from_iter([
            ("preview".into(), Value::from(preview)),
            ("artifact".into(), Value::from(artifact.as_deref())),
            ("original_bytes".into(), Value::from(original_bytes)),
            (
                "artifact_error".into(),
                Value::from(artifact_error.as_deref()),
            ),
        ]));
        let replacement_bytes =
            value_json_bytes_inner(&replacement, false, usize::MAX).unwrap_or(usize::MAX);
        if replacement_bytes <= budget {
            return Ok(ToolOutput::structured(replacement));
        }
        let next_budget = preview_budget
            .saturating_mul(budget)
            .checked_div(replacement_bytes)
            .unwrap_or(0)
            .min(preview_budget.saturating_sub(1))
            .max(marker_bytes);
        if next_budget >= preview_budget {
            return Err(ToolError::Internal(
                "compose spill metadata exceeds the model output budget".into(),
            ));
        }
        preview_budget = next_budget;
    }
}

/// `marker_bytes` bounds the marker for any omitted range of `value`.
fn preview(
    value: &str,
    marker: impl Fn(usize, usize) -> String,
    marker_bytes: usize,
    budget: usize,
) -> String {
    let remaining = budget.saturating_sub(marker_bytes);
    let head_budget = remaining / 2;
    let tail_budget = remaining - head_budget;
    let head = prefix(value, head_budget);
    let tail = suffix(value, tail_budget);
    format!(
        "{head}{}{tail}",
        marker(head.len(), value.len() - tail.len())
    )
}

fn prefix(value: &str, budget: usize) -> &str {
    let mut end = value.len().min(budget);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn suffix(value: &str, budget: usize) -> &str {
    if value.len() <= budget {
        return value;
    }
    let mut start = value.len() - budget;
    while !value.is_char_boundary(start) {
        start += 1;
    }
    &value[start..]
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
    use agentkit_core::ToolOutput;
    use serde_json::json;

    use super::{MAX_MODEL_OUTPUT_BYTES, guard};

    #[tokio::test]
    async fn inline_structured_output_preserves_numeric_values() {
        let directory = tempfile::tempdir().unwrap();
        let value = json!({
            "unsigned": u64::MAX,
            "signed": i64::MIN,
            "fraction": -1.25,
        });
        let output = guard(directory.path(), ToolOutput::structured(value.clone()))
            .await
            .unwrap();
        let ToolOutput::Structured(output) = output else {
            panic!("guard returned non-structured output");
        };
        assert_eq!(output, value);
        assert_eq!(output["unsigned"].as_u64(), Some(u64::MAX));
        assert_eq!(output["signed"].as_i64(), Some(i64::MIN));
        assert_eq!(output["fraction"].as_f64(), Some(-1.25));
    }

    #[tokio::test]
    async fn failed_artifact_storage_keeps_output_and_reports_error() {
        let directory = tempfile::tempdir().unwrap();
        let blocked = directory.path().join("not-a-directory");
        std::fs::write(&blocked, "occupied").unwrap();
        let body = "é".repeat(MAX_MODEL_OUTPUT_BYTES);
        let output = guard(&blocked, ToolOutput::Text(body.clone()))
            .await
            .unwrap();
        let ToolOutput::Structured(output) = output else {
            panic!("guard returned non-structured output");
        };
        assert!(output["artifact"].is_null());
        assert!(!output["artifact_error"].as_str().unwrap().is_empty());
        assert_eq!(output["original_bytes"], body.len());
        assert!(
            output["preview"]
                .as_str()
                .unwrap()
                .contains("artifact storage failed")
        );
        assert!(serde_json::to_vec(&output).unwrap().len() <= MAX_MODEL_OUTPUT_BYTES);
        assert_eq!(std::fs::read_to_string(blocked).unwrap(), "occupied");
    }

    #[tokio::test]
    async fn oversized_compose_output_spills_at_the_boundary() {
        let directory = tempfile::tempdir().unwrap();
        let value = json!({
            "document": "\\".repeat(MAX_MODEL_OUTPUT_BYTES * 2),
            "unsigned": u64::MAX,
            "signed": i64::MIN,
            "fraction": 1.25,
        });
        let expected = serde_json::to_string(&value).unwrap();

        let output = guard(directory.path(), ToolOutput::structured(value))
            .await
            .unwrap();
        let ToolOutput::Structured(output) = output else {
            panic!("guard returned non-structured output");
        };
        let artifact = output["artifact"].as_str().unwrap();

        assert_eq!(output["original_bytes"], expected.len());
        assert!(output["original_bytes"].is_u64());
        assert!(output["artifact_error"].is_null());
        assert!(
            output["preview"]
                .as_str()
                .unwrap()
                .contains("compose output spilled")
        );
        assert!(serde_json::to_vec(&output).unwrap().len() <= MAX_MODEL_OUTPUT_BYTES);
        assert_eq!(std::fs::read_to_string(artifact).unwrap(), expected);
    }

    #[tokio::test]
    async fn spill_marker_names_the_omitted_artifact_range() {
        let directory = tempfile::tempdir().unwrap();
        let text = (0..4000)
            .map(|line| format!("line {line}\n"))
            .collect::<String>();
        let expected = serde_json::to_string(&json!({ "stdout": text })).unwrap();

        let output = guard(
            directory.path(),
            ToolOutput::structured(json!({ "stdout": text })),
        )
        .await
        .unwrap();
        let ToolOutput::Structured(output) = output else {
            panic!("guard returned non-structured output");
        };
        let preview = output["preview"].as_str().unwrap();
        let (head, rest) = preview
            .split_once("\n...[compose output spilled: bytes ")
            .unwrap();
        let (range, rest) = rest.split_once(" of ").unwrap();
        let (start, end) = range.split_once("..").unwrap();
        let (start, end) = (
            start.parse::<usize>().unwrap(),
            end.parse::<usize>().unwrap(),
        );
        let tail = rest.split_once("]...\n").unwrap().1;
        assert!(rest.contains(&format!("offset: {start}")));
        assert_eq!(format!("{head}{}{tail}", &expected[start..end]), expected);
    }

    #[test]
    fn value_json_byte_counters_match_serde_json_across_all_types_and_escapes() {
        let all_ascii: String = (0u8..=0x7F).map(char::from).collect();
        let samples = vec![
            json!(null),
            json!(true),
            json!(false),
            json!(0),
            json!(1),
            json!(9),
            json!(10),
            json!(99),
            json!(100),
            json!(-1),
            json!(-9),
            json!(-10),
            json!(u64::MAX),
            json!(i64::MAX),
            json!(i64::MIN),
            json!(0.0),
            json!(-0.0),
            json!(1.25),
            json!(-1.25),
            json!(1e30),
            json!(1e-10),
            json!(""),
            json!(all_ascii),
            json!("café 日本語 🚀 \u{2028}\u{2029} \"\\/\x08\x0c\n\r\t\x00\x1f"),
            json!([]),
            json!({}),
            json!({
                "ascii": all_ascii,
                "nested": [null, true, false, 0, -1, i64::MIN, u64::MAX, 1.25, {"k\"\\\n\x01": "v\"\\\t\x00"}],
            }),
        ];
        for sample in samples {
            let serialized = sample.to_string();
            let double_serialized = serde_json::Value::String(serialized.clone()).to_string();
            assert_eq!(
                super::value_json_bytes_inner(&sample, false, usize::MAX),
                Some(serialized.len()),
                "single-escaped byte count mismatch for {serialized}"
            );
            assert_eq!(
                super::value_json_bytes_inner(&sample, false, serialized.len()),
                Some(serialized.len()),
            );
            if !serialized.is_empty() {
                assert_eq!(
                    super::value_json_bytes_inner(&sample, false, serialized.len() - 1),
                    None,
                );
            }
            assert_eq!(
                super::model_json_string_bytes(&sample),
                double_serialized.len(),
                "double-escaped byte count mismatch for {serialized}"
            );
        }
    }

    #[tokio::test]
    async fn guard_structured_honors_exact_inline_budget_boundary() {
        let directory = tempfile::tempdir().unwrap();
        let overhead = json!({"s": ""}).to_string().len();
        let exact = json!({"s": "a".repeat(MAX_MODEL_OUTPUT_BYTES - overhead)});
        assert_eq!(exact.to_string().len(), MAX_MODEL_OUTPUT_BYTES);
        let kept = guard(directory.path(), ToolOutput::structured(exact.clone()))
            .await
            .unwrap();
        assert_eq!(kept, ToolOutput::Structured(exact));

        let over = json!({"s": "a".repeat(MAX_MODEL_OUTPUT_BYTES - overhead + 1)});
        assert_eq!(over.to_string().len(), MAX_MODEL_OUTPUT_BYTES + 1);
        let spilled = guard(directory.path(), ToolOutput::structured(over))
            .await
            .unwrap();
        let ToolOutput::Structured(spilled) = spilled else {
            panic!("expected spilled structured output");
        };
        assert_eq!(spilled["original_bytes"], MAX_MODEL_OUTPUT_BYTES + 1);
        assert!(spilled["artifact"].is_string());
    }

    #[test]
    fn value_json_bytes_within_stops_on_escaped_budget_overflow() {
        // 1365 NUL bytes encode to 2 + 1365 * 6 = 8192 bytes (exact budget).
        let exact = json!("\u{0000}".repeat(1365));
        assert_eq!(exact.to_string().len(), MAX_MODEL_OUTPUT_BYTES);
        assert_eq!(
            super::value_json_bytes_within(&exact, MAX_MODEL_OUTPUT_BYTES),
            Some(MAX_MODEL_OUTPUT_BYTES)
        );
        // One more NUL byte crosses the budget via escaping even though raw len << 8192.
        let over = json!("\u{0000}".repeat(1366));
        assert_eq!(
            super::value_json_bytes_within(&over, MAX_MODEL_OUTPUT_BYTES),
            None
        );
        // Oversized raw string exceeds budget immediately.
        let huge = json!({ "stdout": "a".repeat(MAX_MODEL_OUTPUT_BYTES * 4) });
        assert_eq!(
            super::value_json_bytes_within(&huge, MAX_MODEL_OUTPUT_BYTES),
            None
        );
    }
}
