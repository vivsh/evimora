use crate::ContentError;
use serde_json::{Value, json};

/// Enforces request-specific semantics after base schema validation, before deserialization.
pub(super) fn validate(
    output: &Value,
    indices: &[usize],
    summary_max_bytes: Option<usize>,
) -> Result<(), ContentError> {
    if let Some(memories) = output["memories"].as_array() {
        for memory in memories {
            let index = memory["evidence_index"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(ContentError::EvidenceReference)?;
            if !indices.contains(&index) {
                return Err(ContentError::EvidenceReference);
            }
        }
    }
    match (
        summary_max_bytes,
        output.get("summary").and_then(Value::as_str),
    ) {
        (Some(0), _) => Err(ContentError::SummarySize),
        (Some(_), None) => Err(ContentError::SummaryRequired),
        (Some(_), Some(text)) if text.trim().is_empty() => Err(ContentError::SummaryRequired),
        (Some(max), Some(text)) if text.len() > max => Err(ContentError::SummarySize),
        (None, Some(_)) => Err(ContentError::SummaryUnexpected),
        _ => Ok(()),
    }
}

/// Derives a wire schema without rebuilding the immutable base validator.
pub(super) fn schema(base: &Value, indices: &[usize], summary: Option<usize>) -> Value {
    let mut schema = base.clone();
    if indices.is_empty() {
        schema["properties"]["memories"]["maxItems"] = json!(0);
    } else {
        // The sibling restriction avoids mutating the shared claim definition.
        let item = schema["properties"]["memories"]["items"].take();
        schema["properties"]["memories"]["items"] = json!({
            "allOf": [item, {"properties": {"evidence_index": {"enum": indices}}}]
        });
    }
    schema["properties"]["summary"] = match summary {
        Some(max) => json!({"type":"string", "minLength":1, "maxLength":max,
            "x-evimora-max-summary-bytes":max}),
        None => json!({"type":"null"}),
    };
    if summary.is_some()
        && let Some(required) = schema["required"].as_array_mut()
    {
        required.push(json!("summary"));
    }
    schema
}
