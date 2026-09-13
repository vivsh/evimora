use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use serde::Deserialize;
use serde_json::{Map, Value};

use super::BEAM_REVISION;
use crate::{
    DatasetKind, EvaluationDataset, EvaluationError, EvaluationEvidence, EvaluationGroup,
    EvaluationQuestion, EvidenceGranularity,
};

const MANIFEST: &str = "manifest.sha256";

#[derive(Deserialize)]
struct SourceBatch {
    batch_number: u32,
    turns: Vec<Vec<SourceTurn>>,
}

#[derive(Deserialize)]
struct SourceTurn {
    role: String,
    id: u64,
    content: String,
}

/// Loads a pinned BEAM tier fetched by Evimora's verified dataset script.
pub(super) async fn load(
    root: &Path,
    granularity: EvidenceGranularity,
) -> Result<EvaluationDataset, EvaluationError> {
    let manifest_path = root.join(MANIFEST);
    let manifest = tokio::fs::read(&manifest_path)
        .await
        .map_err(|error| EvaluationError::io(&manifest_path, error))?;
    let files = verify_manifest(root, &manifest).await?;
    let grouped = group_files(files)?;
    let mut groups = Vec::with_capacity(grouped.len());
    for (case_id, paths) in grouped {
        groups.push(load_case(root, &case_id, paths, granularity).await?);
    }
    Ok(EvaluationDataset {
        kind: DatasetKind::Beam,
        revision: BEAM_REVISION.to_owned(),
        variant: "beam-100k".to_owned(),
        source_sha256: super::sha256(&manifest),
        granularity,
        normalization_warnings: Vec::new(),
        groups,
    })
}

/// Verifies every pinned source blob before any benchmark parsing occurs.
async fn verify_manifest(root: &Path, manifest: &[u8]) -> Result<Vec<String>, EvaluationError> {
    let text = std::str::from_utf8(manifest)
        .map_err(|error| dataset_error(MANIFEST, error.to_string()))?;
    let mut files = Vec::new();
    let mut unique = BTreeSet::new();
    for (line_index, line) in text.lines().enumerate() {
        let (expected, relative) = line
            .split_once("  ")
            .ok_or_else(|| dataset_error(MANIFEST, format!("invalid line {}", line_index + 1)))?;
        validate_relative_path(relative)?;
        if !unique.insert(relative) {
            return Err(dataset_error(relative, "duplicate manifest path"));
        }
        let path = root.join(relative);
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|error| EvaluationError::io(&path, error))?;
        if super::sha256(&bytes) != expected {
            return Err(dataset_error(relative, "checksum mismatch"));
        }
        files.push(relative.to_owned());
    }
    if files.is_empty() {
        return Err(dataset_error(MANIFEST, "manifest must not be empty"));
    }
    Ok(files)
}

fn validate_relative_path(path: &str) -> Result<(), EvaluationError> {
    let path = Path::new(path);
    if path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(dataset_error(
            MANIFEST,
            "manifest path escapes dataset root",
        ));
    }
    Ok(())
}

#[derive(Default)]
struct CasePaths {
    chat: Option<String>,
    questions: Option<String>,
}

fn group_files(files: Vec<String>) -> Result<BTreeMap<String, CasePaths>, EvaluationError> {
    let mut grouped = BTreeMap::<String, CasePaths>::new();
    for path in files {
        let parts = path.split('/').collect::<Vec<_>>();
        if parts.len() < 2 {
            return Err(dataset_error(&path, "expected <case>/<file> path"));
        }
        let paths = grouped.entry(parts[0].to_owned()).or_default();
        if path.ends_with("/chat.json") {
            paths.chat = Some(path);
        } else if path.ends_with("/probing_questions.json") {
            paths.questions = Some(path);
        }
    }
    for (case_id, paths) in &grouped {
        if paths.chat.is_none() || paths.questions.is_none() {
            return Err(dataset_error(
                case_id,
                "chat and probing questions are required",
            ));
        }
    }
    Ok(grouped)
}

/// Normalizes one BEAM conversation and its complete probing-question family.
async fn load_case(
    root: &Path,
    case_id: &str,
    paths: CasePaths,
    granularity: EvidenceGranularity,
) -> Result<EvaluationGroup, EvaluationError> {
    let chat = paths
        .chat
        .ok_or_else(|| dataset_error(case_id, "chat path is required"))?;
    let questions = paths
        .questions
        .ok_or_else(|| dataset_error(case_id, "question path is required"))?;
    let chat_path = root.join(chat);
    let question_path = root.join(questions);
    let chat: Vec<SourceBatch> = serde_json::from_slice(
        &tokio::fs::read(&chat_path)
            .await
            .map_err(|error| EvaluationError::io(&chat_path, error))?,
    )?;
    let questions: Map<String, Value> = serde_json::from_slice(
        &tokio::fs::read(&question_path)
            .await
            .map_err(|error| EvaluationError::io(&question_path, error))?,
    )?;
    let (evidence, turn_keys) = normalize_evidence(&chat, granularity)?;
    Ok(EvaluationGroup {
        id: format!("beam-100k-{case_id}"),
        evidence,
        questions: normalize_questions(case_id, questions, &turn_keys)?,
    })
}

fn normalize_evidence(
    batches: &[SourceBatch],
    granularity: EvidenceGranularity,
) -> Result<(Vec<EvaluationEvidence>, BTreeMap<u64, String>), EvaluationError> {
    let mut evidence = Vec::new();
    let mut turn_keys = BTreeMap::new();
    for batch in batches {
        for (session_index, session) in batch.turns.iter().enumerate() {
            match granularity {
                EvidenceGranularity::Session => push_session(
                    &mut evidence,
                    &mut turn_keys,
                    batch.batch_number,
                    session_index,
                    session,
                )?,
                EvidenceGranularity::Turn => {
                    push_turns(&mut evidence, &mut turn_keys, batch.batch_number, session)?
                }
            }
        }
    }
    Ok((evidence, turn_keys))
}

fn push_session(
    evidence: &mut Vec<EvaluationEvidence>,
    turn_keys: &mut BTreeMap<u64, String>,
    batch: u32,
    session_index: usize,
    turns: &[SourceTurn],
) -> Result<(), EvaluationError> {
    let key = format!("batch:{batch}:session:{}", session_index + 1);
    for turn in turns {
        insert_turn_key(turn_keys, turn.id, &key)?;
    }
    evidence.push(EvaluationEvidence {
        evidence_key: key.clone(),
        content: render_turns(turns),
        observed_at: None,
        source_session_id: key,
        source_turn_id: None,
    });
    Ok(())
}

fn push_turns(
    evidence: &mut Vec<EvaluationEvidence>,
    turn_keys: &mut BTreeMap<u64, String>,
    batch: u32,
    turns: &[SourceTurn],
) -> Result<(), EvaluationError> {
    for turn in turns {
        let key = format!("turn:{}", turn.id);
        insert_turn_key(turn_keys, turn.id, &key)?;
        evidence.push(EvaluationEvidence {
            evidence_key: key.clone(),
            content: format!("{}: {}", turn.role.trim(), turn.content.trim()),
            observed_at: None,
            source_session_id: format!("batch:{batch}"),
            source_turn_id: Some(key),
        });
    }
    Ok(())
}

fn insert_turn_key(
    mapping: &mut BTreeMap<u64, String>,
    turn_id: u64,
    key: &str,
) -> Result<(), EvaluationError> {
    if mapping.insert(turn_id, key.to_owned()).is_some() {
        return Err(dataset_error(turn_id.to_string(), "duplicate chat turn ID"));
    }
    Ok(())
}

fn render_turns(turns: &[SourceTurn]) -> String {
    turns
        .iter()
        .map(|turn| format!("{}: {}", turn.role.trim(), turn.content.trim()))
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalize_questions(
    case_id: &str,
    categories: Map<String, Value>,
    turn_keys: &BTreeMap<u64, String>,
) -> Result<Vec<EvaluationQuestion>, EvaluationError> {
    let mut output = Vec::new();
    for (category, value) in categories {
        let items = value
            .as_array()
            .ok_or_else(|| dataset_error(&category, "question category must be an array"))?;
        for (index, item) in items.iter().enumerate() {
            output.push(normalize_question(
                case_id, &category, index, item, turn_keys,
            )?);
        }
    }
    Ok(output)
}

fn normalize_question(
    case_id: &str,
    category: &str,
    index: usize,
    value: &Value,
    turn_keys: &BTreeMap<u64, String>,
) -> Result<EvaluationQuestion, EvaluationError> {
    let question = required_string(value, "question")?;
    let answer = answer_value(value)
        .map(display_value)
        .ok_or_else(|| dataset_error(&question, "recognized reference answer is required"))?;
    let abstention = category == "abstention";
    let mut relevant = Vec::new();
    if !abstention {
        let mut source_ids = Vec::new();
        collect_u64(value.get("source_chat_ids"), &mut source_ids);
        for source_id in source_ids {
            let key = turn_keys.get(&source_id).ok_or_else(|| {
                dataset_error(&question, format!("unknown source chat ID {source_id}"))
            })?;
            if !relevant.contains(key) {
                relevant.push(key.clone());
            }
        }
    }
    Ok(EvaluationQuestion {
        id: format!("beam-100k-{case_id}:{category}:{:03}", index + 1),
        question,
        expected_answer: answer,
        category: category.to_owned(),
        asked_at: None,
        relevant_evidence_keys: relevant,
        abstention,
    })
}

fn answer_value(value: &Value) -> Option<&Value> {
    [
        "ideal_answer",
        "answer",
        "ideal_response",
        "expected_compliance",
        "ideal_summary",
    ]
    .into_iter()
    .find_map(|field| value.get(field))
}

fn required_string(value: &Value, field: &str) -> Result<String, EvaluationError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| dataset_error(field, "non-empty string is required"))
}

fn display_value(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn collect_u64(value: Option<&Value>, output: &mut Vec<u64>) {
    match value {
        Some(Value::Number(number)) => output.extend(number.as_u64()),
        Some(Value::Array(values)) => {
            for value in values {
                collect_u64(Some(value), output);
            }
        }
        Some(Value::Object(values)) => {
            for value in values.values() {
                collect_u64(Some(value), output);
            }
        }
        _ => {}
    }
}

fn dataset_error(location: impl Into<String>, message: impl Into<String>) -> EvaluationError {
    EvaluationError::dataset("BEAM", location, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies nested contradiction references resolve to both source turns.
    #[test]
    fn nested_source_ids_are_collected() {
        let value = serde_json::json!({"left": [58], "right": [24]});
        let mut ids = Vec::new();
        collect_u64(Some(&value), &mut ids);
        assert_eq!(ids, [58, 24]);
    }

    /// Verifies all official BEAM answer field variants remain accepted.
    #[test]
    fn answer_variants_are_recognized() {
        for value in [
            serde_json::json!({"ideal_answer": "reference"}),
            serde_json::json!({"answer": "reference"}),
            serde_json::json!({"ideal_response": "reference"}),
            serde_json::json!({"expected_compliance": "reference"}),
            serde_json::json!({"ideal_summary": "reference"}),
        ] {
            assert_eq!(
                answer_value(&value),
                Some(&Value::String("reference".to_owned()))
            );
        }
    }

    /// Verifies one session becomes an atomic evidence item with mapped turn IDs.
    #[test]
    fn session_granularity_maps_turns() {
        let batches = vec![SourceBatch {
            batch_number: 1,
            turns: vec![vec![SourceTurn {
                role: "user".to_owned(),
                id: 7,
                content: "Tea is preferred".to_owned(),
            }]],
        }];
        let (evidence, mapping) =
            normalize_evidence(&batches, EvidenceGranularity::Session).expect("valid fixture");
        assert_eq!(evidence[0].evidence_key, "batch:1:session:1");
        assert_eq!(mapping[&7], "batch:1:session:1");
    }
}
