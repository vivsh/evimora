//! Example application vocabulary: these are claims about mention labels, not resolved entities.
use evimora::MemoryContent;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Application-owned claim vocabulary, including first-class plain text.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "value", deny_unknown_fields)]
pub enum BookMemory {
    /// Ordinary prose memory.
    Text(String),
    /// Evidence-supported classification of an unresolved mention label.
    IsA { subject: String, class: String },
    /// Evidence-supported part–whole assertion.
    PartOf { part: String, whole: String },
    /// Qualified causal assertion; tentative claims must retain their uncertainty.
    Causes {
        cause: String,
        effect: String,
        condition: Option<String>,
        tentative: bool,
    },
}

impl MemoryContent for BookMemory {
    const REVISION: &'static str = "book-memory.v1";
    fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Text(text) => Cow::Borrowed(text),
            Self::IsA { subject, class } => {
                Cow::Owned(format!("{subject} is classified as {class}."))
            }
            Self::PartOf { part, whole } => Cow::Owned(format!("{part} is part of {whole}.")),
            Self::Causes {
                cause,
                effect,
                condition,
                tentative,
            } => Cow::Owned(format!(
                "{cause} {} {effect}{}.",
                if *tentative { "may cause" } else { "causes" },
                condition
                    .as_ref()
                    .map(|condition| format!(" when {condition}"))
                    .unwrap_or_default()
            )),
        }
    }
}

/// Deterministic fixture passage; no model is invoked by the example.
pub const PASSAGE: &str = "A chloroplast is an organelle. A thylakoid is part of a chloroplast. The book suggests that prolonged drought may cause reduced photosynthesis when stomata remain closed. This chapter discusses plant cells.";

/// Fixed schema-valid provider response used to demonstrate plumbing, not extraction accuracy.
pub const OUTPUT: &str = r#"{"memories":[
  {"evidence_index":0,"content":{"type":"IsA","value":{"subject":"chloroplast","class":"organelle"}},"kind":"fact"},
  {"evidence_index":0,"content":{"type":"PartOf","value":{"part":"thylakoid","whole":"chloroplast"}},"kind":"fact"},
  {"evidence_index":0,"content":{"type":"Causes","value":{"cause":"prolonged drought","effect":"reduced photosynthesis","condition":"stomata remain closed","tentative":true}},"kind":"fact"},
  {"evidence_index":0,"content":{"type":"Text","value":"This chapter discusses plant cells."},"kind":"fact"}
]}"#;
