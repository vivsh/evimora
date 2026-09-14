//! Deterministic chat fixture: demonstrates the wire contract, not LLM extraction quality.
use evimora::*;

pub(super) const QUESTION: &str = "Assistant: Where does your sister live?";
pub(super) const ANSWER: &str = "User: Pune.";

pub(super) struct ConversationExtractor;

#[async_trait::async_trait]
impl MemoryExtractor for ConversationExtractor {
    fn revision(&self) -> &str {
        "conversation-fixture-v1"
    }

    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        let schema = request.schema();
        if schema["properties"]["memories"].is_null()
            || request.evidences.len() != 2
            || request.evidences[0].content != QUESTION
            || request.evidences[1].content != ANSWER
        {
            return Err(ProviderError::new(
                "fixture_input",
                "expected the documented two-message conversation",
                false,
            ));
        }
        let memories = if request.extract_indices.contains(&1) {
            vec![serde_json::json!({"evidence_index":1,
                "content":"The user's sister lives in Pune.", "kind":"fact", "entities":[]})]
        } else {
            vec![]
        };
        // A hosted provider would receive schema, ordered evidence, and eligible indices here.
        let output = serde_json::json!({"memories":memories,
            "summary":request.summary_max_bytes.map(|_| "The user said their sister lives in Pune.")});
        request
            .decode(&output.to_string())
            .map_err(|e| ProviderError::new("fixture_output", e.to_string(), false))
    }
}
