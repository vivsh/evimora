use evimora::*;

pub(super) struct SentenceExtractor;

#[async_trait::async_trait]
impl MemoryExtractor for SentenceExtractor {
    fn revision(&self) -> &str {
        "sentence-fixture-v1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        Ok(evimora::Extraction {
            memories: request
                .extract_indices
                .iter()
                .flat_map(|&index| {
                    request.evidences[index]
                        .content
                        .split('.')
                        .map(str::trim)
                        .filter(|text| !text.is_empty())
                        .map(move |text| ExtractedMemory {
                            evidence_index: index,
                            content: text.to_owned(),
                            entities: Some(Vec::new()),
                            kind: MemoryKind::Fact,
                            temporal: TemporalMetadata::default(),
                            metadata: serde_json::json!({}),
                        })
                })
                .collect(),
            summary: None,
        })
    }
}

pub(super) struct FixtureEmbedder;

#[async_trait::async_trait]
impl EmbeddingProvider for FixtureEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "fixture".into(),
            revision: "1".into(),
            dimensions: 1,
            document_format_revision: "1".into(),
        }
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts
            .iter()
            .map(|_| {
                Embedding::new(vec![1.0])
                    .map_err(|error| ProviderError::new("fixture", error.to_string(), false))
            })
            .collect()
    }
}
