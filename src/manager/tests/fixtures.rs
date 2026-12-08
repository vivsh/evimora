use crate::*;
use chrono::{DateTime, Utc};
use std::{
    collections::BTreeMap,
    fmt::Debug,
    sync::{Arc, Mutex},
};

#[derive(Debug, thiserror::Error)]
#[error("fixture storage error")]
pub(super) struct TestError;

pub(super) struct Message<Id> {
    pub id: Id,
    pub content: String,
}
impl<Id: Sync> Evidence for Message<Id> {
    fn content(&self) -> &str {
        &self.content
    }
    fn observed_at(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

pub(super) type Rows<Id, C = String> = Arc<Mutex<BTreeMap<Id, Vec<PreparedMemory<C>>>>>;
pub(super) struct ChatStore<Id, C = String> {
    pub rows: Rows<Id, C>,
}

impl<Id: Clone + Ord + Debug + Send + Sync, C: MemoryContent> MemoryStore for ChatStore<Id, C> {
    type Content = C;
    type Evidence = Message<Id>;
    type Scope = Id;
    type EvidenceId = Id;
    type MemoryId = Id;
    type Cursor = Id;
    type Error = TestError;
    async fn list(
        &self,
        scope: &Id,
        request: &ListRequest<Id>,
    ) -> Result<MemoryPage<Memory<Id, Id, C>, Id>, TestError> {
        request.validate().map_err(|_| TestError)?;
        if matches!(
            request.sort,
            MemorySort::CreatedAtAsc | MemorySort::CreatedAtDesc
        ) {
            return Err(TestError);
        }
        let rows = self.rows.lock().map_err(|_| TestError)?;
        let items = rows
            .get(scope)
            .into_iter()
            .flatten()
            .filter(|_| {
                request
                    .after
                    .as_ref()
                    .is_none_or(|cursor| match request.sort {
                        MemorySort::IdDesc => scope < cursor,
                        _ => scope > cursor,
                    })
            })
            .map(|m| Memory {
                id: scope.clone(),
                evidence_id: scope.clone(),
                position: 0,
                content: m.claim.content.clone(),
                kind: m.claim.kind,
                temporal: m.claim.temporal.clone(),
                metadata: m.claim.metadata.clone(),
                stale: false,
            })
            .collect();
        Ok(MemoryPage {
            items,
            next_cursor: None,
        })
    }
    async fn validate(
        &self,
        _: &EmbeddingProfile,
        _: &crate::ContentProfile,
    ) -> Result<(), TestError> {
        Ok(())
    }
    async fn load_ingestions(
        &self,
        evidences: &[Message<Id>],
    ) -> Result<Vec<Option<Vec<Id>>>, TestError> {
        if evidences
            .iter()
            .map(|e| &e.id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != evidences.len()
        {
            return Err(TestError);
        }
        let rows = self.rows.lock().map_err(|_| TestError)?;
        Ok(evidences
            .iter()
            .map(|e| {
                rows.get(&e.id)
                    .map(|claims| claims.iter().map(|_| e.id.clone()).collect())
            })
            .collect())
    }
    async fn publish(
        &self,
        evidences: &[Message<Id>],
        memories: &[PreparedMemory<C>],
    ) -> Result<Vec<Vec<Id>>, TestError> {
        let mut rows = self.rows.lock().map_err(|_| TestError)?;
        Ok(evidences
            .iter()
            .enumerate()
            .map(|(index, evidence)| {
                let committed = rows.entry(evidence.id.clone()).or_insert_with(|| {
                    memories
                        .iter()
                        .filter(|m| m.claim.evidence_index == index)
                        .cloned()
                        .collect()
                });
                committed.iter().map(|_| evidence.id.clone()).collect()
            })
            .collect())
    }
    async fn search(
        &self,
        scope: &Id,
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<Id, Id, C>>, TestError> {
        let rows = self.rows.lock().map_err(|_| TestError)?;
        Ok(rows
            .get(scope)
            .into_iter()
            .flatten()
            .map(|prepared| SearchResult {
                memory: Memory {
                    id: scope.clone(),
                    evidence_id: scope.clone(),
                    position: 0,
                    content: prepared.claim.content.clone(),
                    kind: prepared.claim.kind,
                    temporal: prepared.claim.temporal.clone(),
                    metadata: prepared.claim.metadata.clone(),
                    stale: false,
                },
                score: 1.0,
                rerank_score: None,
                support_count: 1,
                conflicts: Vec::new(),
            })
            .collect())
    }
}

pub(super) struct Extractor;
#[async_trait::async_trait]
impl MemoryExtractor for Extractor {
    fn revision(&self) -> &str {
        "fixture-v1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<crate::Extraction, ProviderError> {
        if request.evidences[0].content == "empty" {
            return Ok(crate::Extraction {
                memories: Vec::new(),
                summary: None,
            });
        }
        Ok(crate::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(Vec::new()),
                kind: MemoryKind::Fact,
                temporal: TemporalMetadata::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

pub(super) struct Embedder;
#[async_trait::async_trait]
impl EmbeddingProvider for Embedder {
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
                    .map_err(|error| ProviderError::new("embedding", error.to_string(), false))
            })
            .collect()
    }
}
