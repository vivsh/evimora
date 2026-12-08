//! Application-owned, single-page lexical fixture shared by the demo and local overhead benchmark.
//! It is not a production store or embedding model. Unsupported retrieval semantics fail explicitly.
use chrono::{DateTime, Utc};
use evimora::*;
use std::sync::Mutex;

/// Immutable application source, with native integer identity.
#[derive(Clone, PartialEq)]
pub struct Page {
    /// Book-local page identity.
    pub id: i64,
    /// Normalized page text.
    pub text: String,
    /// Caller-supplied observation anchor.
    pub observed_at: DateTime<Utc>,
}
impl Evidence for Page {
    fn content(&self) -> &str {
        &self.text
    }
    fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }
}

/// One authoritative immutable source and its atomic, including-empty publication marker.
pub struct FixtureStore<C> {
    page: Page,
    memories: Mutex<Option<Vec<PreparedMemory<C>>>>,
}
impl<C> FixtureStore<C> {
    /// Creates an empty store for exactly one immutable source.
    pub fn new(page: Page) -> Self {
        Self {
            page,
            memories: Mutex::new(None),
        }
    }
}

/// Explicit fixture failures, without panicking on poisoned publication state.
#[derive(Debug, thiserror::Error)]
pub enum FixtureError {
    /// Source identity or immutable content changed.
    #[error("source does not match the fixture page")]
    Source,
    /// Unsupported search or inventory options, including creation-time sorting.
    #[error("unsupported search or inventory options for this fixture")]
    Unsupported,
    /// An earlier panic poisoned this fixture's mutex.
    #[error("fixture publication lock is poisoned")]
    Lock,
    /// Backend content compatibility mismatch.
    #[error(transparent)]
    Content(#[from] ContentError),
}

impl<C: MemoryContent> MemoryStore for FixtureStore<C> {
    type Content = C;
    type Evidence = Page;
    type Scope = ();
    type EvidenceId = i64;
    type MemoryId = usize;
    type Cursor = usize;
    type Error = FixtureError;
    /// Lists by immutable source-local ID; claim creation-time sorts are unsupported.
    async fn list(
        &self,
        _: &(),
        request: &ListRequest<usize>,
    ) -> Result<MemoryPage<Memory<usize, i64, C>, usize>, FixtureError> {
        request.validate().map_err(|_| FixtureError::Unsupported)?;
        if matches!(
            request.sort,
            MemorySort::CreatedAtAsc | MemorySort::CreatedAtDesc
        ) {
            return Err(FixtureError::Unsupported);
        }
        let memories = self.memories.lock().map_err(|_| FixtureError::Lock)?;
        let mut matches = memories
            .iter()
            .flatten()
            .enumerate()
            .filter(|(id, _)| {
                request.after.is_none_or(|cursor| match request.sort {
                    MemorySort::IdDesc => *id < cursor,
                    _ => *id > cursor,
                })
            })
            .collect::<Vec<_>>();
        if request.sort == MemorySort::IdDesc {
            matches.reverse();
        }
        let mut matches = matches.into_iter();
        let items = matches
            .by_ref()
            .take(request.limit)
            .map(|(id, m)| inventory_memory(self.page.id, id, m))
            .collect::<Vec<_>>();
        let next_cursor = matches.next().and_then(|_| items.last().map(|m| m.id));
        Ok(MemoryPage { items, next_cursor })
    }
    async fn validate(
        &self,
        _: &EmbeddingProfile,
        content: &ContentProfile,
    ) -> Result<(), FixtureError> {
        if content != &ContentProfile::of::<C>()? {
            return Err(ContentError::ProfileMismatch.into());
        }
        Ok(())
    }
    async fn load_ingestions(
        &self,
        sources: &[Page],
    ) -> Result<Vec<Option<Vec<usize>>>, FixtureError> {
        if sources != std::slice::from_ref(&self.page) {
            return Err(FixtureError::Source);
        }
        let memories = self.memories.lock().map_err(|_| FixtureError::Lock)?;
        Ok(vec![
            memories.as_ref().map(|claims| (0..claims.len()).collect()),
        ])
    }
    async fn publish(
        &self,
        sources: &[Page],
        claims: &[PreparedMemory<C>],
    ) -> Result<Vec<Vec<usize>>, FixtureError> {
        if sources != std::slice::from_ref(&self.page)
            || claims.iter().any(|c| c.claim.evidence_index != 0)
        {
            return Err(FixtureError::Source);
        }
        let mut memories = self.memories.lock().map_err(|_| FixtureError::Lock)?;
        let committed = memories.get_or_insert_with(|| claims.to_vec());
        Ok(vec![(0..committed.len()).collect()])
    }
    async fn search(
        &self,
        _: &(),
        query: &PreparedSearch,
    ) -> Result<Vec<SearchResult<usize, i64, C>>, FixtureError> {
        validate_query(&query.request)?;
        let memories = self.memories.lock().map_err(|_| FixtureError::Lock)?;
        let terms = query.request.text.to_lowercase();
        Ok(memories
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, memory)| {
                terms
                    .split_whitespace()
                    .any(|term| memory.text.to_lowercase().contains(term))
            })
            .take(query.request.limit as usize)
            .map(|(id, prepared)| SearchResult {
                memory: Memory {
                    id,
                    evidence_id: self.page.id,
                    position: id as u32,
                    content: prepared.claim.content.clone(),
                    kind: prepared.claim.kind,
                    temporal: prepared.claim.temporal.clone(),
                    metadata: prepared.claim.metadata.clone(),
                    stale: false,
                },
                score: 1.0,
                rerank_score: None,
                support_count: 1,
                conflicts: vec![],
            })
            .collect())
    }
}

/// Converts a stored fixture claim into the same typed inventory value in either ordering.
fn inventory_memory<C: MemoryContent>(
    evidence_id: i64,
    id: usize,
    m: &PreparedMemory<C>,
) -> Memory<usize, i64, C> {
    Memory {
        id,
        evidence_id,
        position: id as u32,
        content: m.claim.content.clone(),
        kind: m.claim.kind,
        temporal: m.claim.temporal.clone(),
        metadata: m.claim.metadata.clone(),
        stale: false,
    }
}

/// Explicitly refuses channels and lifecycle semantics the single-page fixture cannot implement.
fn validate_query(query: &SearchRequest) -> Result<(), FixtureError> {
    if query.weights.vector != 0.0
        || query.weights.entity != 0.0
        || query.weights.temporal != 0.0
        || !query.entity_keys.is_empty()
        || query.timeline.known_at.is_some()
        || query.timeline.view != ClaimView::Current
        || query.timeline.valid_time != ValidTime::Current
        || query.stale != StalePolicy::Exclude
        || query.minimum_fused_score != 0.0
    {
        return Err(FixtureError::Unsupported);
    }
    Ok(())
}

/// Canned provider output still passes through the manager-supplied schema and decoder.
pub struct FixtureExtractor(pub &'static str);
#[async_trait::async_trait]
impl<C: MemoryContent> MemoryExtractor<C> for FixtureExtractor {
    fn revision(&self) -> &str {
        "deterministic-fixture.v1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction<C>, ProviderError> {
        request
            .decode(self.0)
            .map_err(|e| ProviderError::new("fixture_decode", e.to_string(), false))
    }
}

/// Constant one-dimensional vectors isolate orchestration cost; these are not semantic embeddings.
pub struct FixtureEmbedder;
#[async_trait::async_trait]
impl EmbeddingProvider for FixtureEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "constant-fixture".into(),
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
                    .map_err(|e| ProviderError::new("fixture_vector", e.to_string(), false))
            })
            .collect()
    }
}
