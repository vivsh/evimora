use chrono::{DateTime, Utc};
use evimora::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Clone, PartialEq)]
/// Application source fixture with native identity, scope and immutable timestamp/content.
pub struct Message {
    pub id: i64,
    pub scope: u32,
    pub text: String,
    pub at: DateTime<Utc>,
}
impl Evidence for Message {
    fn content(&self) -> &str {
        &self.text
    }
    fn observed_at(&self) -> DateTime<Utc> {
        self.at
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid fixture source or publication")]
/// Invalid source snapshot or unsupported fixture operation.
pub struct StoreError;

/// Authoritative fixture sources and their optional completion payloads.
pub type Rows<C = String> = BTreeMap<i64, (Message, Option<Vec<PreparedMemory<C>>>)>;
#[derive(Clone)]
/// Application-owned fixture storage with one atomic mutation boundary.
pub struct Store<C = String> {
    pub rows: Arc<Mutex<Rows<C>>>,
    pub writes: Arc<AtomicUsize>,
    pub reads: Arc<AtomicUsize>,
}
impl<C> Store<C> {
    /// Seeds immutable source snapshots without creating completions.
    pub fn new(messages: &[Message]) -> Self {
        Self {
            rows: Arc::new(Mutex::new(
                messages.iter().map(|m| (m.id, (m.clone(), None))).collect(),
            )),
            writes: Arc::default(),
            reads: Arc::default(),
        }
    }
}

/// Checks native identities, scope, and immutable source snapshots before any fixture mutation.
fn validate<C>(rows: &Rows<C>, sources: &[Message]) -> Result<(), StoreError> {
    if sources.is_empty() {
        return Err(StoreError);
    }
    let mut ids = BTreeSet::new();
    for source in sources {
        if !ids.insert(source.id)
            || source.scope != sources[0].scope
            || rows
                .get(&source.id)
                .is_none_or(|(stored, _)| stored != source)
        {
            return Err(StoreError);
        }
    }
    Ok(())
}

fn ids<C>(id: i64, claims: &[PreparedMemory<C>]) -> Vec<String> {
    (0..claims.len())
        .map(|position| format!("{id}:{position}"))
        .collect()
}

impl<C: MemoryContent> MemoryStore for Store<C> {
    type Content = C;
    type Evidence = Message;
    type Scope = u32;
    type EvidenceId = i64;
    type MemoryId = String;
    type Cursor = (i64, usize);
    type Error = StoreError;
    async fn list(
        &self,
        scope: &u32,
        request: &ListRequest<Self::Cursor>,
    ) -> Result<MemoryPage<Memory<String, i64, C>, Self::Cursor>, StoreError> {
        request.validate().map_err(|_| StoreError)?;
        if matches!(
            request.sort,
            MemorySort::CreatedAtAsc | MemorySort::CreatedAtDesc
        ) {
            return Err(StoreError);
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        let mut matches = inventory_matches(&rows, *scope, request).into_iter();
        let items = matches
            .by_ref()
            .take(request.limit)
            .map(|(source, position, m)| Memory {
                id: format!("{}:{position}", source.id),
                evidence_id: source.id,
                position: position as u32,
                content: m.claim.content.clone(),
                kind: m.claim.kind,
                temporal: m.claim.temporal.clone(),
                metadata: m.claim.metadata.clone(),
                stale: false,
            })
            .collect::<Vec<_>>();
        let next_cursor = matches
            .next()
            .and_then(|_| items.last().map(|m| (m.evidence_id, m.position as usize)));
        Ok(MemoryPage { items, next_cursor })
    }
    async fn validate(&self, _: &EmbeddingProfile, _: &ContentProfile) -> Result<(), StoreError> {
        Ok(())
    }
    async fn load_ingestions(
        &self,
        sources: &[Message],
    ) -> Result<Vec<Option<Vec<String>>>, StoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        validate(&rows, sources)?;
        Ok(sources
            .iter()
            .map(|source| {
                rows[&source.id]
                    .1
                    .as_ref()
                    .map(|claims| ids(source.id, claims))
            })
            .collect())
    }
    async fn publish(
        &self,
        sources: &[Message],
        claims: &[PreparedMemory<C>],
    ) -> Result<Vec<Vec<String>>, StoreError> {
        let mut rows = self.rows.lock().map_err(|_| StoreError)?;
        validate(&rows, sources)?;
        if claims
            .iter()
            .any(|c| c.claim.evidence_index >= sources.len())
        {
            return Err(StoreError);
        }
        let mut result = Vec::new();
        for (index, source) in sources.iter().enumerate() {
            let (_, existing) = rows.get_mut(&source.id).ok_or(StoreError)?;
            let committed = existing.get_or_insert_with(|| {
                claims
                    .iter()
                    .filter(|c| c.claim.evidence_index == index)
                    .cloned()
                    .collect()
            });
            result.push(ids(source.id, committed));
        }
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(result)
    }
    async fn search(
        &self,
        scope: &u32,
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<String, i64, C>>, StoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        Ok(rows
            .values()
            .filter(|(source, _)| source.scope == *scope)
            .flat_map(|(source, claims)| {
                claims
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(move |(position, m)| SearchResult {
                        memory: Memory {
                            id: format!("{}:{position}", source.id),
                            evidence_id: source.id,
                            position: position as u32,
                            content: m.claim.content.clone(),
                            kind: m.claim.kind,
                            temporal: m.claim.temporal.clone(),
                            metadata: m.claim.metadata.clone(),
                            stale: false,
                        },
                        score: 1.0,
                        rerank_score: None,
                        support_count: 1,
                        conflicts: vec![],
                    })
            })
            .collect())
    }
}

/// Selects scoped borrowed claims in the requested native composite-ID order.
fn inventory_matches<'a, C>(
    rows: &'a Rows<C>,
    scope: u32,
    request: &ListRequest<(i64, usize)>,
) -> Vec<(&'a Message, usize, &'a PreparedMemory<C>)> {
    let mut matches = rows
        .values()
        .filter(|(source, _)| source.scope == scope)
        .flat_map(|(source, claims)| {
            claims
                .iter()
                .flatten()
                .enumerate()
                .map(move |(position, m)| (source, position, m))
        })
        .filter(|(source, position, _)| {
            request.after.is_none_or(|cursor| match request.sort {
                MemorySort::IdDesc => (source.id, *position) < cursor,
                _ => (source.id, *position) > cursor,
            })
        })
        .collect::<Vec<_>>();
    if request.sort == MemorySort::IdDesc {
        matches.reverse();
    }
    matches
}

impl<C: MemoryContent> PreviewStore for Store<C> {
    type Submission = Message;
    async fn validate_preview(&self, content: &ContentProfile) -> Result<(), StoreError> {
        if *content != ContentProfile::of::<C>().map_err(|_| StoreError)? {
            return Err(StoreError);
        }
        Ok(())
    }
    async fn resolve_preview<'a>(
        &self,
        scope: &u32,
        sources: &'a [Message],
    ) -> Result<Vec<ResolvedEvidence<'a>>, StoreError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        let mut seen = BTreeSet::new();
        sources
            .iter()
            .map(|source| {
                if source.scope != *scope || !seen.insert(source.id) {
                    return Err(StoreError);
                }
                let completed = if let Some((stored, claims)) = rows.get(&source.id) {
                    if stored != source {
                        return Err(StoreError);
                    }
                    claims.is_some()
                } else {
                    false
                };
                Ok(ResolvedEvidence {
                    evidence: ExtractionEvidence {
                        content: &source.text,
                        observed_at: source.at,
                    },
                    completed,
                })
            })
            .collect()
    }
}

#[derive(Clone)]
/// Scripted provider recording only operation-local contract observations for assertions.
pub struct Extractor {
    pub responses: Arc<Mutex<VecDeque<String>>>,
    pub calls: Arc<AtomicUsize>,
    #[allow(clippy::type_complexity)]
    // Operation observations only; no production state abstraction.
    pub requests: Arc<Mutex<Vec<(Vec<String>, Vec<usize>, serde_json::Value)>>>,
}
impl Extractor {
    /// Queues deterministic raw responses to exercise the real request decoder.
    pub fn new(responses: Vec<serde_json::Value>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(
                responses.into_iter().map(|v| v.to_string()).collect(),
            )),
            calls: Arc::default(),
            requests: Arc::default(),
        }
    }
}
#[async_trait::async_trait]
impl<C: MemoryContent> MemoryExtractor<C> for Extractor {
    fn revision(&self) -> &str {
        "batch-fixture.1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<Extraction<C>, ProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push((
            request
                .evidences
                .iter()
                .map(|e| e.content.to_owned())
                .collect(),
            request.extract_indices.to_vec(),
            request.schema(),
        ));
        let json = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("fixture response");
        request
            .decode(&json)
            .map_err(|e| ProviderError::new("output", e.to_string(), false))
    }
}

#[derive(Clone, Default)]
/// Counts embedding calls while returning constant non-semantic vectors.
pub struct Embedder(pub Arc<AtomicUsize>);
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
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(texts
            .iter()
            .map(|_| Embedding::new(vec![1.0]).unwrap())
            .collect())
    }
}

/// Creates one immutable source in the default test partition.
pub fn message(id: i64, text: &str) -> Message {
    Message {
        id,
        text: text.into(),
        scope: 1,
        at: Utc::now(),
    }
}
/// Encodes one text claim attributed to a request-local owner index.
pub fn claim(index: usize, text: &str) -> serde_json::Value {
    serde_json::json!({"evidence_index":index, "content":text, "kind":"fact", "entities":[]})
}
/// Builds the String-content manager with shared observable fixture components.
pub async fn manager(
    store: Store,
    extractor: Extractor,
    embedder: Embedder,
) -> MemoryManager<Store> {
    MemoryManager::builder(store)
        .memory_extractor(extractor)
        .embedding_provider(embedder)
        .build()
        .await
        .unwrap()
}
