//! Deliberately small in-memory application store: lexical search only, no reconciliation.
//! Unsupported query semantics fail explicitly. Not a production vector database implementation.

use chrono::{DateTime, Utc};
use evimora::*;
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Clone)]
/// Original application record; completion remains beside its immutable source revision.
pub(super) struct Message {
    pub id: i64,
    pub conversation_id: Uuid,
    revision: i64,
    content: String,
    posted_at: DateTime<Utc>,
    // The existing application record owns both source validity and processing completion.
    memories: Option<Vec<PreparedMemory>>,
}

impl Message {
    /// Creates an unprocessed application source for this fixture.
    pub fn new(id: i64, conversation_id: Uuid, content: &str) -> Self {
        Self {
            id,
            conversation_id,
            revision: 1,
            content: content.into(),
            posted_at: Utc::now(),
            memories: None,
        }
    }
}

impl Evidence for Message {
    fn content(&self) -> &str {
        &self.content
    }
    fn observed_at(&self) -> DateTime<Utc> {
        self.posted_at
    }
}

/// Owns application messages and their claims; the mutex models an atomic store transaction.
pub(super) struct ChatStore {
    messages: Mutex<BTreeMap<i64, Message>>,
}

impl ChatStore {
    /// Loads an application's native message collection into this in-memory example.
    pub fn new(messages: Vec<Message>) -> Self {
        Self {
            messages: Mutex::new(messages.into_iter().map(|m| (m.id, m)).collect()),
        }
    }
}

#[derive(Debug, thiserror::Error)]
/// Explicit failures for this deliberately limited example backend.
pub(super) enum StoreError {
    #[error("source no longer matches the application record")]
    ObsoleteSource,
    #[error("unsupported search, inventory or claim options for this fixture")]
    Unsupported,
    #[error("fixture embedding profile mismatch")]
    Profile,
}

impl MemoryStore for ChatStore {
    type Content = String;
    type Evidence = Message;
    type Scope = Uuid;
    type EvidenceId = i64;
    type MemoryId = String;
    type Cursor = (i64, usize);
    type Error = StoreError;

    /// Lists by native composite identity (message ID, position), not the rendered string key.
    /// Creation-time sorts are unsupported because this example retains no claim creation time.
    async fn list(
        &self,
        scope: &Uuid,
        request: &ListRequest<Self::Cursor>,
    ) -> Result<MemoryPage<Memory<String, i64>, Self::Cursor>, StoreError> {
        request.validate().map_err(|_| StoreError::Unsupported)?;
        if matches!(
            request.sort,
            MemorySort::CreatedAtAsc | MemorySort::CreatedAtDesc
        ) {
            return Err(StoreError::Unsupported);
        }
        let sources = self.messages.lock().await;
        let mut matches = inventory_matches(&sources, *scope, request).into_iter();
        let items = matches
            .by_ref()
            .take(request.limit)
            .map(|(source, position, m)| result(source, m, position, 0.0).memory)
            .collect::<Vec<_>>();
        let next_cursor = matches
            .next()
            .and_then(|_| items.last().map(|m| (m.evidence_id, m.position as usize)));
        Ok(MemoryPage { items, next_cursor })
    }

    async fn validate(
        &self,
        profile: &EmbeddingProfile,
        content: &ContentProfile,
    ) -> Result<(), StoreError> {
        if content != &ContentProfile::of::<String>().map_err(|_| StoreError::Profile)? {
            return Err(StoreError::Profile);
        }
        if profile.model != "fixture"
            || profile.revision != "1"
            || profile.dimensions != 1
            || profile.document_format_revision != "1"
        {
            return Err(StoreError::Profile);
        }
        Ok(())
    }

    async fn load_ingestions(
        &self,
        sources: &[Message],
    ) -> Result<Vec<Option<Vec<String>>>, StoreError> {
        let stored = self.messages.lock().await;
        validate_sources(&stored, sources)?;
        Ok(sources
            .iter()
            .map(|source| {
                stored[&source.id]
                    .memories
                    .as_ref()
                    .map(|claims| ids(source.id, claims.len()))
            })
            .collect())
    }
    async fn publish(
        &self,
        sources: &[Message],
        memories: &[PreparedMemory],
    ) -> Result<Vec<Vec<String>>, StoreError> {
        let mut stored = self.messages.lock().await;
        validate_sources(&stored, sources)?;
        if memories.iter().any(|m| {
            m.claim.evidence_index >= sources.len()
                || m.claim.temporal != TemporalMetadata::default()
                || m.claim
                    .entities
                    .as_ref()
                    .is_some_and(|entities| !entities.is_empty())
        }) {
            return Err(StoreError::Unsupported);
        }
        let mut result = Vec::with_capacity(sources.len());
        for (index, source) in sources.iter().enumerate() {
            let row = stored
                .get_mut(&source.id)
                .ok_or(StoreError::ObsoleteSource)?;
            let claims = row.memories.get_or_insert_with(|| {
                memories
                    .iter()
                    .filter(|m| m.claim.evidence_index == index)
                    .cloned()
                    .collect()
            });
            result.push(ids(source.id, claims.len()));
        }
        Ok(result)
    }

    async fn search(
        &self,
        scope: &Uuid,
        query: &PreparedSearch,
    ) -> Result<Vec<SearchResult<String, i64>>, StoreError> {
        validate_query(&query.request)?;
        let sources = self.messages.lock().await;
        let terms = query.request.text.to_lowercase();
        let mut found = sources
            .values()
            .filter(|source| source.conversation_id == *scope)
            .flat_map(|source| {
                source
                    .memories
                    .iter()
                    .flatten()
                    .enumerate()
                    .map(move |(position, m)| (source, position, m))
            })
            .filter(|(_, _, m)| {
                terms
                    .split_whitespace()
                    .any(|term| m.claim.content.to_lowercase().contains(term))
            })
            .take(query.request.candidate_limit as usize)
            .enumerate()
            .map(|(rank, (source, position, m))| {
                result(
                    source,
                    m,
                    position,
                    query.request.weights.lexical
                        / (f64::from(query.request.reciprocal_rank_k) + rank as f64 + 1.0),
                )
            })
            .filter(|r| r.score >= query.request.minimum_fused_score)
            .collect::<Vec<_>>();
        found.truncate(query.request.limit as usize);
        Ok(found)
    }
}

/// Selects and orders borrowed claims by the fixture's composite native identity.
fn inventory_matches<'a>(
    sources: &'a BTreeMap<i64, Message>,
    scope: Uuid,
    request: &ListRequest<(i64, usize)>,
) -> Vec<(&'a Message, usize, &'a PreparedMemory)> {
    let mut matches = sources
        .values()
        .filter(|source| source.conversation_id == scope)
        .flat_map(|source| {
            source
                .memories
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

/// Validates all source snapshots and the conversation partition before any batch mutation.
fn validate_sources(
    stored: &BTreeMap<i64, Message>,
    sources: &[Message],
) -> Result<(), StoreError> {
    let Some(first) = sources.first() else {
        return Err(StoreError::ObsoleteSource);
    };
    let mut seen = BTreeSet::new();
    for evidence in sources {
        let row = stored.get(&evidence.id).ok_or(StoreError::ObsoleteSource)?;
        if !seen.insert(evidence.id)
            || first.conversation_id != evidence.conversation_id
            || row.conversation_id != evidence.conversation_id
            || row.revision != evidence.revision
            || row.content != evidence.content
            || row.posted_at != evidence.posted_at
        {
            return Err(StoreError::ObsoleteSource);
        }
    }
    Ok(())
}

fn ids(source: i64, count: usize) -> Vec<String> {
    (0..count)
        .map(|position| format!("claim:{source}:{position}"))
        .collect()
}

/// Rejects vector, temporal, stale and entity requests rather than silently ignoring semantics.
fn validate_query(query: &SearchRequest) -> Result<(), StoreError> {
    if query.weights.vector != 0.0
        || query.weights.entity != 0.0
        || query.weights.temporal != 0.0
        || !query.entity_keys.is_empty()
        || query.timeline.known_at.is_some()
        || query.timeline.view != ClaimView::Current
        || query.timeline.valid_time != ValidTime::Current
        || query.stale != StalePolicy::Exclude
        || query.rerank_candidate_limit.is_some()
    {
        return Err(StoreError::Unsupported);
    }
    Ok(())
}

/// Maps native application identity and prepared claim fields into the shared retrieval value.
fn result(
    source: &Message,
    prepared: &PreparedMemory,
    position: usize,
    score: f64,
) -> SearchResult<String, i64> {
    SearchResult {
        memory: Memory {
            id: format!("claim:{}:{position}", source.id),
            evidence_id: source.id,
            position: position as u32,
            content: prepared.claim.content.clone(),
            kind: prepared.claim.kind,
            temporal: prepared.claim.temporal.clone(),
            metadata: prepared.claim.metadata.clone(),
            stale: false,
        },
        score,
        rerank_score: None,
        support_count: 1,
        conflicts: Vec::new(),
    }
}
