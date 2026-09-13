//! Deliberately small in-memory application store: lexical search only, no reconciliation.
//! Unsupported query semantics fail explicitly. Not a production vector database implementation.

use chrono::{DateTime, Utc};
use evimora::*;
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Clone)]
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

pub(super) struct ChatStore {
    message: Mutex<Message>,
}

impl ChatStore {
    pub fn new(message: Message) -> Self {
        Self {
            message: Mutex::new(message),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum StoreError {
    #[error("source no longer matches the application record")]
    ObsoleteSource,
    #[error("this fixture supports only unversioned lexical search and plain claims")]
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
    type Error = StoreError;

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

    async fn publish(
        &self,
        evidence: &Message,
        memories: &[PreparedMemory],
    ) -> Result<Vec<String>, StoreError> {
        let mut stored = self.message.lock().await;
        if stored.id != evidence.id
            || stored.conversation_id != evidence.conversation_id
            || stored.revision != evidence.revision
            || stored.content != evidence.content
            || stored.posted_at != evidence.posted_at
        {
            return Err(StoreError::ObsoleteSource);
        }
        if let Some(committed) = &stored.memories {
            return Ok(ids(stored.id, committed.len()));
        }
        if memories.iter().any(|m| {
            m.claim.temporal != TemporalMetadata::default()
                || m.claim
                    .entities
                    .as_ref()
                    .is_some_and(|entities| !entities.is_empty())
        }) {
            return Err(StoreError::Unsupported);
        }
        let result = ids(stored.id, memories.len());
        // No await between mutation and completion: publication includes the empty-batch marker.
        stored.memories = Some(memories.to_vec());
        Ok(result)
    }

    async fn search(
        &self,
        scope: &Uuid,
        query: &PreparedSearch,
    ) -> Result<Vec<SearchResult<String, i64>>, StoreError> {
        validate_query(&query.request)?;
        let source = self.message.lock().await;
        if source.conversation_id != *scope {
            return Ok(Vec::new());
        }
        let terms = query.request.text.to_lowercase();
        let mut found = source
            .memories
            .iter()
            .flatten()
            .enumerate()
            .filter(|(_, m)| {
                terms
                    .split_whitespace()
                    .any(|term| m.claim.content.to_lowercase().contains(term))
            })
            .take(query.request.candidate_limit as usize)
            .enumerate()
            .map(|(rank, (position, m))| {
                result(
                    &source,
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
