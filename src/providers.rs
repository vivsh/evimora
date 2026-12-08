use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use thiserror::Error;

use super::{Embedding, MemoryKind, TemporalMetadata};

/// Safe provider failure that excludes prompts, credentials, and raw responses.
#[derive(Debug, Error)]
#[error("provider operation failed ({code}): {message}")]
pub struct ProviderError {
    /// Stable machine-readable error category.
    pub code: String,
    /// Sanitized operator-facing description.
    pub message: String,
    /// Whether retrying may succeed without changing the request.
    pub retryable: bool,
}

impl ProviderError {
    /// Creates a sanitized provider failure.
    pub fn new(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable,
        }
    }
}

/// Immutable context supplied to the one-pass memory extractor.
#[derive(Debug, Clone)]
pub struct ExtractionRequest<'a> {
    /// Immutable schema and compatibility contract for this operation.
    pub(crate) contract: &'a crate::ExtractionContract,
    /// Ordered evidence context; source indices refer to this original slice.
    pub evidences: &'a [ExtractionEvidence<'a>],
    /// Indices eligible for new claims; other evidence is context only.
    pub extract_indices: &'a [usize],
    /// Optional hard UTF-8 byte limit for a required, caller-owned batch summary.
    pub summary_max_bytes: Option<usize>,
    /// Borrowed prior continuity for updating the summary, never evidence or support for new claims.
    /// Providers must keep this outside the indexed evidence array; Evimora never persists it.
    pub previous_summary: Option<&'a str>,
    /// Maximum claims accepted by Evimora.
    pub max_memories: usize,
    /// Target size of one concise claim.
    pub memory_token_target: u32,
}

/// Borrowed normalized source context; database identities remain in the store.
#[derive(Debug, Clone, Serialize)]
pub struct ExtractionEvidence<'a> {
    /// Source text, with caller-supplied speaker/context attribution when needed.
    pub content: &'a str,
    /// This source's observation anchor for relative temporal language.
    pub observed_at: DateTime<Utc>,
}

/// Complete provider output; the summary describes evidence, not persisted claims.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Extraction<Content = String> {
    /// Claims in extractor order, each attributed to one eligible source.
    pub memories: Vec<ExtractedMemory<Content>>,
    /// Transient plain text owned by the caller; never persisted or embedded by Evimora.
    #[serde(default)]
    pub summary: Option<String>,
}

/// One canonical entity emitted by extraction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtractedEntity {
    /// Stable canonical key used inside one user/agent scope.
    pub entity_key: String,
    /// Entity class such as person or organization.
    pub kind: String,
    /// Canonical display name.
    pub canonical_name: String,
    /// Optional alternate stable keys or names accepted during query matching.
    #[serde(default)]
    pub aliases: Vec<String>,
    /// Optional extractor metadata.
    #[serde(default = "super::model::empty_metadata")]
    pub metadata: JsonValue,
}

/// One evidence-supported memory claim emitted in the single extraction call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtractedMemory<Content = String> {
    /// Owning source's index in the request, not exhaustive supporting provenance.
    pub evidence_index: usize,
    /// Authoritative content; Rust derives its independently understandable text.
    pub content: Content,
    /// Authoritative entities, confirmed empty entities, or omitted analysis.
    pub entities: Option<Vec<ExtractedEntity>>,
    /// Semantic memory class.
    pub kind: MemoryKind,
    /// Evidence-supported temporal interpretation.
    #[serde(default)]
    pub temporal: TemporalMetadata,
    /// Optional extractor metadata.
    #[serde(default = "super::model::empty_metadata")]
    pub metadata: JsonValue,
}

/// One fallback or query entity-extraction input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityExtractionInput {
    /// Stable position used to correlate batched output.
    pub position: usize,
    /// Text to analyze.
    pub text: String,
}

/// Active embedding-space identity persisted in the singleton profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingProfile {
    /// Provider/model name.
    pub model: String,
    /// Provider revision or deployment identity.
    pub revision: String,
    /// Exact active vector dimension.
    pub dimensions: usize,
    /// Revision of the text formatting passed to the provider.
    pub document_format_revision: String,
}

/// Extracts a complete claim batch and optional evidence summary in one provider invocation.
#[async_trait]
pub trait MemoryExtractor<Content: crate::MemoryContent = String>: Send + Sync {
    /// Stable extractor revision recorded with accepted evidence.
    fn revision(&self) -> &str;

    /// Reads all evidence as context and emits claims only for `extract_indices`.
    /// Empty eligibility permits summary-only work but no claims. Use the request schema
    /// and decoder; invalid ownership, content or summary fails the entire ingestion.
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<Extraction<Content>, ProviderError>;
}

/// Generates embeddings for claim documents and retrieval queries.
///
/// Existing providers can implement only [`Self::embed`]. Providers whose
/// models distinguish document and query formats should override
/// [`Self::embed_documents`] and [`Self::embed_queries`].
#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    /// Returns the immutable active embedding profile.
    fn profile(&self) -> EmbeddingProfile;

    /// Returns exactly one vector per input in input order.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError>;

    /// Embeds durable claim documents in the persisted embedding format.
    async fn embed_documents(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.embed(texts).await
    }

    /// Embeds retrieval queries in the model-compatible query format.
    async fn embed_queries(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.embed(texts).await
    }
}

/// Optional low-latency fallback and query entity extractor.
#[async_trait]
pub trait EntityExtractor: Send + Sync {
    /// Returns exactly one entity vector per input in input order.
    async fn extract(
        &self,
        inputs: &[EntityExtractionInput],
    ) -> Result<Vec<Vec<ExtractedEntity>>, ProviderError>;
}

/// Minimal immutable claim projection supplied to the reconciler.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationClaim<Id, Content = String> {
    /// Durable claim identity.
    pub id: Id,
    /// Complete immutable claim content, not just a rendered summary.
    pub content: Content,
    /// Semantic memory class.
    pub kind: MemoryKind,
    /// Temporal interpretation.
    pub temporal: TemporalMetadata,
}

/// Bounded claim group requiring semantic relation classification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationGroup<Id, Content = String> {
    /// Newly inserted claims.
    pub new_claims: Vec<ReconciliationClaim<Id, Content>>,
    /// Existing same-scope candidates.
    pub candidates: Vec<ReconciliationClaim<Id, Content>>,
}

/// Structured relationship outcome returned by a reconciler.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ReconciliationOutcome {
    /// Claims are unrelated or insufficiently connected.
    Independent,
    /// Claims support the same knowledge.
    Corroborates,
    /// The first claim replaces the second at an optional effective time.
    Supersedes {
        /// Time after which the older claim is no longer current.
        effective_at: Option<DateTime<Utc>>,
    },
    /// Evidence-supported claims cannot be jointly resolved.
    Conflicts,
}

/// One validated classification between claim IDs in the supplied group.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationDecision<Id> {
    /// First supplied claim identity.
    pub from_memory_id: Id,
    /// Second supplied claim identity.
    pub to_memory_id: Id,
    /// Allowed relation classification.
    pub outcome: ReconciliationOutcome,
}

/// Classifies relations without rewriting or deleting immutable claims.
#[async_trait]
pub trait MemoryReconciler<Id: Send + Sync, Content: crate::MemoryContent = String>:
    Send + Sync
{
    /// Stable model or policy revision recorded on derived relations.
    fn revision(&self) -> &str;

    /// Classifies a bounded connected claim group.
    async fn reconcile(
        &self,
        group: &ReconciliationGroup<Id, Content>,
    ) -> Result<Vec<ReconciliationDecision<Id>>, ProviderError>;
}

/// Candidate supplied to an optional post-fusion relevance reranker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RerankCandidate<Id, Content = String> {
    /// Durable claim identity.
    pub id: Id,
    /// Complete immutable claim content available to the ranking provider.
    pub content: Content,
    /// Database hybrid-fusion score.
    pub fused_score: f64,
}

/// Bounded query and candidate set supplied outside the retrieval transaction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RerankRequest<Id, Content = String> {
    /// Original caller query.
    pub query: String,
    /// Candidates in database-fusion order.
    pub candidates: Vec<RerankCandidate<Id, Content>>,
    /// Maximum independently ranked results requested by the caller.
    pub limit: u32,
}

/// One provider-scored candidate in final descending relevance order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RerankResult<Id> {
    /// Identity from the supplied candidate set.
    pub memory_id: Id,
    /// Finite provider-specific relevance score.
    pub score: f64,
}

/// Optional post-fusion reranker invoked only by explicitly reranked searches.
#[async_trait]
pub trait MemoryReranker<Id: Send + Sync, Content: crate::MemoryContent = String>:
    Send + Sync
{
    /// Reranks a bounded candidate set without changing claim content.
    async fn rerank(
        &self,
        request: RerankRequest<Id, Content>,
    ) -> Result<Vec<RerankResult<Id>>, ProviderError>;
}
