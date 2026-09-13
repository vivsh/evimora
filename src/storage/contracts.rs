use std::{error::Error, fmt::Debug, future::Future};

use chrono::{DateTime, Utc};

use super::{PreparedMemory, PreparedSearch, ReconciliationSnapshot};
use crate::{EmbeddingProfile, MemoryLimits, ReconciliationDecision, SearchResult};

/// A normalized source supplied by its authoritative application owner.
/// Identity, scope, revision, and lifecycle stay in the application's original type.
pub trait Evidence: Sync {
    /// Borrows the text to extract; normalization and chunking belong to the caller.
    fn content(&self) -> &str;
    /// Supplies the anchor for relative temporal language.
    fn observed_at(&self) -> DateTime<Utc>;
}

/// Native-key, application-owned memory persistence, with statically dispatched futures.
/// Stores own authorization scope enforcement, source validity, atomic publication,
/// idempotency, successful empty-extraction markers, and embedding-space consistency.
pub trait MemoryStore: Send + Sync {
    /// Authoritative application-defined claim content.
    type Content: crate::MemoryContent;
    /// Original application evidence record.
    type Evidence: Evidence;
    /// Application-defined authorization/search partition.
    type Scope: Sync;
    /// Native provenance identifier, including source version when required.
    type EvidenceId: Clone + Debug + Send + Sync;
    /// Native durable claim identifier. Ordering is for deterministic sets, not chronology.
    type MemoryId: Clone + Debug + Ord + Send + Sync;
    /// Structured storage failure, including unsupported requests and revision conflicts.
    type Error: Error + Send + Sync + 'static;

    /// Checks content and embedding compatibility; must not run migrations or rewrite profiles.
    fn validate(
        &self,
        profile: &EmbeddingProfile,
        content: &crate::ContentProfile,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Atomically publishes all claims, vectors, entities, and completion for this source.
    /// First publication returns one unique native ID per claim in input order. A retry
    /// returns the previously committed IDs even when repeated model output differs.
    /// Must reject deleted/obsolete sources and preserve provenance for the actual revision.
    /// An empty slice is successful completed processing, not an unprocessed source.
    fn publish(
        &self,
        evidence: &Self::Evidence,
        memories: &[PreparedMemory<Self::Content>],
    ) -> impl Future<Output = Result<Vec<Self::MemoryId>, Self::Error>> + Send;

    /// Searches one scope with complete requested temporal, stale, fusion and relation semantics.
    /// Conflict counterparts must be complete even when they extend the ordinary result limit.
    /// Unsupported semantics must fail explicitly; implementations may use native indexes.
    #[allow(clippy::type_complexity)]
    fn search(
        &self,
        scope: &Self::Scope,
        search: &PreparedSearch,
    ) -> impl Future<
        Output = Result<
            Vec<SearchResult<Self::MemoryId, Self::EvidenceId, Self::Content>>,
            Self::Error,
        >,
    > + Send;
}

/// Optional atomic relation classification over a store-owned consistent snapshot.
pub trait ReconciliationStore: MemoryStore {
    /// Version covering every change that can invalidate classification in the supplied scope.
    type Revision: Send + Sync;

    /// Loads exactly the requested unique new claims and bounded same-scope candidates.
    /// Data and revision must form a consistent snapshot; missing/stale/foreign claims fail.
    #[allow(clippy::type_complexity)]
    fn load_reconciliation(
        &self,
        scope: &Self::Scope,
        memory_ids: &[Self::MemoryId],
        limits: &MemoryLimits,
    ) -> impl Future<
        Output = Result<
            ReconciliationSnapshot<Self::MemoryId, Self::Revision, Self::Content>,
            Self::Error,
        >,
    > + Send;

    /// Conditionally replaces the classification owned by the supplied new claims atomically.
    /// Empty decisions clear their previous classifications. Check snapshot validity, source
    /// validity, all endpoints, and update derived retrieval visibility in the same commit.
    /// Revision conflicts are errors; the core never retries implicitly or acquires leases.
    fn publish_reconciliation(
        &self,
        scope: &Self::Scope,
        snapshot: &ReconciliationSnapshot<Self::MemoryId, Self::Revision, Self::Content>,
        decisions: &[ReconciliationDecision<Self::MemoryId>],
        reconciler_revision: &str,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
