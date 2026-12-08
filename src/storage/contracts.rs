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
    /// Native keyset continuation. It need not share the memory ID's type or ordering.
    type Cursor: Send + Sync;
    /// Structured storage failure, including unsupported requests and revision conflicts.
    type Error: Error + Send + Sync + 'static;

    /// Lists individual scoped claims, including corroborated/superseded claims, without
    /// providers, relevance filtering, relation expansion, telemetry, or mutations.
    /// Validate bounds, exclude stale sources/claims unless requested, and enforce scope
    /// on every page. Honor the requested sort with an immutable total order; creation time
    /// means claim creation, not source observation, and ties use native ID in the same direction.
    /// Stores without creation timestamps must reject time sorts. Document native ID ordering
    /// and require callers to keep scope, sort and stale policy unchanged across continuation.
    /// Return an exclusive cursor
    /// only when more matches exist; such pages must contain exactly the requested limit.
    /// A deleted cursor row must not invalidate continuation.
    /// No cross-page snapshot is promised. Unsupported requests must fail explicitly.
    #[allow(clippy::type_complexity)]
    fn list(
        &self,
        scope: &Self::Scope,
        request: &crate::ListRequest<Self::Cursor>,
    ) -> impl Future<
        Output = Result<
            crate::MemoryPage<
                crate::Memory<Self::MemoryId, Self::EvidenceId, Self::Content>,
                Self::Cursor,
            >,
            Self::Error,
        >,
    > + Send;

    /// Checks content and embedding compatibility; must not run migrations or rewrite profiles.
    fn validate(
        &self,
        profile: &EmbeddingProfile,
        content: &crate::ContentProfile,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Reads consistent completion/ID groups in input order, validating every source first.
    /// Reject duplicate identities, incompatible revisions, deleted/stale sources, and mixed
    /// authorization scopes before evidence can be sent to a provider. None means unprocessed;
    /// Some(empty) means successfully completed without claims. This operation is read-only.
    #[allow(clippy::type_complexity)]
    fn load_ingestions(
        &self,
        evidences: &[Self::Evidence],
    ) -> impl Future<Output = Result<Vec<Option<Vec<Self::MemoryId>>>, Self::Error>> + Send;

    /// Atomically publishes new claims and completion across the supplied source batch.
    /// Revalidate all sources, including context-only ones, before mutation. Claim indices
    /// select owners; each owner's positions follow filtered extractor order. Return one ID
    /// group per input source. Previously completed sources always retain their original IDs.
    /// Complete unprocessed sources with no claims too. Never hold locks across provider calls.
    fn publish(
        &self,
        evidences: &[Self::Evidence],
        memories: &[PreparedMemory<Self::Content>],
    ) -> impl Future<Output = Result<Vec<Vec<Self::MemoryId>>, Self::Error>> + Send;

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
