use crate::{Embedding, ExtractedMemory, ReconciliationGroup, SearchRequest};

/// One validated extraction result awaiting store-assigned identity and atomic publication.
/// Filter by `claim.evidence_index` before assigning source-local positions in slice order.
/// All entity analysis is complete before publication; request indices are not durable provenance.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedMemory<Content = String> {
    /// Exact rendered document supplied to the embedding provider.
    pub text: String,
    /// Extracted claim, including resolved entities and temporal interpretation.
    pub claim: ExtractedMemory<Content>,
    /// Document vector in the configured embedding space.
    pub embedding: Embedding,
}

/// Operation-local query with resolved temporal/entity controls and an optional vector.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedSearch {
    /// Complete requested semantics; unsupported options must be rejected by the store.
    pub request: SearchRequest,
    /// Query embedding, absent when the vector channel is disabled.
    pub embedding: Option<Embedding>,
}

/// Binds a bounded candidate group to the authoritative store version examined.
/// The revision must cover source invalidation, claims, and relation changes.
#[derive(Debug, Clone, PartialEq)]
pub struct ReconciliationSnapshot<Id, Revision, Content = String> {
    /// Newly published claims and same-scope candidate claims.
    pub group: ReconciliationGroup<Id, Content>,
    /// Opaque store-owned concurrency version, valid only for this snapshot.
    pub revision: Revision,
}
