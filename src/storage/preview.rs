use crate::{ContentProfile, ExtractionEvidence, MemoryStore};
use std::future::Future;

/// Optional read-only resolution of application submissions without accepting evidence.
/// Existing MemoryStore implementations need not implement this capability.
pub trait PreviewStore: MemoryStore {
    /// Original application submission, before any store-assigned identity is required.
    type Submission: Sync;

    /// Checks configured schema/content compatibility without an embedding runtime or writes.
    /// This does not certify a future embedding provider; normal build must still validate it.
    fn validate_preview(
        &self,
        content: &ContentProfile,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Resolves one consistent read snapshot in original input order, without writes.
    /// Enforce scope, duplicate-key rejection, immutable content and source validity using
    /// normal acceptance/ingestion rules. Missing sources are unprocessed; successful empty
    /// extraction is completed. Canonical timestamps must match accepted evidence. Finish
    /// reads/transactions before returning; never retain locks across provider calls.
    fn resolve_preview<'a>(
        &self,
        scope: &Self::Scope,
        sources: &'a [Self::Submission],
    ) -> impl Future<Output = Result<Vec<ResolvedEvidence<'a>>, Self::Error>> + Send;
}

/// One operation-local source view paired with its authoritative completion snapshot.
#[derive(Debug, Clone)]
pub struct ResolvedEvidence<'a> {
    /// Borrows submitted content after identity validation; uses the canonical observation time.
    pub evidence: ExtractionEvidence<'a>,
    /// True even when a successful extraction published zero claims.
    pub completed: bool,
}
