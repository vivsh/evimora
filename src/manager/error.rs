use crate::{MemoryError, ProviderError};

/// Structured orchestration failure retaining the application's native storage error.
#[derive(Debug, thiserror::Error)]
pub enum MemoryManagerError<E: std::error::Error + 'static> {
    /// All invalid builder settings, checked before any storage or model work.
    #[error("invalid memory configuration: {0:?}")]
    InvalidConfiguration(Vec<String>),
    /// Invalid caller input or a violated provider/store result contract.
    #[error("invalid memory input or output: {0}")]
    InvalidInput(String),
    /// Invalid schema, payload, or content compatibility identity.
    #[error(transparent)]
    Content(#[from] crate::ContentError),
    /// Invalid temporal/vector value.
    #[error(transparent)]
    Memory(#[from] MemoryError),
    /// Sanitized model/provider failure.
    #[error(transparent)]
    Provider(#[from] ProviderError),
    /// Application storage failure; revision conflicts propagate without hidden retries.
    #[error("memory storage failed: {0}")]
    Store(#[source] E),
    /// Explicit reconciliation was requested without a configured provider.
    #[error("memory reconciler is not configured")]
    ReconcilerDisabled,
    /// Explicit reranking was requested without a configured provider.
    #[error("memory reranker is not configured")]
    RerankerDisabled,
}
