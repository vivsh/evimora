use mool as db;
use thiserror::Error;

/// PostgreSQL storage failure, including stale sources, invalid snapshots, and database errors.
#[derive(Debug, Error)]
pub enum PostgresStoreError {
    /// Invalid content payload, schema, or compatibility profile.
    #[error(transparent)]
    Content(#[from] crate::ContentError),
    /// Invalid backend input, such as an empty or oversized evidence key.
    #[error("invalid storage input: {0}")]
    InvalidInput(String),
    /// A typed database operation failed.
    #[error("database operation failed: {0}")]
    Database(#[from] db::DbError),
    /// Persisted data or configured storage semantics are invalid.
    #[error("stored memory data is invalid: {0}")]
    InvalidStoredData(String),
    /// A source key or snapshot disagrees with accepted immutable content.
    #[error("evidence key is already bound to different content")]
    EvidenceKeyConflict,
    /// The source or a requested claim is missing from the supplied scope.
    #[error("evidence was not found")]
    EvidenceNotFound,
    /// The migrated singleton profile is missing.
    #[error("memory profile row is missing")]
    MissingProfile,
    /// Concurrent mutations invalidated the reconciliation snapshot.
    #[error("scope revision changed during reconciliation")]
    ScopeRevisionChanged,
    /// Source invalidation prevents publication.
    #[error("evidence became stale during processing")]
    EvidenceStale,
    /// Returning a complete relation component exceeds the safety bound.
    #[error("relation expansion exceeded its configured safety bound")]
    RelationExpansionLimit,
    /// The requested projection rebuild exceeds its configured bound.
    #[error("projection rebuild contains {actual} claims, exceeding limit {limit}")]
    ProjectionRebuildLimit {
        /// Number of claims that require rebuilding.
        actual: usize,
        /// Configured maximum number of claims.
        limit: u32,
    },
}
