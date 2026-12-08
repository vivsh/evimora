use super::MemoryId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Caller-owned keyset position returned by PostgreSQL inventory listing.
/// Retains all ordering values so deleting the cursor row does not break continuation.
/// Reuse only with the original scope, sort direction and stale policy. Not an authorization token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemoryCursor {
    /// Position for ID sorting in either direction; UUID ordering is not chronology.
    Id(MemoryId),
    /// Position for claim-creation sorting in either direction, with native ID as tie-breaker.
    CreatedAt {
        /// Immutable stored claim creation time, not its evidence's observation time.
        created_at: DateTime<Utc>,
        /// Last returned claim's native identity.
        id: MemoryId,
    },
}
