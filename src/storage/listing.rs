use serde::{Deserialize, Serialize};

/// Immutable inventory ordering, independent of relevance or source observation time.
/// Native ID breaks creation-time ties in the same direction. Unsupported sorts must fail.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemorySort {
    /// Ascending native claim identity, using the store's documented identity ordering.
    #[default]
    IdAsc,
    /// Descending native claim identity.
    IdDesc,
    /// Oldest claim creation time first, then ascending native claim identity.
    CreatedAtAsc,
    /// Newest claim creation time first, then descending native claim identity.
    CreatedAtDesc,
}

/// Bounded inventory read, independent of relevance ranking and retrieval visibility.
/// Keep scope, sort and stale policy unchanged when continuing with a returned cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRequest<Cursor> {
    /// Maximum items to return, from 1 through 1,000; defaults to 50.
    pub limit: usize,
    /// Exclusive continuation in the requested immutable ordering.
    pub after: Option<Cursor>,
    /// Include retained stale claims; deleted claims are never returned.
    pub include_stale: bool,
    /// Selected ordering; defaults to ascending native ID, including when omitted in JSON.
    #[serde(default)]
    pub sort: MemorySort,
}

impl<Cursor> ListRequest<Cursor> {
    /// Creates a first-page request excluding stale claims, with a limit of 50.
    pub fn new() -> Self {
        Self {
            limit: 50,
            after: None,
            include_stale: false,
            sort: MemorySort::default(),
        }
    }

    /// Sets the page bound; invalid values fail at execution rather than being clamped.
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Continues strictly after a cursor returned for the same scope, sort and stale policy.
    pub fn after(mut self, cursor: Cursor) -> Self {
        self.after = Some(cursor);
        self
    }

    /// Selects inventory ordering. Changing it starts a new traversal: omit any previous cursor.
    pub fn sort(mut self, sort: MemorySort) -> Self {
        self.sort = sort;
        self
    }

    /// Selects whether retained stale claims are included in the inventory.
    pub fn include_stale(mut self, include: bool) -> Self {
        self.include_stale = include;
        self
    }

    /// Checks the finite page bound; stores must also validate direct calls.
    pub fn validate(&self) -> Result<(), crate::MemoryError> {
        if !(1..=1_000).contains(&self.limit) {
            return Err(crate::MemoryError::InvalidPageSize);
        }
        Ok(())
    }
}

impl<Cursor> Default for ListRequest<Cursor> {
    fn default() -> Self {
        Self::new()
    }
}

/// One inventory page of existing typed memories, without scores or conflict expansion.
/// Pages are live reads, not a retained cross-request snapshot. Concurrent inserts before
/// the cursor may be missed; deletions and stale transitions may change subsequent pages.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryPage<M, Cursor> {
    /// At most the requested limit, in the store's stable total order; full if there is continuation.
    pub items: Vec<M>,
    /// Present only when another matching item existed during this read.
    pub next_cursor: Option<Cursor>,
}

#[cfg(test)]
mod tests;
