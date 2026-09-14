use std::{
    future::{Future, IntoFuture},
    pin::Pin,
};

use super::{MemoryManager, MemoryManagerError};
use crate::MemoryStore;

/// Committed claim identities plus an optional request-local, caller-owned summary.
#[derive(Debug, Clone, PartialEq)]
pub struct Ingestion<Id> {
    /// Ordered by input source, then source-local claim position; includes existing IDs.
    pub memory_ids: Vec<Id>,
    /// Describes supplied evidence, not necessarily newly inserted claims; retries may differ.
    pub summary: Option<String>,
}

/// Lazy, borrowed ingestion configuration. No provider or store work occurs before awaiting.
#[must_use = "ingestion requests do nothing unless awaited"]
pub struct Ingest<'a, S: MemoryStore> {
    pub(super) manager: &'a MemoryManager<S>,
    pub(super) evidences: &'a [S::Evidence],
    pub(super) summary_max_bytes: Option<usize>,
}

impl<S: MemoryStore> Ingest<'_, S> {
    /// Requests a required, nonblank summary of the entire input batch.
    /// Zero is rejected before store/provider work; the summary is never stored by Evimora.
    pub fn summary(mut self, max_bytes: usize) -> Self {
        self.summary_max_bytes = Some(max_bytes);
        self
    }
}

impl<'a, S: MemoryStore> IntoFuture for Ingest<'a, S> {
    type Output = Result<Ingestion<S::MemoryId>, MemoryManagerError<S::Error>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(
            self.manager
                .run_ingestion(self.evidences, self.summary_max_bytes),
        )
    }
}

impl<S: MemoryStore> MemoryManager<S> {
    /// Ingests one source through the same pipeline as a one-element batch.
    pub fn ingest<'a>(&'a self, evidence: &'a S::Evidence) -> Ingest<'a, S> {
        self.ingest_many(std::slice::from_ref(evidence))
    }

    /// Reads an ordered, same-scope batch together while assigning each claim one source owner.
    /// Empty/oversized batches and invalid sources fail when awaited; publication is atomic.
    pub fn ingest_many<'a>(&'a self, evidences: &'a [S::Evidence]) -> Ingest<'a, S> {
        Ingest {
            manager: self,
            evidences,
            summary_max_bytes: None,
        }
    }
}
