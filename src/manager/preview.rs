use super::{
    MemoryManager, MemoryManagerError,
    ingest::{eligible_indices, validate_input_options, validate_summary_context},
};
use crate::{Extraction, PreviewStore};
use std::{
    future::{Future, IntoFuture},
    pin::Pin,
};

/// Lazy, borrowed completion-aware extraction of submissions, without accepting or publishing them.
/// The caller owns authorization; the store resolves scoped source identity and completion.
#[must_use = "preview requests do nothing unless awaited"]
pub struct Preview<'a, S: PreviewStore> {
    manager: &'a MemoryManager<S>,
    scope: &'a S::Scope,
    sources: &'a [S::Submission],
    summary_max_bytes: Option<usize>,
    previous_summary: Option<&'a str>,
}

impl<'a, S: PreviewStore> Preview<'a, S> {
    /// Requests a required nonblank summary in the extraction call, even with no eligible owners.
    /// A zero limit fails before store/provider access; returned text remains caller-owned.
    pub fn summary(mut self, max_bytes: usize) -> Self {
        self.summary_max_bytes = Some(max_bytes);
        self
    }

    /// Borrows continuity separately from evidence; requires summary output and valid byte bounds.
    pub fn previous_summary(mut self, summary: Option<&'a str>) -> Self {
        self.previous_summary = summary;
        self
    }

    /// Resolves one short read snapshot, then uses the same extraction path as accepted evidence.
    async fn run(self) -> Result<Extraction<S::Content>, MemoryManagerError<S::Error>> {
        let limits = &self.manager.limits;
        validate_input_options(self.sources.len(), limits, self.summary_max_bytes)?;
        validate_summary_context(self.previous_summary, self.summary_max_bytes, limits)?;
        let resolved = self
            .manager
            .store
            .resolve_preview(self.scope, self.sources)
            .await
            .map_err(MemoryManagerError::Store)?;
        if resolved.len() != self.sources.len() {
            return Err(MemoryManagerError::InvalidInput(
                "store returned an invalid resolved source count".into(),
            ));
        }
        let eligible = eligible_indices(resolved.iter().map(|source| source.completed));
        let inputs = resolved
            .into_iter()
            .map(|source| source.evidence)
            .collect::<Vec<_>>();
        let (output, _) = self
            .manager
            .extract_claims(
                &inputs,
                &eligible,
                self.summary_max_bytes,
                self.previous_summary,
            )
            .await?;
        Ok(output)
    }
}

impl<'a, S: PreviewStore> IntoFuture for Preview<'a, S> {
    type Output = Result<Extraction<S::Content>, MemoryManagerError<S::Error>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

impl<S: PreviewStore> MemoryManager<S> {
    /// Previews ordered application submissions with completion-aware ownership and no embedding
    /// or storage mutations. Source lookup does not reserve later acceptance/publication: concurrent
    /// changes or stochastic providers may make a later ingestion differ. No IDs are fabricated.
    pub fn preview_sources<'a>(
        &'a self,
        scope: &'a S::Scope,
        sources: &'a [S::Submission],
    ) -> Preview<'a, S> {
        Preview {
            manager: self,
            scope,
            sources,
            summary_max_bytes: None,
            previous_summary: None,
        }
    }
}
