use std::sync::Arc;

use super::{MemoryManagerError, validation};
use crate::{
    EmbeddingProvider, EntityExtractor, MemoryExtractor, MemoryLimits, MemoryReconciler,
    MemoryReranker, MemoryStore,
};

/// Stateless memory orchestration over one application-owned store and model providers.
pub struct MemoryManager<S: MemoryStore> {
    pub(super) store: S,
    pub(super) extractor: Arc<dyn MemoryExtractor<S::Content>>,
    pub(super) embedder: Option<Arc<dyn EmbeddingProvider>>,
    pub(super) entity_extractor: Option<Arc<dyn EntityExtractor>>,
    pub(super) reconciler: Option<Arc<dyn MemoryReconciler<S::MemoryId, S::Content>>>,
    pub(super) reranker: Option<Arc<dyn MemoryReranker<S::MemoryId, S::Content>>>,
    pub(super) limits: MemoryLimits,
    pub(super) contract: crate::ExtractionContract,
}

impl<S: MemoryStore> MemoryManager<S> {
    /// Rejects full-manager operations before any store or quota-consuming provider work.
    pub(super) fn require_embedder(
        &self,
    ) -> Result<&dyn EmbeddingProvider, MemoryManagerError<S::Error>> {
        self.embedder.as_deref().ok_or_else(|| {
            MemoryManagerError::InvalidConfiguration(vec![
                "operation requires a full manager built with an embedding provider".into(),
            ])
        })
    }
    /// Borrows the configured store for application-owned source and maintenance operations.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Starts deferred validation without creating tables, workers, or lifecycle state.
    pub fn builder(store: S) -> MemoryManagerBuilder<S> {
        MemoryManagerBuilder {
            store,
            extractor: None,
            embedder: None,
            entity_extractor: None,
            reconciler: None,
            reranker: None,
            limits: MemoryLimits::default(),
            errors: Vec::new(),
        }
    }
}

/// Accumulating configuration for a storage-independent memory manager.
pub struct MemoryManagerBuilder<S: MemoryStore> {
    store: S,
    extractor: Option<Arc<dyn MemoryExtractor<S::Content>>>,
    embedder: Option<Arc<dyn EmbeddingProvider>>,
    entity_extractor: Option<Arc<dyn EntityExtractor>>,
    reconciler: Option<Arc<dyn MemoryReconciler<S::MemoryId, S::Content>>>,
    reranker: Option<Arc<dyn MemoryReranker<S::MemoryId, S::Content>>>,
    limits: MemoryLimits,
    errors: Vec<String>,
}

impl<S: MemoryStore> MemoryManagerBuilder<S> {
    /// Sets the required one-pass extractor.
    pub fn memory_extractor(
        mut self,
        provider: impl MemoryExtractor<S::Content> + 'static,
    ) -> Self {
        self.extractor = Some(Arc::new(provider));
        self
    }
    /// Sets the batch embedding provider required by `build`; omit it for `build_preview`.
    pub fn embedding_provider(mut self, provider: impl EmbeddingProvider + 'static) -> Self {
        self.embedder = Some(Arc::new(provider));
        self
    }
    /// Sets optional fallback and query entity extraction.
    pub fn entity_extractor(mut self, provider: impl EntityExtractor + 'static) -> Self {
        self.entity_extractor = Some(Arc::new(provider));
        self
    }
    /// Sets an optional classifier used only by explicit reconciliation calls.
    pub fn reconciler(
        mut self,
        provider: impl MemoryReconciler<S::MemoryId, S::Content> + 'static,
    ) -> Self {
        self.reconciler = Some(Arc::new(provider));
        self
    }
    /// Sets an optional reranker used only when requested by a search.
    pub fn reranker(
        mut self,
        provider: impl MemoryReranker<S::MemoryId, S::Content> + 'static,
    ) -> Self {
        self.reranker = Some(Arc::new(provider));
        self
    }
    /// Sets bounds, retaining all detected configuration errors until build.
    pub fn limits(mut self, limits: MemoryLimits) -> Self {
        validation::limits(&limits, &mut self.errors);
        self.limits = limits;
        self
    }
    /// Validates configuration and embedding compatibility without owning source lifecycle.
    pub async fn build(mut self) -> Result<MemoryManager<S>, MemoryManagerError<S::Error>> {
        let contract = self.prepare(true)?;
        let embedder = self.embedder.as_ref().ok_or_else(|| {
            MemoryManagerError::InvalidConfiguration(vec!["missing embedder".into()])
        })?;
        self.store
            .validate(&embedder.profile(), contract.profile())
            .await
            .map_err(MemoryManagerError::Store)?;
        self.finish(contract)
    }

    /// Builds extraction-preview and inventory capability without an embedding runtime.
    /// Rejects supplied embedding providers; validates the store's extraction compatibility.
    /// Ingestion, search and reconciliation fail before I/O on the returned manager.
    pub async fn build_preview(mut self) -> Result<MemoryManager<S>, MemoryManagerError<S::Error>>
    where
        S: crate::PreviewStore,
    {
        let contract = self.prepare(false)?;
        self.store
            .validate_preview(contract.profile())
            .await
            .map_err(MemoryManagerError::Store)?;
        self.finish(contract)
    }

    /// Moves already validated components into their single authoritative manager owner.
    fn finish(
        self,
        contract: crate::ExtractionContract,
    ) -> Result<MemoryManager<S>, MemoryManagerError<S::Error>> {
        let extractor = self.extractor.ok_or_else(|| {
            MemoryManagerError::InvalidConfiguration(vec!["missing extractor".into()])
        })?;
        Ok(MemoryManager {
            store: self.store,
            contract,
            extractor,
            embedder: self.embedder,
            entity_extractor: self.entity_extractor,
            reconciler: self.reconciler,
            reranker: self.reranker,
            limits: self.limits,
        })
    }

    /// Validates immutable configuration before storage access or schema compilation.
    fn prepare(
        &mut self,
        full: bool,
    ) -> Result<crate::ExtractionContract, MemoryManagerError<S::Error>> {
        self.validate_configuration(full);
        if !self.errors.is_empty() {
            return Err(MemoryManagerError::InvalidConfiguration(std::mem::take(
                &mut self.errors,
            )));
        }
        Ok(crate::ExtractionContract::new::<S::Content>(&self.limits)?)
    }

    /// Collects provider and identity errors without allocating placeholder runtime providers.
    fn validate_configuration(&mut self, full: bool) {
        if self.extractor.is_none() {
            self.errors.push("memory extractor is required".into());
        }
        if full && self.embedder.is_none() {
            self.errors.push("embedding provider is required".into());
        }
        if !full && self.embedder.is_some() {
            self.errors
                .push("build_preview does not accept an embedding provider".into());
        }
        if let Some(provider) = &self.extractor
            && provider.revision().trim().is_empty()
        {
            self.errors
                .push("extractor revision must not be empty".into());
        }
        if let Some(provider) = &self.reconciler
            && provider.revision().trim().is_empty()
        {
            self.errors
                .push("reconciler revision must not be empty".into());
        }
        if full && let Some(provider) = &self.embedder {
            validation::profile(&provider.profile(), &mut self.errors);
        }
    }
}
