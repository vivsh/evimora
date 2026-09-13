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
    pub(super) embedder: Arc<dyn EmbeddingProvider>,
    pub(super) entity_extractor: Option<Arc<dyn EntityExtractor>>,
    pub(super) reconciler: Option<Arc<dyn MemoryReconciler<S::MemoryId, S::Content>>>,
    pub(super) reranker: Option<Arc<dyn MemoryReranker<S::MemoryId, S::Content>>>,
    pub(super) limits: MemoryLimits,
    pub(super) contract: crate::ExtractionContract,
}

impl<S: MemoryStore> MemoryManager<S> {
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
    /// Sets the required batch embedding provider.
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
        self.validate_configuration();
        if !self.errors.is_empty() {
            return Err(MemoryManagerError::InvalidConfiguration(self.errors));
        }
        let extractor = self.extractor.ok_or_else(|| {
            MemoryManagerError::InvalidConfiguration(vec!["missing extractor".into()])
        })?;
        let embedder = self.embedder.ok_or_else(|| {
            MemoryManagerError::InvalidConfiguration(vec!["missing embedder".into()])
        })?;
        let contract = crate::ExtractionContract::new::<S::Content>(&self.limits)?;
        self.store
            .validate(&embedder.profile(), contract.profile())
            .await
            .map_err(MemoryManagerError::Store)?;
        Ok(MemoryManager {
            store: self.store,
            contract,
            extractor,
            embedder,
            entity_extractor: self.entity_extractor,
            reconciler: self.reconciler,
            reranker: self.reranker,
            limits: self.limits,
        })
    }

    /// Collects provider and identity errors without allocating placeholder runtime providers.
    fn validate_configuration(&mut self) {
        if self.extractor.is_none() {
            self.errors.push("memory extractor is required".into());
        }
        if self.embedder.is_none() {
            self.errors.push("embedding provider is required".into());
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
        if let Some(provider) = &self.embedder {
            validation::profile(&provider.profile(), &mut self.errors);
        }
    }
}
