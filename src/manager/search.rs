use super::{MemoryManager, MemoryManagerError, validation};
use crate::{
    EntityExtractionInput, MemoryStore, PreparedSearch, RerankCandidate, RerankRequest,
    SearchRequest, SearchResult,
};
use chrono::Utc;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

impl<S: MemoryStore> MemoryManager<S> {
    /// Searches the application's native scope without invoking extraction or reconciliation.
    pub async fn search(
        &self,
        scope: &S::Scope,
        text: impl Into<String>,
    ) -> Result<
        Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
        MemoryManagerError<S::Error>,
    > {
        self.search_with(scope, SearchRequest::new(text)?).await
    }

    /// Prepares enabled query providers, delegates complete search semantics, and optionally reranks.
    pub async fn search_with(
        &self,
        scope: &S::Scope,
        mut request: SearchRequest,
    ) -> Result<
        Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
        MemoryManagerError<S::Error>,
    > {
        let embedder = self.require_embedder()?;
        validation::search(&request).map_err(MemoryManagerError::InvalidInput)?;
        if request.rerank_candidate_limit.is_some() && self.reranker.is_none() {
            return Err(MemoryManagerError::RerankerDisabled);
        }
        super::temporal::analyze_temporal_query(&mut request, Utc::now());
        self.query_entities(&mut request).await?;
        let embedding = if request.weights.vector > 0.0 {
            let mut batch = embedder
                .embed_queries(std::slice::from_ref(&request.text))
                .await?;
            validation::embeddings(&batch, 1, embedder.profile().dimensions)
                .map_err(MemoryManagerError::InvalidInput)?;
            batch.pop()
        } else {
            None
        };
        let rerank = request
            .rerank_candidate_limit
            .take()
            .map(|candidate_limit| {
                let final_limit = std::mem::replace(&mut request.limit, candidate_limit);
                (request.text.clone(), final_limit)
            });
        let results = self
            .store
            .search(scope, &PreparedSearch { request, embedding })
            .await
            .map_err(MemoryManagerError::Store)?;
        validation::results(&results, &self.limits).map_err(MemoryManagerError::InvalidInput)?;
        if let Some((query, limit)) = rerank {
            self.rerank(query, limit, results).await
        } else {
            Ok(results)
        }
    }

    /// Treats optional query-entity provider failure as a skipped channel; validates successful output.
    async fn query_entities(
        &self,
        request: &mut SearchRequest,
    ) -> Result<(), MemoryManagerError<S::Error>> {
        let Some(provider) = &self.entity_extractor else {
            return Ok(());
        };
        if request.weights.entity == 0.0 || !request.entity_keys.is_empty() {
            return Ok(());
        }
        let inputs = [EntityExtractionInput {
            position: 0,
            text: request.text.clone(),
        }];
        let Ok(mut batch) = provider.extract(&inputs).await else {
            return Ok(());
        };
        if batch.len() != 1 {
            return Err(MemoryManagerError::InvalidInput(
                "query entity batch length mismatch".into(),
            ));
        }
        if let Some(entities) = batch.pop() {
            validation::entities(&entities, &self.limits)
                .map_err(MemoryManagerError::InvalidInput)?;
            request.entity_keys = entities.into_iter().map(|e| e.entity_key).collect();
        }
        Ok(())
    }

    /// Applies validated provider ranking and retains every connected conflict counterpart.
    async fn rerank(
        &self,
        query: String,
        limit: u32,
        results: Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
    ) -> Result<
        Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
        MemoryManagerError<S::Error>,
    > {
        let provider = self
            .reranker
            .as_ref()
            .ok_or(MemoryManagerError::RerankerDisabled)?;
        let candidates = results
            .iter()
            .map(|r| RerankCandidate {
                id: r.memory.id.clone(),
                content: r.memory.content.clone(),
                fused_score: r.score,
            })
            .collect();
        let ranked = provider
            .rerank(RerankRequest {
                query,
                candidates,
                limit,
            })
            .await?;
        if ranked.len() > limit as usize {
            return Err(MemoryManagerError::InvalidInput(
                "rerank result limit exceeded".into(),
            ));
        }
        self.apply_ranking(results, ranked)
    }

    /// Validates native ranking IDs and restores their complete conflict components.
    #[allow(clippy::type_complexity)]
    fn apply_ranking(
        &self,
        results: Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
        ranked: Vec<crate::RerankResult<S::MemoryId>>,
    ) -> Result<
        Vec<SearchResult<S::MemoryId, S::EvidenceId, S::Content>>,
        MemoryManagerError<S::Error>,
    > {
        let conflicts = results
            .iter()
            .map(|r| (r.memory.id.clone(), r.conflicts.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut remaining = results
            .into_iter()
            .enumerate()
            .map(|(i, r)| (r.memory.id.clone(), (i, r)))
            .collect::<BTreeMap<_, _>>();
        let mut selected = Vec::new();
        for ranked in ranked {
            if !ranked.score.is_finite() {
                return Err(MemoryManagerError::InvalidInput(
                    "non-finite rerank score".into(),
                ));
            }
            let (_, mut result) = remaining.remove(&ranked.memory_id).ok_or_else(|| {
                MemoryManagerError::InvalidInput("unknown or duplicate rerank ID".into())
            })?;
            result.rerank_score = Some(ranked.score);
            selected.push(result);
        }
        let mut pending = selected
            .iter()
            .map(|r| r.memory.id.clone())
            .collect::<VecDeque<_>>();
        let mut reached = BTreeSet::new();
        while let Some(id) = pending.pop_front() {
            if reached.insert(id.clone()) {
                pending.extend(conflicts.get(&id).into_iter().flatten().cloned());
            }
        }
        let mut additions = reached
            .into_iter()
            .filter_map(|id| remaining.remove(&id))
            .collect::<Vec<_>>();
        additions.sort_by_key(|(i, _)| *i);
        selected.extend(additions.into_iter().map(|(_, r)| r));
        Ok(selected)
    }
}
