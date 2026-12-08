use super::{Ingestion, MemoryManager, MemoryManagerError, validation};
use crate::{
    EntityExtractionInput, Evidence, ExtractedMemory, ExtractionEvidence, ExtractionRequest,
    MemoryStore, PreparedMemory,
};
use std::collections::BTreeSet;

impl<S: MemoryStore> MemoryManager<S> {
    /// Reads all context but extracts only incomplete sources, then publishes atomically.
    pub(super) async fn run_ingestion(
        &self,
        evidences: &[S::Evidence],
        summary_max_bytes: Option<usize>,
        previous_summary: Option<&str>,
    ) -> Result<Ingestion<S::MemoryId>, MemoryManagerError<S::Error>> {
        self.require_embedder()?;
        let inputs = self.accepted_inputs(evidences, summary_max_bytes, previous_summary)?;
        let cached = self.load_completion(evidences).await?;
        let eligible = eligible_indices(cached.iter().map(Option::is_some));
        if eligible.is_empty() && summary_max_bytes.is_none() {
            return Ok(Ingestion {
                memory_ids: cached.into_iter().flatten().flatten().collect(),
                summary: None,
            });
        }
        let (output, texts) = self
            .extract_claims(&inputs, &eligible, summary_max_bytes, previous_summary)
            .await?;
        let prepared = self.embed_claims(output.memories, texts).await?;
        let ids = self
            .store
            .publish(evidences, &prepared)
            .await
            .map_err(MemoryManagerError::Store)?;
        validate_ids(ids.iter().map(|ids| Some(ids.as_slice())), evidences.len())?;
        Ok(Ingestion {
            memory_ids: ids.into_iter().flatten().collect(),
            summary: output.summary,
        })
    }

    /// Uses the selected completion policy, sharing accepted-input normalization with ingestion.
    pub(super) async fn preview_ingestion(
        &self,
        evidences: &[S::Evidence],
        summary_max_bytes: Option<usize>,
        previous_summary: Option<&str>,
        respect_completion: bool,
    ) -> Result<crate::Extraction<S::Content>, MemoryManagerError<S::Error>> {
        let inputs = self.accepted_inputs(evidences, summary_max_bytes, previous_summary)?;
        let eligible = if respect_completion {
            let cached = self.load_completion(evidences).await?;
            eligible_indices(cached.iter().map(Option::is_some))
        } else {
            eligible_indices(std::iter::repeat_n(false, evidences.len()))
        };
        let (output, _) = self
            .extract_claims(&inputs, &eligible, summary_max_bytes, previous_summary)
            .await?;
        Ok(output)
    }

    /// Shares validation, text-size checks and entity enrichment between preview and publication.
    pub(super) async fn extract_claims(
        &self,
        evidences: &[ExtractionEvidence<'_>],
        eligible: &[usize],
        summary_max_bytes: Option<usize>,
        previous_summary: Option<&str>,
    ) -> Result<(crate::Extraction<S::Content>, Vec<String>), MemoryManagerError<S::Error>> {
        validate_input(evidences, &self.limits, summary_max_bytes)?;
        validate_summary_context(previous_summary, summary_max_bytes, &self.limits)?;
        if eligible.is_empty() && summary_max_bytes.is_none() {
            return Ok((
                crate::Extraction {
                    memories: Vec::new(),
                    summary: None,
                },
                Vec::new(),
            ));
        }
        let mut output = self
            .extract(evidences, eligible, summary_max_bytes, previous_summary)
            .await?;
        let texts = render_claims(&output.memories, self.limits.max_memory_bytes)?;
        validation::claims(&output.memories, &self.limits)
            .map_err(MemoryManagerError::InvalidInput)?;
        self.resolve_entities(&mut output.memories, &texts).await?;
        Ok((output, texts))
    }

    /// Supplies all context with eligible owners, then independently validates complete output.
    async fn extract(
        &self,
        evidences: &[ExtractionEvidence<'_>],
        eligible: &[usize],
        summary_max_bytes: Option<usize>,
        previous_summary: Option<&str>,
    ) -> Result<crate::Extraction<S::Content>, MemoryManagerError<S::Error>> {
        let output = self
            .extractor
            .extract(ExtractionRequest {
                contract: &self.contract,
                evidences,
                extract_indices: eligible,
                summary_max_bytes,
                previous_summary,
                max_memories: self.limits.max_memories_per_ingestion,
                memory_token_target: self.limits.memory_token_target,
            })
            .await?;
        self.contract
            .validate(&output, eligible, summary_max_bytes)?;
        Ok(output)
    }

    /// Normalizes source views once so timestamps/order are identical across accepted-source paths.
    fn accepted_inputs<'a>(
        &self,
        evidences: &'a [S::Evidence],
        summary: Option<usize>,
        previous: Option<&str>,
    ) -> Result<Vec<ExtractionEvidence<'a>>, MemoryManagerError<S::Error>> {
        validate_input_options(evidences.len(), &self.limits, summary)?;
        let inputs = evidences
            .iter()
            .map(|source| ExtractionEvidence {
                content: source.content(),
                observed_at: source.observed_at(),
            })
            .collect::<Vec<_>>();
        validate_input(&inputs, &self.limits, summary)?;
        validate_summary_context(previous, summary, &self.limits)?;
        Ok(inputs)
    }

    /// Shares the exact completion lookup and result-contract checks with ingestion and preview.
    async fn load_completion(
        &self,
        evidences: &[S::Evidence],
    ) -> Result<Vec<Option<Vec<S::MemoryId>>>, MemoryManagerError<S::Error>> {
        let cached = self
            .store
            .load_ingestions(evidences)
            .await
            .map_err(MemoryManagerError::Store)?;
        validate_ids(cached.iter().map(Option::as_deref), evidences.len())?;
        Ok(cached)
    }

    /// Completes only omitted entity analysis; explicitly empty entities remain authoritative.
    async fn resolve_entities(
        &self,
        claims: &mut [ExtractedMemory<S::Content>],
        texts: &[String],
    ) -> Result<(), MemoryManagerError<S::Error>> {
        let missing = claims
            .iter()
            .enumerate()
            .filter(|(_, claim)| claim.entities.is_none())
            .map(|(position, _)| EntityExtractionInput {
                position,
                text: texts[position].clone(),
            })
            .collect::<Vec<_>>();
        let batches = if let Some(provider) = self
            .entity_extractor
            .as_ref()
            .filter(|_| !missing.is_empty())
        {
            provider.extract(&missing).await?
        } else {
            vec![Vec::new(); missing.len()]
        };
        if batches.len() != missing.len() {
            return Err(MemoryManagerError::InvalidInput(
                "entity batch length mismatch".into(),
            ));
        }
        for (input, entities) in missing.into_iter().zip(batches) {
            validation::entities(&entities, &self.limits)
                .map_err(MemoryManagerError::InvalidInput)?;
            claims[input.position].entities = Some(entities);
        }
        Ok(())
    }

    /// Embeds one ordered document batch without allocating IDs or persisting partial output.
    async fn embed_claims(
        &self,
        claims: Vec<ExtractedMemory<S::Content>>,
        texts: Vec<String>,
    ) -> Result<Vec<PreparedMemory<S::Content>>, MemoryManagerError<S::Error>> {
        if claims.is_empty() {
            return Ok(Vec::new());
        }
        let embedder = self.require_embedder()?;
        let embeddings = embedder.embed_documents(&texts).await?;
        validation::embeddings(&embeddings, claims.len(), embedder.profile().dimensions)
            .map_err(MemoryManagerError::InvalidInput)?;
        Ok(claims
            .into_iter()
            .zip(texts)
            .zip(embeddings)
            .map(|((claim, text), embedding)| PreparedMemory {
                claim,
                text,
                embedding,
            })
            .collect())
    }
}

/// Bound caller-owned continuity separately from evidence; reject ignored or unusable context before I/O.
pub(super) fn validate_summary_context<Error: std::error::Error + 'static>(
    previous: Option<&str>,
    summary: Option<usize>,
    limits: &crate::MemoryLimits,
) -> Result<(), MemoryManagerError<Error>> {
    if previous.is_some_and(|text| {
        summary.is_none() || text.trim().is_empty() || text.len() > limits.max_ingestion_bytes
    }) {
        return Err(MemoryManagerError::InvalidInput(
            "invalid previous summary context".into(),
        ));
    }
    Ok(())
}

/// Bounds normalized context before provider access, with checked byte arithmetic.
/// Accepted evidence calls this before completion lookup; opaque submissions first resolve views.
fn validate_input<Error: std::error::Error + 'static>(
    evidences: &[ExtractionEvidence<'_>],
    limits: &crate::MemoryLimits,
    summary: Option<usize>,
) -> Result<(), MemoryManagerError<Error>> {
    validate_input_options(evidences.len(), limits, summary)?;
    let bytes = evidences.iter().try_fold(0usize, |sum, source| {
        (!source.content.trim().is_empty()).then_some(())?;
        sum.checked_add(source.content.len())
    });
    if bytes.is_none_or(|n| n > limits.max_ingestion_bytes) {
        return Err(MemoryManagerError::InvalidInput(
            "empty or oversized evidence batch; chunk it in the application".into(),
        ));
    }
    Ok(())
}

/// Checks common batch and summary bounds before resolving opaque submissions or allocating views.
pub(super) fn validate_input_options<Error: std::error::Error + 'static>(
    count: usize,
    limits: &crate::MemoryLimits,
    summary: Option<usize>,
) -> Result<(), MemoryManagerError<Error>> {
    if summary == Some(0) {
        return Err(crate::ContentError::SummarySize.into());
    }
    if count == 0 || count > limits.max_evidences_per_ingestion {
        return Err(MemoryManagerError::InvalidInput(
            "empty or oversized evidence batch; chunk it in the application".into(),
        ));
    }
    Ok(())
}

/// Completion, not claim count, determines eligibility; input positions never change.
pub(super) fn eligible_indices(completed: impl Iterator<Item = bool>) -> Vec<usize> {
    completed
        .enumerate()
        .filter_map(|(index, done)| (!done).then_some(index))
        .collect()
}

/// Checks the positional store response and globally unique committed identities.
fn validate_ids<'a, Id: Ord + 'a, Error: std::error::Error + 'static>(
    groups: impl Iterator<Item = Option<&'a [Id]>>,
    expected: usize,
) -> Result<(), MemoryManagerError<Error>> {
    let mut seen = BTreeSet::new();
    let mut count = 0;
    for group in groups {
        count += 1;
        for id in group.into_iter().flatten() {
            if !seen.insert(id) {
                return Err(MemoryManagerError::InvalidInput(
                    "store returned duplicate claim IDs".into(),
                ));
            }
        }
    }
    if count != expected {
        return Err(MemoryManagerError::InvalidInput(
            "store returned an invalid source group count".into(),
        ));
    }
    Ok(())
}

/// Renders once, preserving structured byte-limit failures and the exact document to embed/store.
fn render_claims<C: crate::MemoryContent>(
    claims: &[ExtractedMemory<C>],
    max_bytes: usize,
) -> Result<Vec<String>, crate::ContentError> {
    claims
        .iter()
        .map(|claim| {
            let text = claim.text();
            crate::content::contract::validate_size(&claim.content, &text, max_bytes)?;
            Ok(text.into_owned())
        })
        .collect()
}
