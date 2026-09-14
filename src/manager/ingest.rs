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
    ) -> Result<Ingestion<S::MemoryId>, MemoryManagerError<S::Error>> {
        validate_input(evidences, &self.limits, summary_max_bytes)?;
        let cached = self
            .store
            .load_ingestions(evidences)
            .await
            .map_err(MemoryManagerError::Store)?;
        validate_ids(cached.iter().map(Option::as_deref), evidences.len())?;
        let eligible = cached
            .iter()
            .enumerate()
            .filter_map(|(i, ids)| ids.is_none().then_some(i))
            .collect::<Vec<_>>();
        if eligible.is_empty() && summary_max_bytes.is_none() {
            return Ok(Ingestion {
                memory_ids: cached.into_iter().flatten().flatten().collect(),
                summary: None,
            });
        }
        let output = self
            .extract(evidences, &eligible, summary_max_bytes)
            .await?;
        let mut claims = output.memories;
        let texts = render_claims(&claims, self.limits.max_memory_bytes)?;
        validation::claims(&claims, &self.limits).map_err(MemoryManagerError::InvalidInput)?;
        self.resolve_entities(&mut claims, &texts).await?;
        let prepared = self.embed_claims(claims, texts).await?;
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

    /// Supplies all context with eligible owners, then independently validates complete output.
    async fn extract(
        &self,
        evidences: &[S::Evidence],
        eligible: &[usize],
        summary_max_bytes: Option<usize>,
    ) -> Result<crate::Extraction<S::Content>, MemoryManagerError<S::Error>> {
        let inputs = evidences
            .iter()
            .map(|source| ExtractionEvidence {
                content: source.content(),
                observed_at: source.observed_at(),
            })
            .collect::<Vec<_>>();
        let output = self
            .extractor
            .extract(ExtractionRequest {
                contract: &self.contract,
                evidences: &inputs,
                extract_indices: eligible,
                summary_max_bytes,
                max_memories: self.limits.max_memories_per_ingestion,
                memory_token_target: self.limits.memory_token_target,
            })
            .await?;
        self.contract
            .validate(&output, eligible, summary_max_bytes)?;
        Ok(output)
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
        let embeddings = self.embedder.embed_documents(&texts).await?;
        validation::embeddings(
            &embeddings,
            claims.len(),
            self.embedder.profile().dimensions,
        )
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

/// Bounds all context before source lookup or provider access, with checked byte arithmetic.
fn validate_input<E: Evidence, Error: std::error::Error + 'static>(
    evidences: &[E],
    limits: &crate::MemoryLimits,
    summary: Option<usize>,
) -> Result<(), MemoryManagerError<Error>> {
    if summary == Some(0) {
        return Err(crate::ContentError::SummarySize.into());
    }
    let bytes = evidences.iter().try_fold(0usize, |sum, source| {
        (!source.content().trim().is_empty()).then_some(())?;
        sum.checked_add(source.content().len())
    });
    if evidences.is_empty()
        || evidences.len() > limits.max_evidences_per_ingestion
        || bytes.is_none_or(|n| n > limits.max_ingestion_bytes)
    {
        return Err(MemoryManagerError::InvalidInput(
            "empty or oversized evidence batch; chunk it in the application".into(),
        ));
    }
    Ok(())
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
