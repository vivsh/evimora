use super::{MemoryManager, MemoryManagerError, validation};
use crate::{
    EntityExtractionInput, Evidence, ExtractedMemory, ExtractionRequest, MemoryStore,
    PreparedMemory,
};
use std::collections::BTreeSet;

impl<S: MemoryStore> MemoryManager<S> {
    /// Extracts and atomically publishes claims from an existing application record.
    /// The store owns idempotency and obsolete-source rejection; no source row or job is created.
    pub async fn ingest(
        &self,
        evidence: &S::Evidence,
    ) -> Result<Vec<S::MemoryId>, MemoryManagerError<S::Error>> {
        let content = evidence.content();
        if content.trim().is_empty() || content.len() > self.limits.max_evidence_bytes {
            return Err(MemoryManagerError::InvalidInput(
                "empty or oversized evidence; chunk it in the application".into(),
            ));
        }
        let mut claims = self
            .extractor
            .extract(ExtractionRequest {
                contract: &self.contract,
                evidence: content.to_owned(),
                observed_at: evidence.observed_at(),
                max_memories: self.limits.max_memories_per_evidence,
                memory_token_target: self.limits.memory_token_target,
            })
            .await?;
        self.contract.validate(&claims)?;
        let texts = render_claims(&claims, self.limits.max_memory_bytes)?;
        validation::claims(&claims, &self.limits).map_err(MemoryManagerError::InvalidInput)?;
        self.resolve_entities(&mut claims, &texts).await?;
        let prepared = self.embed_claims(claims, texts).await?;
        let ids = self
            .store
            .publish(evidence, &prepared)
            .await
            .map_err(MemoryManagerError::Store)?;
        if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
            return Err(MemoryManagerError::InvalidInput(
                "store publication returned an invalid ID batch".into(),
            ));
        }
        Ok(ids)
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
