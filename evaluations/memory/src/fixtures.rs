//! Deterministic evidence and relation providers for standalone evaluation fixtures.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use evimora::postgres::{EvidenceSubmission, MemoryId, MemoryProfile, PostgresStore};
use evimora::{
    Embedding, EmbeddingProfile, EmbeddingProvider, ExtractedMemory, Extraction, ExtractionRequest,
    MemoryExtractor, MemoryKind, MemoryLimits, MemoryManager, MemoryReconciler, ProviderError,
    ReconciliationDecision, ReconciliationGroup, ReconciliationOutcome, TemporalMetadata,
};
use mool as db;

use crate::EvaluationError;
use crate::baseline::hash_embedding_with_dimensions;

const EXTRACTOR: &str = "fixture-lines-v1";
const RECONCILER: &str = "fixture-relations-v1";
pub(crate) const CLAIMS_PER_SOURCE: usize = 256;

pub(crate) struct FixtureEmbedding;

#[async_trait]
impl EmbeddingProvider for FixtureEmbedding {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "evimora-fixture-hash".into(),
            revision: "v1".into(),
            dimensions: 384,
            document_format_revision: "raw-text-v1".into(),
        }
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts
            .iter()
            .map(|text| hash_embedding_with_dimensions(text, 384))
            .collect()
    }
}

/// Pins a disposable schema to the provider and fixture policy revisions.
pub(crate) fn profile(embedder: &impl EmbeddingProvider) -> MemoryProfile {
    let embedding = embedder.profile();
    MemoryProfile::new(
        embedding.model,
        embedding.revision,
        embedding.dimensions as i32,
        embedding.document_format_revision,
        EXTRACTOR,
        RECONCILER,
    )
}

#[cfg(feature = "fastembed")]
pub(crate) async fn fastembed(
    cache: std::path::PathBuf,
) -> Result<evimora_fastembed::FastEmbedProvider, EvaluationError> {
    evimora_fastembed::FastEmbedProvider::builder()
        .cache_dir(cache)
        .build()
        .await
        .map_err(|error| EvaluationError::InvalidConfiguration(error.to_string()))
}

/// Builds a manager for fixture batches with enough room to reconcile their published claims.
pub(crate) async fn manager(
    pool: &db::DbPool,
    profile: MemoryProfile,
    embedder: impl EmbeddingProvider + 'static,
) -> Result<MemoryManager<PostgresStore>, EvaluationError> {
    let limits = MemoryLimits {
        max_memories_per_ingestion: CLAIMS_PER_SOURCE,
        max_reconciliation_group: CLAIMS_PER_SOURCE * 2,
        ..MemoryLimits::default()
    };
    Ok(
        MemoryManager::builder(PostgresStore::new(pool.clone(), profile))
            .memory_extractor(FixtureExtractor)
            .embedding_provider(embedder)
            .reconciler(FixtureReconciler)
            .limits(limits)
            .build()
            .await?,
    )
}

pub(crate) fn evidence(
    key: &str,
    text: &str,
    observed_at: DateTime<Utc>,
) -> Result<EvidenceSubmission, EvaluationError> {
    Ok(EvidenceSubmission::new(key, text)?.with_observed_at(observed_at))
}

struct FixtureExtractor;

#[async_trait]
impl MemoryExtractor for FixtureExtractor {
    fn revision(&self) -> &str {
        EXTRACTOR
    }

    /// Emits one claim per nonempty line, using original evidence indices for provenance.
    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        let memories = request
            .extract_indices
            .iter()
            .flat_map(|&index| {
                let source = &request.evidences[index];
                source
                    .content
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                    .map(move |line| ExtractedMemory {
                        evidence_index: index,
                        content: line.trim().to_owned(),
                        kind: MemoryKind::Fact,
                        entities: Some(Vec::new()),
                        temporal: TemporalMetadata {
                            valid_from: (line == "Harbor train platform green")
                                .then_some(source.observed_at),
                            event_at: line
                                .starts_with("Dated event ")
                                .then_some(source.observed_at),
                            ..Default::default()
                        },
                        metadata: serde_json::json!({}),
                    })
            })
            .collect();
        Ok(Extraction {
            memories,
            summary: None,
        })
    }
}

struct FixtureReconciler;

#[async_trait]
impl MemoryReconciler<MemoryId> for FixtureReconciler {
    fn revision(&self) -> &str {
        RECONCILER
    }

    /// Classifies the explicit correction and conflict patterns in the synthetic corpus.
    async fn reconcile(
        &self,
        group: &ReconciliationGroup<MemoryId>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        let mut relations = Vec::new();
        for new in &group.new_claims {
            for old in &group.candidates {
                if let Some(outcome) =
                    fixture_relation(&new.content, &old.content, new.temporal.valid_from)
                {
                    relations.push(ReconciliationDecision {
                        from_memory_id: new.id,
                        to_memory_id: old.id,
                        outcome,
                    });
                }
            }
        }
        Ok(relations)
    }
}

/// Maps a seeded pair to its expected relation without interpreting unrelated fixture text.
fn fixture_relation(
    new: &str,
    old: &str,
    effective_at: Option<DateTime<Utc>>,
) -> Option<ReconciliationOutcome> {
    if new == "Harbor train platform green" && old == "Harbor train platform blue" {
        return Some(ReconciliationOutcome::Supersedes { effective_at });
    }
    let old = old.strip_prefix("Fixture conflict: ")?;
    let new = new.strip_prefix("Fixture conflict: ")?;
    let (old_key, old_value) = old.split_once(" = ")?;
    let (new_key, new_value) = new.split_once(" = ")?;
    (new_key == old_key && new_value != old_value).then_some(ReconciliationOutcome::Conflicts)
}
