//! Runs evidence ingestion, reconciliation, and retrieval with small deterministic providers.

use async_trait::async_trait;
#[cfg(feature = "recall-postgres")]
use evimora::context::AssembledContext;
use evimora::context::{ContextAssembler, ContextError, ContextOptions};
#[cfg(feature = "recall-postgres")]
use evimora::postgres::EvidenceId;
use evimora::postgres::{
    EvidenceSubmission, MemoryId, MemoryProfile, PostgresStore, PostgresStoreError,
};
#[cfg(feature = "recall-postgres")]
use evimora::postgres::{RecallStore, RecallStoreError};
use evimora::{
    Embedding, EmbeddingProfile, EmbeddingProvider, ExtractedMemory, ExtractionRequest,
    MemoryExtractor, MemoryKind, MemoryReconciler, ProviderError, ReconciliationDecision,
    ReconciliationGroup, TemporalMetadata,
};
use evimora::{MemoryManager, MemoryManagerError};
#[cfg(feature = "recall-postgres")]
use evimora::{RecallBatch, RecallError};
use thiserror::Error;

#[derive(Debug, Error)]
enum ExampleError {
    #[error(transparent)]
    Database(#[from] mool::DbError),
    #[error(transparent)]
    Memory(#[from] MemoryManagerError<PostgresStoreError>),
    #[error(transparent)]
    Context(#[from] ContextError),
    #[error(transparent)]
    Store(#[from] PostgresStoreError),
    #[cfg(feature = "recall-postgres")]
    #[error(transparent)]
    Recall(#[from] RecallError<MemoryId>),
    #[cfg(feature = "recall-postgres")]
    #[error(transparent)]
    RecallStore(#[from] RecallStoreError),
    #[cfg(feature = "recall-postgres")]
    #[error(transparent)]
    RecallFlush(#[from] tokio::task::JoinError),
}

struct Extractor;

#[async_trait]
impl MemoryExtractor for Extractor {
    fn revision(&self) -> &str {
        "example-extractor-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(Vec::new()),
                kind: MemoryKind::Fact,
                temporal: TemporalMetadata::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

struct Embedder;

#[async_trait]
impl EmbeddingProvider for Embedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "example-embedding".to_owned(),
            revision: "v1".to_owned(),
            dimensions: 3,
            document_format_revision: "claim-text-v1".to_owned(),
        }
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts
            .iter()
            .map(|text| {
                let length = text.len() as f32;
                Embedding::new(vec![length, 1.0, 0.5]).map_err(|error| {
                    ProviderError::new("invalid_embedding", error.to_string(), false)
                })
            })
            .collect()
    }
}

struct Reconciler;

#[async_trait]
impl MemoryReconciler<MemoryId> for Reconciler {
    fn revision(&self) -> &str {
        "example-reconciler-v1"
    }

    async fn reconcile(
        &self,
        _group: &ReconciliationGroup<MemoryId>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        Ok(Vec::new())
    }
}

#[tokio::main]
async fn main() -> Result<(), ExampleError> {
    let conf = mool::DbConf::from_env()?;
    let pool = mool::DbPool::from_conf(&conf).await?;
    let profile = MemoryProfile::new(
        "example-embedding",
        "v1",
        3,
        "claim-text-v1",
        "example-extractor-v1",
        "example-reconciler-v1",
    );
    // Apply memory_schema(profile.clone()) through your migration runner beforehand.
    let store = PostgresStore::new(pool.clone(), profile);
    let manager = MemoryManager::builder(store)
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .build()
        .await?;
    let scope = ("user-42".to_owned(), "companion".to_owned());
    let evidence = manager
        .store()
        .accept(
            &scope,
            EvidenceSubmission::new("profile:42:v1", "The user prefers aisle seats.")?,
        )
        .await?;
    let ids = manager.ingest(&evidence).await?.memory_ids;
    manager.reconcile(&scope, &ids).await?;
    let results = manager
        .search(&scope, "What seating does the user prefer?")
        .await?;
    let context = ContextAssembler::compact().assemble(&results, ContextOptions::default())?;
    for result in &results {
        println!("{:.4}: {}", result.score, result.memory.content);
    }
    println!("\n{}", context.rendered);
    #[cfg(feature = "recall-postgres")]
    record_usage(pool, scope, &results, &context).await?;
    Ok(())
}

/// Explicitly records only claims selected for context; telemetry is not a search side effect.
#[cfg(feature = "recall-postgres")]
async fn record_usage(
    pool: mool::DbPool,
    scope: (String, String),
    results: &[evimora::SearchResult<MemoryId, EvidenceId>],
    context: &AssembledContext<MemoryId, EvidenceId>,
) -> Result<(), ExampleError> {
    let candidates = results
        .iter()
        .enumerate()
        .map(|(i, r)| evimora::RecallCandidate {
            memory_id: r.memory.id,
            rank: (i + 1) as u32,
        })
        .collect();
    let receipt = evimora::RecallReceipt::new(scope.clone(), candidates)?;
    let batch = RecallBatch::used(&receipt, context.selected_memory_ids.iter().copied())?;
    let store = RecallStore::builder(pool).build().await?;
    store
        .recorder(scope.0, scope.1)?
        .record_many(&[batch])
        .await?;
    Ok(())
}
