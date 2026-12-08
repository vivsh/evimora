use super::fixtures::*;
use evimora::*;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, atomic::Ordering};

#[derive(Clone, Default)]
struct RecordingExtractor(Arc<Mutex<Vec<Value>>>);
#[async_trait::async_trait]
impl MemoryExtractor for RecordingExtractor {
    fn revision(&self) -> &str {
        "request-parity"
    }
    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        self.0.lock().unwrap().push(json!({
            "evidence":request.evidences.iter().map(|e| json!({"content":e.content,"at":e.observed_at})).collect::<Vec<_>>(),
            "indices":request.extract_indices,"previous":request.previous_summary,"summary_limit":request.summary_max_bytes,
            "schema":request.schema(),"max_memories":request.max_memories,"target":request.memory_token_target,
        }));
        Ok(Extraction {
            memories: request
                .extract_indices
                .iter()
                .filter(|&&i| request.evidences[i].content != "zero")
                .map(|&i| serde_json::from_value(claim(i, request.evidences[i].content)).unwrap())
                .collect(),
            summary: request
                .summary_max_bytes
                .map(|_| "Summary from all context".into()),
        })
    }
}

/// Both preview modes and live ingestion construct identical requests at equivalent completion state.
#[tokio::test]
async fn request_parity_including_zero_claim_completion() {
    let sources = [message(1, "old"), message(2, "zero"), message(3, "new")];
    let store = Store::new(&sources);
    let extractor = RecordingExtractor::default();
    let embedder = Embedder::default();
    let full = MemoryManager::builder(store.clone())
        .memory_extractor(extractor.clone())
        .embedding_provider(embedder.clone())
        .build()
        .await
        .unwrap();
    full.ingest_many(&sources[..2]).await.unwrap();
    let light = MemoryManager::builder(store.clone())
        .memory_extractor(extractor.clone())
        .build_preview()
        .await
        .unwrap();
    extractor.0.lock().unwrap().clear();
    let previous = Some("  Previous summary, unchanged.  ");
    let accepted = light
        .ingest_many(&sources)
        .summary(100)
        .previous_summary(previous)
        .preview_unprocessed()
        .await
        .unwrap();
    let submitted = light
        .preview_sources(&1, &sources)
        .summary(100)
        .previous_summary(previous)
        .await
        .unwrap();
    assert_eq!(accepted, submitted);
    assert_eq!(submitted.memories.len(), 1);
    assert_eq!(submitted.memories[0].evidence_index, 2);
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    full.ingest_many(&sources)
        .summary(100)
        .previous_summary(previous)
        .await
        .unwrap();
    let requests = extractor.0.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1], requests[2]);
    assert_eq!(requests[0]["indices"], json!([2]));
    assert_eq!(requests[0]["previous"], json!(previous));
}

/// All completed sources remain summary context, but no-summary previews skip extraction entirely.
#[tokio::test]
async fn completed_batches_summary_and_fresh_preview() {
    let sources = [message(1, "old"), message(2, "zero")];
    let store = Store::new(&sources);
    let extractor = RecordingExtractor::default();
    let full = MemoryManager::builder(store.clone())
        .memory_extractor(extractor.clone())
        .embedding_provider(Embedder::default())
        .build()
        .await
        .unwrap();
    full.ingest_many(&sources).await.unwrap();
    extractor.0.lock().unwrap().clear();
    let output = full
        .ingest_many(&sources)
        .preview_unprocessed()
        .await
        .unwrap();
    assert!(output.memories.is_empty() && output.summary.is_none());
    assert!(
        full.preview_sources(&1, &sources)
            .await
            .unwrap()
            .memories
            .is_empty()
    );
    assert!(extractor.0.lock().unwrap().is_empty());
    let output = full
        .preview_sources(&1, &sources)
        .summary(100)
        .await
        .unwrap();
    assert!(output.memories.is_empty());
    assert!(output.summary.is_some());
    assert_eq!(extractor.0.lock().unwrap()[0]["indices"], json!([]));
    assert_eq!(
        extractor.0.lock().unwrap()[0]["evidence"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let reads = store.reads.load(Ordering::SeqCst);
    full.ingest_many(&sources).preview().await.unwrap();
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    assert_eq!(extractor.0.lock().unwrap()[1]["indices"], json!([0, 1]));
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
}

/// Lightweight initialization and accidental full operations never invoke an embedding provider or storage writes.
#[tokio::test]
async fn lightweight_manager_fails_full_operations_before_io() {
    let store = Store::new(&[]);
    let extractor = RecordingExtractor::default();
    assert!(
        MemoryManager::builder(store.clone())
            .memory_extractor(extractor.clone())
            .build()
            .await
            .is_err()
    );
    let light = MemoryManager::builder(store.clone())
        .memory_extractor(extractor.clone())
        .build_preview()
        .await
        .unwrap();
    assert!(light.ingest(&message(1, "new")).await.is_err());
    assert!(light.search(&1, "query").await.is_err());
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    assert!(extractor.0.lock().unwrap().is_empty());
    let result = light
        .preview_sources(&1, &[message(1, "unaccepted")])
        .summary(100)
        .await
        .unwrap();
    assert_eq!(result.memories[0].content, "unaccepted");
    assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    assert!(store.rows.lock().unwrap().is_empty());
    assert!(
        MemoryManager::builder(store)
            .memory_extractor(extractor)
            .embedding_provider(ForbiddenEmbedder)
            .build_preview()
            .await
            .is_err()
    );
}

struct ForbiddenEmbedder;
#[async_trait::async_trait]
impl EmbeddingProvider for ForbiddenEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        panic!("preview initialization must not inspect embeddings")
    }
    async fn embed(&self, _: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        panic!("preview must not embed")
    }
}
