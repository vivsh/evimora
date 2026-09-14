use super::*;
use evimora::*;

struct DeletingEmbedder(Store);
#[async_trait::async_trait]
impl EmbeddingProvider for DeletingEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        Embedder::default().profile()
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.0.rows.lock().unwrap().remove(&1);
        Embedder::default().embed(texts).await
    }
}

/// A changed/deleted context snapshot rejects the whole publication after successful extraction.
#[tokio::test]
async fn deleted_context_prevents_publication() {
    let sources = [message(1, "context"), message(2, "owner")];
    let store = Store::new(&sources);
    store.publish(&sources[..1], &[]).await.unwrap();
    let memory = MemoryManager::builder(store.clone())
        .memory_extractor(Extractor::new(vec![
            json!({"memories":[claim(1,"resolved fact")],"summary":"summary"}),
        ]))
        .embedding_provider(DeletingEmbedder(store.clone()))
        .build()
        .await
        .unwrap();
    assert!(matches!(
        memory.ingest_many(&sources).summary(64).await,
        Err(MemoryManagerError::Store(_))
    ));
    assert_eq!(store.load_ingestions(&sources[1..]).await.unwrap(), [None]);
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
}

/// Even cached and summary-only calls reject stale supplied snapshots before invoking extraction.
#[tokio::test]
async fn changed_context_rejected_before_provider() {
    let sources = [message(1, "context"), message(2, "owner")];
    let store = Store::new(&sources);
    store.publish(&sources, &[]).await.unwrap();
    store.rows.lock().unwrap().get_mut(&1).unwrap().0.text = "changed".into();
    let extractor = Extractor::new(vec![]);
    let memory = manager(store, extractor.clone(), Embedder::default()).await;
    assert!(memory.ingest_many(&sources).await.is_err());
    assert!(memory.ingest_many(&sources).summary(64).await.is_err());
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 0);
}
