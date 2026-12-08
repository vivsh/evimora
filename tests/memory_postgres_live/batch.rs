use super::storage_traits::{accept, store};
use super::*;
use evimora::postgres::PostgresStoreError;
use evimora::{Extraction, MemoryStore};

struct Extractor {
    text: &'static str,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

#[async_trait]
impl MemoryExtractor for Extractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }

    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        if let Some((started, release)) = &self.gate {
            started.notify_one();
            release.notified().await;
        }
        let memories = request.extract_indices.iter().rev()
            .filter(|&&index| request.evidences[index].content != "context")
            .map(|&index| serde_json::json!({"evidence_index":index,"content":self.text,"kind":"fact"}))
            .collect::<Vec<_>>();
        let output = serde_json::json!({"memories":memories,
            "summary":request.summary_max_bytes.map(|_| "A caller-owned summary.")});
        request
            .decode(&output.to_string())
            .map_err(|e| ProviderError::new("decode", e.to_string(), false))
    }
}

/// Builds a native PostgreSQL manager with deterministic extraction and optional concurrency gates.
async fn manager(
    store: PostgresStore,
    text: &'static str,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
) -> MemoryManager<PostgresStore> {
    MemoryManager::builder(store)
        .memory_extractor(Extractor { text, gate })
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap()
}

/// Summaries are transient, zero-claim context completes, and deletion follows only the claim owner.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn contextual_batch_roundtrip_and_owner_deletion() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let sources = [
        accept(&store, &scope, "q", "context").await,
        accept(&store, &scope, "a", "Pune").await,
    ];
    let memory = manager(store.clone(), "The user's sister lives in Pune.", None).await;
    let result = memory.ingest_many(&sources).summary(64).await.unwrap();
    assert_eq!(result.memory_ids.len(), 1);
    assert_eq!(result.summary.as_deref(), Some("A caller-owned summary."));
    assert_eq!(
        store.load_ingestions(&sources).await.unwrap()[0],
        Some(vec![])
    );
    let retry = memory.ingest_many(&sources).summary(64).await.unwrap();
    assert_eq!(retry.memory_ids, result.memory_ids);
    let found = memory.search(&scope, "Pune").await.unwrap();
    assert_eq!(found[0].memory.evidence_id, sources[1].id);
    store.delete(&scope, "q").await.unwrap();
    assert_eq!(memory.search(&scope, "Pune").await.unwrap().len(), 1);
    assert!(memory.ingest_many(&sources).await.is_err());
    store.delete(&scope, "a").await.unwrap();
    assert!(memory.search(&scope, "Pune").await.unwrap().is_empty());
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Deleting a context-only source during provider work prevents every new owner from completing.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn deleted_context_aborts_batch() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let sources = [
        accept(&store, &scope, "q", "context").await,
        accept(&store, &scope, "a", "Pune").await,
    ];
    store.publish(&sources[..1], &[]).await.unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let memory = manager(
        store.clone(),
        "Pune fact",
        Some((started.clone(), release.clone())),
    )
    .await;
    let inputs = sources.clone();
    let task = tokio::spawn(async move { memory.ingest_many(&inputs).summary(64).await });
    started.notified().await;
    store.delete(&scope, "q").await.unwrap();
    release.notify_one();
    assert!(matches!(
        task.await.unwrap(),
        Err(evimora::MemoryManagerError::Store(
            PostgresStoreError::EvidenceNotFound
        ))
    ));
    assert_eq!(store.load_ingestions(&sources[1..]).await.unwrap(), [None]);
    let count: (i64,) = db::query("SELECT count(*) FROM evimora_memories")
        .one(&mut pool.clone())
        .await
        .unwrap();
    assert_eq!(count.0, 0);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Oppositely ordered overlapping batches preserve first-commit winners without lock inversion.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn overlapping_batches_first_commit_wins() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let sources = [
        accept(&store, &scope, "a", "a").await,
        accept(&store, &scope, "b", "b").await,
        accept(&store, &scope, "c", "c").await,
    ];
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let late = manager(
        store.clone(),
        "late",
        Some((started.clone(), release.clone())),
    )
    .await;
    let inputs = [sources[2].clone(), sources[1].clone(), sources[0].clone()];
    let task = tokio::spawn(async move { late.ingest_many(&inputs).await });
    started.notified().await;
    let early = manager(store.clone(), "early", None).await;
    let committed = early.ingest_many(&sources[..2]).await.unwrap();
    release.notify_one();
    let retry = tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        &retry.memory_ids[1..],
        &[committed.memory_ids[1], committed.memory_ids[0]]
    );
    let rows: Vec<(String, String, i32)> = db::query("SELECT e.evidence_key,m.text,m.position FROM evimora_memories m JOIN evimora_evidence e ON e.id=m.evidence_id ORDER BY e.evidence_key").all(&mut pool.clone()).await.unwrap();
    assert_eq!(
        rows,
        [
            ("a".into(), "early".into(), 0),
            ("b".into(), "early".into(), 0),
            ("c".into(), "late".into(), 0)
        ]
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// A database error on a later owner rolls back earlier inserts and zero-claim completions.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn second_owner_failure_rolls_back_batch() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let sources = [
        accept(&store, &scope, "a", "a").await,
        accept(&store, &scope, "b", "b").await,
    ];
    let claim = |index, vector| evimora::PreparedMemory {
        claim: ExtractedMemory {
            evidence_index: index,
            content: "fact".to_owned(),
            entities: Some(vec![]),
            kind: MemoryKind::Fact,
            temporal: TemporalMetadata::default(),
            metadata: serde_json::json!({}),
        },
        text: "fact".into(),
        embedding: Embedding::new(vector).unwrap(),
    };
    for claims in [
        vec![claim(0, vec![1.0, 0.0, 0.0]), claim(1, vec![1.0])],
        vec![claim(1, vec![1.0])],
    ] {
        assert!(store.publish(&sources, &claims).await.is_err());
        assert_eq!(store.load_ingestions(&sources).await.unwrap(), [None, None]);
        let count: (i64,) = db::query("SELECT count(*) FROM evimora_memories")
            .one(&mut pool.clone())
            .await
            .unwrap();
        assert_eq!(count.0, 0);
    }
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}
