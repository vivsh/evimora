use super::*;
use evimora::postgres::{EvidenceSubmission, PostgresStore, PostgresStoreError};
use evimora::{MemoryStore, ReconciliationStore};

pub(super) fn store(pool: &sqlx::PgPool) -> PostgresStore {
    PostgresStore::new(
        mool::DbPool::from_pool(pool.clone()),
        MemoryProfile::new(
            "live-embedding",
            "v1",
            3,
            "claim-text-v1",
            "live-extractor-v1",
            "live-reconciler-v1",
        ),
    )
}

pub(super) async fn accept(
    store: &PostgresStore,
    scope: &(String, String),
    key: &str,
    text: &str,
) -> StoredEvidence {
    store
        .accept(scope, EvidenceSubmission::new(key, text).unwrap())
        .await
        .unwrap()
}

/// The new core publishes idempotently and replaces classifications, including empty output.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn publish_search_and_reconcile() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("chat-user".into(), "companion".into());
    let manager = evimora::MemoryManager::builder(store.clone())
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .reconciler(ConflictReconciler)
        .build()
        .await
        .unwrap();
    let first = accept(&store, &scope, "one", "I prefer hot tea.").await;
    let first_ids = manager.ingest(&first).await.unwrap().memory_ids;
    assert_eq!(first_ids, manager.ingest(&first).await.unwrap().memory_ids);
    let second = accept(&store, &scope, "two", "I prefer cold tea.").await;
    let second_ids = manager.ingest(&second).await.unwrap().memory_ids;
    manager.reconcile(&scope, &second_ids).await.unwrap();
    let found = manager.search(&scope, "tea").await.unwrap();
    assert_eq!(found.len(), 2);
    assert!(found.iter().all(|r| r.conflicts.len() == 1));
    assert!(
        manager
            .search(&("other".into(), "companion".into()), "tea")
            .await
            .unwrap()
            .is_empty()
    );
    let clearing = evimora::MemoryManager::builder(store.clone())
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .build()
        .await
        .unwrap();
    clearing.reconcile(&scope, &second_ids).await.unwrap();
    assert!(
        clearing
            .search(&scope, "tea")
            .await
            .unwrap()
            .iter()
            .all(|r| r.conflicts.is_empty())
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// A concurrent publication invalidates a reconciliation snapshot without partial relation writes.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn stale_snapshot_is_rejected() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let manager = evimora::MemoryManager::builder(store.clone())
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let first = accept(&store, &scope, "one", "Tea is hot.").await;
    let ids = manager.ingest(&first).await.unwrap().memory_ids;
    let snapshot = store
        .load_reconciliation(&scope, &ids, &MemoryLimits::default())
        .await
        .unwrap();
    let second = accept(&store, &scope, "two", "Coffee is warm.").await;
    manager.ingest(&second).await.unwrap();
    let result = store
        .publish_reconciliation(&scope, &snapshot, &[], "live-reconciler-v1")
        .await;
    assert!(matches!(
        result,
        Err(PostgresStoreError::ScopeRevisionChanged)
    ));
    assert!(
        store
            .load_reconciliation(
                &("foreign".into(), "agent".into()),
                &ids,
                &MemoryLimits::default()
            )
            .await
            .is_err()
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Invalidation while an extractor is running prevents its later publication.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn stale_source_cannot_publish() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let source = accept(&store, &scope, "one", "Tea is hot.").await;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let manager = evimora::MemoryManager::builder(store.clone())
        .memory_extractor(BlockingExtractor {
            calls: Arc::new(AtomicUsize::new(0)),
            started: started.clone(),
            release: release.clone(),
        })
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let task = tokio::spawn(async move { manager.ingest(&source).await });
    started.notified().await;
    store.mark_stale(&scope, "one").await.unwrap();
    release.notify_one();
    assert!(matches!(
        task.await.unwrap(),
        Err(evimora::MemoryManagerError::Store(
            PostgresStoreError::EvidenceStale
        ))
    ));
    let count: (i64,) = sqlx::query_as("SELECT count(*) FROM evimora_memories")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count.0, 0);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// A zero-claim publication is a durable completed source, and retries cannot add late claims.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn empty_publication_is_idempotent() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let source = accept(&store, &scope, "one", "Hello!").await;
    assert!(
        store
            .publish(std::slice::from_ref(&source), &[])
            .await
            .unwrap()[0]
            .is_empty()
    );
    let manager = evimora::MemoryManager::builder(store.clone())
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    assert!(manager.ingest(&source).await.unwrap().memory_ids.is_empty());
    let state: (bool,) = sqlx::query_as("SELECT processed_at IS NOT NULL FROM evimora_evidence")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(state.0);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Competing publication calls commit one complete batch and return identical native IDs.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn concurrent_publication_is_idempotent() {
    let (pool, schema) = test_database().await;
    let manager = evimora::MemoryManager::builder(store(&pool))
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let scope = ("user".into(), "agent".into());
    let source = accept(manager.store(), &scope, "one", "Tea is hot.").await;
    let (left, right) = tokio::join!(manager.ingest(&source), manager.ingest(&source));
    assert_eq!(left.unwrap(), right.unwrap());
    let count: (i64,) = sqlx::query_as("SELECT count(*) FROM evimora_memories")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count.0, 1);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Deletion and mutation of accepted source snapshots cannot publish replacement claims.
#[tokio::test]
#[ignore = "requires dbharness PostgreSQL with vector extension"]
async fn deleted_and_changed_sources_are_rejected() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let scope = ("user".into(), "agent".into());
    let source = accept(&store, &scope, "one", "Tea is hot.").await;
    let mut changed = source.clone();
    changed.content = "Coffee is cold.".into();
    assert!(matches!(
        store.publish(std::slice::from_ref(&changed), &[]).await,
        Err(PostgresStoreError::EvidenceKeyConflict)
    ));
    assert!(
        store
            .accept(
                &scope,
                EvidenceSubmission::new("one", "Coffee is cold.").unwrap()
            )
            .await
            .is_err()
    );
    store.delete(&scope, "one").await.unwrap();
    assert!(matches!(
        store.publish(std::slice::from_ref(&source), &[]).await,
        Err(PostgresStoreError::EvidenceNotFound)
    ));
    assert!(store.get(&scope, "one").await.unwrap().is_none());
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}
