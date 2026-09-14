use super::*;

/// Acceptance remains invisible after rollback and reuses the original source after commit.
#[tokio::test]
#[ignore = "requires disposable dbharness PostgreSQL with pgvector"]
async fn acceptance_obeys_caller_transaction() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let db = mool::DbPool::from_pool(pool.clone());
    let scope = ("transaction-user".into(), "companion".into());
    let mut tx = db.begin().await.unwrap();
    store
        .accept_in(
            &mut tx,
            &scope,
            EvidenceSubmission::new("one", "Tea is warm.").unwrap(),
        )
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(store.get(&scope, "one").await.unwrap().is_none());
    let mut tx = db.begin().await.unwrap();
    let first = store
        .accept_in(
            &mut tx,
            &scope,
            EvidenceSubmission::new("one", "Tea is warm.").unwrap(),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        first.id,
        store
            .accept(
                &scope,
                EvidenceSubmission::new("one", "Tea is warm.").unwrap()
            )
            .await
            .unwrap()
            .id
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Both evidence and whole-scope removal roll back together with their derived claims.
#[tokio::test]
#[ignore = "requires disposable dbharness PostgreSQL with pgvector"]
async fn deletion_obeys_caller_transaction() {
    let (pool, schema) = test_database().await;
    let store = store(&pool);
    let db = mool::DbPool::from_pool(pool.clone());
    let scope = ("transaction-user".into(), "companion".into());
    let manager = MemoryManager::builder(store.clone())
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let source = store
        .accept(
            &scope,
            EvidenceSubmission::new("one", "Tea is warm.").unwrap(),
        )
        .await
        .unwrap();
    manager.ingest(&source).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    store.delete_in(&mut tx, &scope, "one").await.unwrap();
    tx.rollback().await.unwrap();
    assert!(!manager.search(&scope, "tea").await.unwrap().is_empty());
    let mut tx = db.begin().await.unwrap();
    store.delete_scope_in(&mut tx, &scope).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(store.get(&scope, "one").await.unwrap().is_some());
    store.delete_scope(&scope).await.unwrap();
    assert!(store.get(&scope, "one").await.unwrap().is_none());
    assert!(manager.search(&scope, "tea").await.unwrap().is_empty());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evimora_profile")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}
