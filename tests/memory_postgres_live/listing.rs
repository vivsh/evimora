use super::*;
use evimora::postgres::MemoryCursor;
use evimora::{ListRequest, MemorySort, MemoryStore};

/// Live UUID keysets preserve scopes, strict bounds, hidden claims, staleness and deleted cursors.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn scoped_inventory_lifecycle() {
    let (pool, schema) = test_database().await;
    let manager = inventory_manager(&pool).await;
    let scope = ("inventory".into(), "agent".into());
    let ids = seed_inventory(&manager, &scope).await;
    execute_sql(
        &pool,
        "UPDATE evimora_memories SET current_for_retrieval = FALSE",
    )
    .await;
    let first = manager
        .list(&scope, ListRequest::new().limit(1))
        .await
        .unwrap();
    assert_eq!(first.items[0].id, ids[0]);
    assert_eq!(first.next_cursor, Some(MemoryCursor::Id(ids[0])));
    let all = manager
        .list(&scope, ListRequest::new().limit(3))
        .await
        .unwrap();
    assert_eq!(all.items.iter().map(|m| m.id).collect::<Vec<_>>(), ids);
    assert_eq!(all.next_cursor, None);
    manager.store().delete(&scope, "a").await.unwrap();
    manager.store().mark_stale(&scope, "b").await.unwrap();
    let live = manager
        .list(&scope, ListRequest::new().after(first.next_cursor.unwrap()))
        .await
        .unwrap();
    assert_eq!(
        live.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        [ids[2]]
    );
    let retained = manager
        .list(
            &scope,
            ListRequest::new()
                .after(first.next_cursor.unwrap())
                .include_stale(true),
        )
        .await
        .unwrap();
    assert_eq!(retained.items.len(), 2);
    assert!(retained.items[0].stale);
    assert_invalid_limit(&manager, &scope).await;
    assert_listing_index(&pool, ids[0]).await;
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Direct store calls enforce the page bound without relying on manager validation.
async fn assert_invalid_limit(manager: &MemoryManager<PostgresStore>, scope: &(String, String)) {
    assert!(
        manager
            .store()
            .list(scope, &ListRequest::new().limit(0))
            .await
            .is_err()
    );
}

/// Builds the fixture manager without the extractor's intentional first-call failure.
async fn inventory_manager(pool: &db::DbPool) -> MemoryManager<PostgresStore> {
    MemoryManager::builder(store(pool))
        .memory_extractor(FlakyExtractor {
            calls: Arc::new(AtomicUsize::new(1)),
        })
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .build()
        .await
        .unwrap()
}

/// Seeds three ordered claims and a distractor in each foreign scope dimension.
async fn seed_inventory(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
) -> Vec<MemoryId> {
    let mut ids = Vec::new();
    for key in ["a", "b", "c"] {
        ids.extend(publish(manager, scope, key, "claim").await);
    }
    publish(manager, &("foreign".into(), "agent".into()), "x", "foreign").await;
    publish(
        manager,
        &("inventory".into(), "foreign".into()),
        "x",
        "foreign",
    )
    .await;
    ids
}

/// The existing composite scope/ID index supplies bounded inventory ordering without a schema change.
async fn assert_listing_index(pool: &db::DbPool, cursor: MemoryId) {
    let mut transaction = pool.begin().await.unwrap();
    db::query("SET LOCAL enable_seqscan = off")
        .execute(&mut transaction)
        .await
        .unwrap();
    let plan: serde_json::Value = db::query(
        "EXPLAIN (FORMAT JSON) SELECT * FROM evimora_memories WHERE user_key = 'inventory' \
         AND agent_key = 'agent' AND id > :cursor ORDER BY id ASC LIMIT 51",
    )
    .bind("cursor", cursor.as_uuid())
    .scalar(&mut transaction)
    .await
    .unwrap();
    assert!(
        plan.to_string().contains("evimora_memories_scope_id_key"),
        "{plan}"
    );
    transaction.rollback().await.unwrap();
}

/// Source staleness is enforced even if a retained claim's materialized flag is inconsistent.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn source_staleness_is_checked_independently() {
    let (pool, schema) = test_database().await;
    let manager = MemoryManager::builder(store(&pool))
        .memory_extractor(FlakyExtractor {
            calls: Arc::new(AtomicUsize::new(1)),
        })
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .build()
        .await
        .unwrap();
    let scope = ("inventory".into(), "agent".into());
    publish(&manager, &scope, "a", "claim").await;
    execute_sql(&pool, "UPDATE evimora_evidence SET stale = TRUE").await;
    assert!(
        manager
            .list(&scope, ListRequest::new())
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(
        manager
            .list(&scope, ListRequest::new().include_stale(true))
            .await
            .unwrap()
            .items
            .len(),
        1
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Every sort pages through tied timestamps, then resumes after deletion without losing scope isolation.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn sorted_inventory_keysets() {
    for sort in [
        MemorySort::IdAsc,
        MemorySort::IdDesc,
        MemorySort::CreatedAtAsc,
        MemorySort::CreatedAtDesc,
    ] {
        exercise_sorted_inventory(sort).await;
    }
}

/// Deliberately makes creation time disagree with UUID order and creates a timestamp tie.
async fn set_creation_times(pool: &db::DbPool, ids: &[MemoryId]) {
    for (index, id) in ids.iter().enumerate() {
        let time = timestamp(if index == 0 {
            "2026-01-01T00:00:00Z"
        } else {
            "2025-01-01T00:00:00Z"
        });
        db::query("UPDATE evimora_memories SET created_at = :created_at WHERE id = :id")
            .bind("created_at", time)
            .bind("id", id.as_uuid())
            .execute(&mut pool.clone())
            .await
            .unwrap();
    }
}

/// Walks one-item pages and uses only returned cursors; each final page must have no continuation.
async fn walk_sorted(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
    sort: MemorySort,
) -> Vec<MemoryId> {
    let mut result = Vec::new();
    let mut cursor = None;
    for _ in 0..4 {
        let mut request = ListRequest::new().sort(sort).limit(1);
        request.after = cursor;
        let page = manager.list(scope, request).await.unwrap();
        result.extend(page.items.iter().map(|m| m.id));
        cursor = page.next_cursor;
        if cursor.is_none() {
            return result;
        }
    }
    panic!("cursor traversal did not terminate");
}

/// Exercises full traversal, cursor-row deletion and source staleness independently for one order.
async fn exercise_sorted_inventory(sort: MemorySort) {
    let (pool, schema) = test_database().await;
    let manager = inventory_manager(&pool).await;
    let scope = ("inventory".into(), "agent".into());
    let ids = seed_inventory(&manager, &scope).await;
    set_creation_times(&pool, &ids).await;
    let expected = match sort {
        MemorySort::IdAsc => vec![ids[0], ids[1], ids[2]],
        MemorySort::IdDesc => vec![ids[2], ids[1], ids[0]],
        MemorySort::CreatedAtAsc => vec![ids[1], ids[2], ids[0]],
        MemorySort::CreatedAtDesc => vec![ids[0], ids[2], ids[1]],
    };
    assert_eq!(walk_sorted(&manager, &scope, sort).await, expected);
    let first = manager
        .list(&scope, ListRequest::new().sort(sort).limit(1))
        .await
        .unwrap();
    let key = ["a", "b", "c"][ids.iter().position(|id| *id == expected[0]).unwrap()];
    manager.store().delete(&scope, key).await.unwrap();
    let request = ListRequest::new()
        .sort(sort)
        .after(first.next_cursor.unwrap());
    let rest = manager.list(&scope, request.clone()).await.unwrap();
    assert_eq!(
        rest.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        expected[1..]
    );
    assert_stale_sort(&manager, &scope, &ids, &expected, request).await;
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Both claim and source staleness apply without changing the sort or continuation position.
async fn assert_stale_sort(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
    ids: &[MemoryId],
    expected: &[MemoryId],
    request: ListRequest<MemoryCursor>,
) {
    let key = ["a", "b", "c"][ids.iter().position(|id| *id == expected[1]).unwrap()];
    manager.store().mark_stale(scope, key).await.unwrap();
    let live = manager.list(scope, request.clone()).await.unwrap();
    assert_eq!(
        live.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        expected[2..]
    );
    let retained = manager
        .list(scope, request.include_stale(true))
        .await
        .unwrap();
    assert_eq!(
        retained.items.iter().map(|m| m.id).collect::<Vec<_>>(),
        expected[1..]
    );
}
