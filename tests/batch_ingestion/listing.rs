use super::*;
use evimora::*;

/// A composite native cursor pages individual typed claims without queries or provider calls.
#[tokio::test]
async fn listing_is_scoped_bounded_and_provider_free() {
    let sources = [message(7, "first"), message(8, "second")];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(0,"a"),claim(0,"b"),claim(1,"c")]}),
    ]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
    memory.ingest_many(&sources).await.unwrap();
    let first = memory.list(&1, ListRequest::new().limit(2)).await.unwrap();
    assert_eq!(
        first
            .items
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        ["7:0", "7:1"]
    );
    assert_eq!(first.next_cursor, Some((7, 1)));
    // Removing the cursor's source does not invalidate an exclusive continuation.
    store.rows.lock().unwrap().remove(&7);
    let last = memory
        .list(
            &1,
            ListRequest::new()
                .limit(2)
                .after(first.next_cursor.unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(last.items[0].id, "8:0");
    assert_eq!(last.next_cursor, None);
    assert!(
        memory
            .list(&2, ListRequest::new())
            .await
            .unwrap()
            .items
            .is_empty()
    );
    let empty = memory
        .list(&1, ListRequest::new().after((8, 0)))
        .await
        .unwrap();
    assert!(empty.items.is_empty());
    assert!(empty.next_cursor.is_none());
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 1);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
}

/// Invalid limits fail before a store read, including overflow-sized bounds.
#[tokio::test]
async fn invalid_limits_do_not_read_storage() {
    let store = Store::new(&[]);
    let memory = manager(store.clone(), Extractor::new(vec![]), Embedder::default()).await;
    for limit in [0, 1_001, usize::MAX] {
        assert!(matches!(
            memory.list(&1, ListRequest::new().limit(limit)).await,
            Err(MemoryManagerError::Memory(MemoryError::InvalidPageSize))
        ));
    }
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
}

/// Descending native identity pagination remains provider-free and rejects unavailable time ordering.
#[tokio::test]
async fn descending_and_unsupported_sorts() {
    let sources = [message(7, "a"), message(8, "b")];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(0,"a"),claim(0,"b"),claim(1,"c")]}),
    ]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
    memory.ingest_many(&sources).await.unwrap();
    let first = memory
        .list(&1, ListRequest::new().sort(MemorySort::IdDesc).limit(1))
        .await
        .unwrap();
    assert_eq!(first.items[0].id, "8:0");
    store.rows.lock().unwrap().remove(&8);
    let next = memory
        .list(
            &1,
            ListRequest::new()
                .sort(MemorySort::IdDesc)
                .after(first.next_cursor.unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(
        next.items.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["7:1", "7:0"]
    );
    assert!(next.next_cursor.is_none());
    for sort in [MemorySort::CreatedAtAsc, MemorySort::CreatedAtDesc] {
        assert!(
            memory
                .list(&1, ListRequest::new().sort(sort))
                .await
                .is_err()
        );
    }
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 1);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
}
