use super::fixtures::*;
use crate::MemoryManager;
use std::{
    collections::BTreeMap,
    fmt::Debug,
    sync::{Arc, Mutex},
};

/// Exercises original application evidence and native keys through publication and search.
async fn roundtrip<Id: Clone + Ord + Debug + std::fmt::Display + Send + Sync + 'static>(id: Id) {
    let rows = Arc::new(Mutex::new(BTreeMap::new()));
    let manager = MemoryManager::builder(ChatStore { rows: rows.clone() })
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .expect("valid configuration");
    let message = Message {
        id: id.clone(),
        content: "Vivek prefers local embeddings.".into(),
    };
    let first = manager
        .ingest(&message)
        .await
        .expect("published")
        .memory_ids;
    assert_eq!(first, vec![id.clone()]);
    assert_eq!(
        manager.ingest(&message).await.expect("retry").memory_ids,
        first
    );
    let results = manager.search(&id, "preference").await.expect("search");
    let page = manager
        .list(&id, crate::ListRequest::new().limit(1))
        .await
        .expect("list");
    assert_eq!(page.items[0].id, id);
    assert_eq!(page.items[0].evidence_id, message.id);
    assert!(page.next_cursor.is_none());
    assert!(
        manager
            .list(&id, crate::ListRequest::new().after(id.clone()))
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(results[0].memory.id, id);
    assert_eq!(results[0].memory.evidence_id, message.id);
    let context = crate::context::ContextAssembler::compact()
        .assemble(&results, crate::context::ContextOptions::default())
        .expect("context");
    assert_eq!(context.selected_memory_ids, first);
    assert_eq!(rows.lock().expect("fixture lock").len(), 1);
}

/// Verifies signed integer primary keys remain integers throughout the public API.
#[tokio::test]
async fn integer_keys() {
    roundtrip(-42_i64).await;
}

/// Verifies owned string keys need neither UUID conversion nor Copy semantics.
#[tokio::test]
async fn string_keys() {
    roundtrip("message:hello".to_owned()).await;
}

/// Verifies native UUID keys can coexist with integer and string stores.
#[tokio::test]
async fn uuid_keys() {
    roundtrip(uuid::Uuid::now_v7()).await;
}

/// Verifies an empty extraction still reaches publication for durable completion recording.
#[tokio::test]
async fn empty_extraction_is_published() {
    let rows = Arc::new(Mutex::new(BTreeMap::new()));
    let manager = MemoryManager::builder(ChatStore { rows: rows.clone() })
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .build()
        .await
        .expect("configuration");
    assert!(
        manager
            .ingest(&Message {
                id: 5_i64,
                content: "empty".into()
            })
            .await
            .expect("published")
            .memory_ids
            .is_empty()
    );
    assert!(rows.lock().expect("fixture lock").contains_key(&5));
}
