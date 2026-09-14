#[path = "../examples/chat/providers.rs"]
mod providers;
#[path = "../examples/chat/store.rs"]
mod store;

use evimora::*;
use store::{ChatStore, Message, StoreError};

async fn manager(source: Message) -> MemoryManager<ChatStore> {
    MemoryManager::builder(ChatStore::new(vec![source]))
        .memory_extractor(providers::SentenceExtractor)
        .embedding_provider(providers::FixtureEmbedder)
        .build()
        .await
        .expect("fixture configuration")
}

fn lexical_query() -> SearchRequest {
    let mut request = SearchRequest::new("tea").expect("query");
    request.weights = SearchWeights {
        lexical: 1.0,
        vector: 0.0,
        entity: 0.0,
        temporal: 0.0,
    };
    request
}

/// The original application message supports mixed native keys without an Evimora evidence row.
#[tokio::test]
async fn mixed_native_keys_roundtrip() {
    let message = Message::new(
        -42,
        uuid::Uuid::now_v7(),
        "Vivek likes tea. Vivek prefers aisle seats.",
    );
    let memory = manager(message.clone()).await;
    let ids = memory
        .ingest(&message)
        .await
        .expect("publication")
        .memory_ids;
    assert_eq!(ids, ["claim:-42:0", "claim:-42:1"]);
    assert_eq!(
        memory.ingest(&message).await.expect("retry").memory_ids,
        ids
    );
    let found = memory
        .search_with(&message.conversation_id, lexical_query())
        .await
        .expect("search");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].memory.evidence_id, -42_i64);
    let context = context::ContextAssembler::compact()
        .assemble(&found, context::ContextOptions::default())
        .expect("context");
    assert_eq!(context.selected_memory_ids, ["claim:-42:0"]);
    assert!(
        memory
            .search_with(&uuid::Uuid::now_v7(), lexical_query())
            .await
            .expect("scope")
            .is_empty()
    );
}

/// Source content changes are rejected instead of attaching extracted claims to another revision.
#[tokio::test]
async fn obsolete_application_message_is_rejected() {
    let source = Message::new(42, uuid::Uuid::now_v7(), "Original message.");
    let changed = Message::new(42, source.conversation_id, "Changed message.");
    let memory = manager(source).await;
    assert!(matches!(
        memory.ingest(&changed).await,
        Err(MemoryManagerError::Store(StoreError::ObsoleteSource))
    ));
}

/// A successful empty commit is remembered even when a later extraction finds a claim.
#[tokio::test]
async fn empty_completion_survives_different_retry_output() {
    let source = Message::new(42, uuid::Uuid::now_v7(), "Hello.");
    let store = ChatStore::new(vec![source.clone()]);
    assert!(
        store
            .publish(std::slice::from_ref(&source), &[])
            .await
            .expect("empty publication")[0]
            .is_empty()
    );
    let memory = MemoryManager::builder(store)
        .memory_extractor(providers::SentenceExtractor)
        .embedding_provider(providers::FixtureEmbedder)
        .build()
        .await
        .expect("configuration");
    assert!(
        memory
            .ingest(&source)
            .await
            .expect("retry")
            .memory_ids
            .is_empty()
    );
}

/// A narrow fixture store explicitly refuses semantic search instead of pretending to support it.
#[tokio::test]
async fn unsupported_search_is_not_silently_weakened() {
    let source = Message::new(42, uuid::Uuid::now_v7(), "Hello.");
    let memory = manager(source.clone()).await;
    assert!(matches!(
        memory.search(&source.conversation_id, "hello").await,
        Err(MemoryManagerError::Store(StoreError::Unsupported))
    ));
}
