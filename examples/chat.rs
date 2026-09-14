//! Application-owned chat storage with i64 sources, UUID scopes and String claim IDs.
//! Uses deterministic fixture providers, not an LLM or semantic embedding model.

#[path = "chat/providers.rs"]
mod providers;
#[path = "chat/store.rs"]
mod store;

use evimora::context::{ContextAssembler, ContextOptions};
use evimora::{MemoryManager, SearchRequest, SearchWeights};
use store::{ChatStore, Message, StoreError};

#[derive(Debug, thiserror::Error)]
enum DemoError {
    #[error(transparent)]
    Memory(#[from] evimora::MemoryManagerError<StoreError>),
    #[error(transparent)]
    Input(#[from] evimora::MemoryError),
    #[error(transparent)]
    Context(#[from] evimora::context::ContextError),
}

/// Runs the native-key contract without PostgreSQL, an evidence table or downloaded models.
#[tokio::main]
async fn main() -> Result<(), DemoError> {
    let message = Message::new(
        -42,
        uuid::Uuid::now_v7(),
        "Vivek prefers aisle seats. Vivek enjoys tea.",
    );
    let memory = MemoryManager::builder(ChatStore::new(vec![message.clone()]))
        .memory_extractor(providers::SentenceExtractor)
        .embedding_provider(providers::FixtureEmbedder)
        .build()
        .await?;
    let ids: Vec<String> = memory.ingest(&message).await?.memory_ids;
    println!("Source ID (i64): {}", message.id);
    println!("Scope type: UUID; claim type: String");
    println!("Published: {ids:?}");
    println!(
        "Retry reused IDs: {}",
        memory.ingest(&message).await?.memory_ids == ids
    );
    let mut request = SearchRequest::new("aisle")?;
    request.weights = SearchWeights {
        lexical: 1.0,
        vector: 0.0,
        entity: 0.0,
        temporal: 0.0,
    };
    let found = memory
        .search_with(&message.conversation_id, request)
        .await?;
    let context = ContextAssembler::compact().assemble(&found, ContextOptions::default())?;
    println!("Selected native IDs: {:?}", context.selected_memory_ids);
    println!("{}", context.rendered);
    Ok(())
}
