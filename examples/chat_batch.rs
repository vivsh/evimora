//! Contextual extraction with caller-owned history summaries; no model or database required.
#[path = "chat/conversation.rs"]
mod conversation;
#[path = "chat/providers.rs"]
#[allow(dead_code)] // Shared fixtures also serve the single-message example.
mod providers;
#[path = "chat/store.rs"]
mod store;

use conversation::{ANSWER, ConversationExtractor, QUESTION};
use evimora::*;
use store::{ChatStore, Message, StoreError};

#[derive(Debug, thiserror::Error)]
enum DemoError {
    #[error(transparent)]
    Memory(#[from] MemoryManagerError<StoreError>),
    #[error(transparent)]
    Input(#[from] MemoryError),
    #[error(transparent)]
    Context(#[from] context::ContextError),
}

/// Extracts one owned claim using two messages, then returns the summary to application code.
#[tokio::main]
async fn main() -> Result<(), DemoError> {
    let scope = uuid::Uuid::now_v7();
    let messages = [
        Message::new(7, scope, QUESTION),
        Message::new(8, scope, ANSWER),
    ];
    let memory = MemoryManager::builder(ChatStore::new(messages.to_vec()))
        .memory_extractor(ConversationExtractor)
        .embedding_provider(providers::FixtureEmbedder)
        .build()
        .await?;
    let result = memory.ingest_many(&messages).summary(128).await?;
    println!("Deterministic fixture: no LLM or semantic embeddings.");
    println!("Input 7: {QUESTION}\nInput 8: {ANSWER}");
    println!("Committed IDs: {:?}", result.memory_ids);
    if let Some(summary) = result.summary {
        println!("Caller-owned history summary: {summary}");
    }
    let mut query = SearchRequest::new("Pune")?;
    query.weights = SearchWeights {
        lexical: 1.0,
        vector: 0.0,
        entity: 0.0,
        temporal: 0.0,
    };
    let found = memory.search_with(&scope, query).await?;
    for result in &found {
        println!(
            "Claim: {} | owning message: {}",
            result.text(),
            result.memory.evidence_id
        );
    }
    let context = context::ContextAssembler::compact()
        .assemble(&found, context::ContextOptions::default())?;
    println!("Context:\n{}", context.rendered);
    let cached = memory.ingest_many(&messages).await?;
    println!(
        "Cached retry: same IDs = {}; no summary = {}",
        cached.memory_ids == result.memory_ids,
        cached.summary.is_none()
    );
    println!(
        "Message 7 is contextual support, not a deletion dependency. Labels are not canonical entity IDs."
    );
    Ok(())
}
