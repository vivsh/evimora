//! Deterministic typed-memory and application-side graph export demonstration; no model downloads.
#[path = "book/fixture.rs"]
mod fixture;
#[path = "book/vocabulary.rs"]
mod vocabulary;

use evimora::{context::*, *};
use fixture::*;
use vocabulary::*;

/// Demo failures retain structured library errors.
#[derive(Debug, thiserror::Error)]
enum DemoError {
    #[error(transparent)]
    Manager(#[from] MemoryManagerError<FixtureError>),
    #[error(transparent)]
    Memory(#[from] MemoryError),
    #[error(transparent)]
    Context(#[from] ContextError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[tokio::main]
async fn main() -> Result<(), DemoError> {
    let page = Page {
        id: 7,
        text: PASSAGE.into(),
        observed_at: chrono::Utc::now(),
    };
    let memory = MemoryManager::builder(FixtureStore::<BookMemory>::new(page.clone()))
        .memory_extractor(FixtureExtractor(OUTPUT))
        .embedding_provider(FixtureEmbedder)
        .build()
        .await?;
    let ids = memory.ingest(&page).await?.memory_ids;
    println!(
        "Deterministic fixture: no LLM or semantic embedding provider.\nPage {}: {}",
        page.id, page.text
    );
    println!("Published native claim IDs: {ids:?}");
    let mut query = SearchRequest::new("chloroplast drought plant")?;
    query.weights = SearchWeights {
        lexical: 1.0,
        vector: 0.0,
        entity: 0.0,
        temporal: 0.0,
    };
    let results = memory.search_with(&(), query).await?;
    println!(
        "Typed claims with native provenance:\n{}",
        serde_json::to_string_pretty(&results.iter().map(|r| &r.memory).collect::<Vec<_>>())?
    );
    let context = ContextAssembler::default().assemble(&results, ContextOptions::default())?;
    println!("Context:\n{}", context.rendered);
    println!("Application-side edges (unresolved mention labels, NOT canonical entity IDs):");
    for result in &results {
        if let Some(edge) = graph_edge(&result.memory) {
            println!("{}", serde_json::to_string(&edge)?);
        }
    }
    Ok(())
}

/// Exports an application vocabulary without conflating domain predicates with claim relations.
fn graph_edge(memory: &Memory<usize, i64, BookMemory>) -> Option<serde_json::Value> {
    let (subject, predicate, object, qualifiers) = match &memory.content {
        BookMemory::Text(_) => return None,
        BookMemory::IsA { subject, class } => (subject, "is-a", class, serde_json::json!({})),
        BookMemory::PartOf { part, whole } => (part, "part-of", whole, serde_json::json!({})),
        BookMemory::Causes {
            cause,
            effect,
            condition,
            tentative,
        } => (
            cause,
            "causes",
            effect,
            serde_json::json!({"condition":condition,"tentative":tentative}),
        ),
    };
    Some(
        serde_json::json!({"subject_label":subject,"predicate":predicate,"object_label":object,"qualifiers":qualifiers,"claim_id":memory.id,"page_id":memory.evidence_id,"labels_resolved":false}),
    )
}
