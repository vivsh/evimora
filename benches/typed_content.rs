//! Local processing overhead, excluding model inference, network IO, and production persistence.
#[path = "../examples/book/fixture.rs"]
mod fixture;
#[path = "../examples/book/vocabulary.rs"]
mod vocabulary;

use evimora::*;
use fixture::*;
use std::{hint::black_box, time::Instant};
use vocabulary::*;

const TEXT_OUTPUT: &str = r#"{"memories":[
 {"evidence_index":0,"content":"chloroplast is classified as organelle.","kind":"fact"},
 {"evidence_index":0,"content":"thylakoid is part of chloroplast.","kind":"fact"},
 {"evidence_index":0,"content":"prolonged drought may cause reduced photosynthesis when stomata remain closed.","kind":"fact"},
 {"evidence_index":0,"content":"This chapter discusses plant cells.","kind":"fact"}
]}"#;

/// Benchmark failures remain structured and abort the report rather than hiding invalid samples.
#[derive(Debug, thiserror::Error)]
enum BenchError {
    #[error(transparent)]
    Content(#[from] ContentError),
    #[error(transparent)]
    Manager(#[from] MemoryManagerError<FixtureError>),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Measures both representations with equal derived documents and four claims per ingestion.
#[tokio::main]
async fn main() -> Result<(), BenchError> {
    let text = measure::<String>(TEXT_OUTPUT).await?;
    let typed = measure::<BookMemory>(OUTPUT).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "method":"release build; sequential warm samples; one immutable page and four claims; fresh store per ingestion; manager construction excluded from ingestion timing",
            "limitations":"constant vectors and canned extraction; no LLM, semantic embedding, database throughput, or knowledge graph quality measurement",
            "text":text,"typed":typed
        }))?
    );
    Ok(())
}

/// Separates contract compilation, typed validation, raw decoding, rendering, and fresh publication.
async fn measure<C: MemoryContent>(output: &'static str) -> Result<serde_json::Value, BenchError> {
    let limits = MemoryLimits::default();
    let contract = ExtractionContract::new::<C>(&limits)?;
    let claims = contract.decode::<C>(output, &[0], None)?;
    let build = sample(100, || {
        black_box(ExtractionContract::new::<C>(&limits)?);
        Ok(())
    })?;
    let validation = sample(2_000, || contract.validate(black_box(&claims), &[0], None))?;
    let decoding = sample(2_000, || {
        black_box(contract.decode::<C>(black_box(output), &[0], None)?);
        Ok(())
    })?;
    let rendering = sample(20_000, || {
        black_box(
            claims
                .memories
                .iter()
                .map(|claim| claim.text().into_owned())
                .collect::<Vec<_>>(),
        );
        Ok(())
    })?;
    let ingestion = ingest_samples::<C>(output).await?;
    Ok(
        serde_json::json!({"schema_build":build,"typed_validation":validation,"raw_decode":decoding,"render_documents":rendering,"ingestion":ingestion}),
    )
}

/// Discards warm-up samples and measures complete synchronous operation cost, including allocation/drop.
fn sample(
    iterations: usize,
    mut operation: impl FnMut() -> Result<(), ContentError>,
) -> Result<serde_json::Value, ContentError> {
    for _ in 0..20 {
        operation()?;
    }
    let mut times = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let started = Instant::now();
        operation()?;
        times.push(started.elapsed().as_secs_f64() * 1_000_000.0);
    }
    Ok(statistics(times))
}

/// Uses a fresh publication slot each time; this is not an idempotent-retry fast-path benchmark.
async fn ingest_samples<C: MemoryContent>(
    output: &'static str,
) -> Result<serde_json::Value, BenchError> {
    let mut times = Vec::with_capacity(200);
    for iteration in 0..220 {
        let page = Page {
            id: 7,
            text: PASSAGE.into(),
            observed_at: chrono::Utc::now(),
        };
        let manager = MemoryManager::builder(FixtureStore::<C>::new(page.clone()))
            .memory_extractor(FixtureExtractor(output))
            .embedding_provider(FixtureEmbedder)
            .build()
            .await?;
        let started = Instant::now();
        black_box(manager.ingest(&page).await?.memory_ids);
        let elapsed = started.elapsed().as_secs_f64() * 1_000_000.0;
        if iteration >= 20 {
            times.push(elapsed);
        }
    }
    Ok(statistics(times))
}

/// Reports distributions rather than treating a single wall-clock run as throughput evidence.
fn statistics(mut times: Vec<f64>) -> serde_json::Value {
    times.sort_by(f64::total_cmp);
    let count = times.len();
    let mean = times.iter().sum::<f64>() / count as f64;
    serde_json::json!({"samples":count,"mean_us":mean,"p50_us":times[count/2],"p95_us":times[(count*95/100).min(count-1)],"operations_per_second":1_000_000.0/mean})
}
