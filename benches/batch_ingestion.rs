//! Fixture-only operation overhead and allocations, excluding model inference and database IO.
#[path = "batch_ingestion/provider.rs"]
mod provider;
#[path = "../examples/chat/providers.rs"]
#[allow(dead_code)]
mod providers;
#[path = "../examples/chat/store.rs"]
mod store;

use evimora::*;
use provider::Extractor;
use std::{future::IntoFuture, hint::black_box, time::Instant};
use store::{ChatStore, Message, StoreError};

#[derive(Debug, thiserror::Error)]
enum BenchError {
    #[error(transparent)]
    Runtime(#[from] std::io::Error),
    #[error(transparent)]
    Memory(#[from] MemoryManagerError<StoreError>),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Reports warm release-build distributions with manager/store construction outside timings.
fn main() -> Result<(), BenchError> {
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let mut report = serde_json::Map::new();
    for mode in [
        "single",
        "fresh_batch",
        "summary_batch",
        "cached_batch",
        "summary_only",
    ] {
        report.insert(mode.into(), measure(&runtime, mode)?);
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "method":"release build; 20 warmups, 200 timed operations; two sources/two claims except single; setup excluded; allocation measurement includes await, projections and dropping output; separate schema probe printed first",
            "limitations":"deterministic extraction, constant vectors, in-memory store; not LLM, semantic embedding or production database throughput",
            "results":report
        }))?
    );
    Ok(())
}

/// Separates cold publication, cached IDs, and summary-only provider work with identical sources.
fn measure(runtime: &tokio::runtime::Runtime, mode: &str) -> Result<serde_json::Value, BenchError> {
    let scope = uuid::Uuid::now_v7();
    let sources = [
        Message::new(1, scope, "User likes tea."),
        Message::new(2, scope, "User lives in Pune."),
    ];
    let mut times = Vec::with_capacity(200);
    let mut allocations = Vec::with_capacity(200);
    for iteration in 0..220 {
        let memory = runtime.block_on(
            MemoryManager::builder(ChatStore::new(sources.to_vec()))
                .memory_extractor(Extractor {
                    probe: mode == "single" && iteration == 0,
                })
                .embedding_provider(providers::FixtureEmbedder)
                .build(),
        )?;
        if matches!(mode, "cached_batch" | "summary_only") {
            runtime.block_on(memory.ingest_many(&sources).into_future())?;
        }
        let started = Instant::now();
        black_box(runtime.block_on(request(&memory, &sources, mode).into_future())?);
        if iteration >= 20 {
            times.push(started.elapsed().as_secs_f64() * 1e6);
        }
        // Use an independently prepared store so a fresh allocation sample does not measure a retry.
        if iteration >= 20 {
            allocations.push(allocated(runtime, &sources, mode)?);
        }
    }
    times.sort_by(f64::total_cmp);
    let mean = times.iter().sum::<f64>() / times.len() as f64;
    Ok(
        serde_json::json!({"samples":times.len(),"mean_us":mean,"p50_us":times[100],"p95_us":times[190],
        "operations_per_second":1e6/mean,
        "mean_allocations":allocations.iter().map(|a| a.0).sum::<u64>()/200,
        "mean_allocated_bytes":allocations.iter().map(|a| a.1).sum::<u64>()/200}),
    )
}

/// Measures allocations only after preparing the precise completion state for the sampled path.
fn allocated(
    runtime: &tokio::runtime::Runtime,
    sources: &[Message],
    mode: &str,
) -> Result<(u64, u64), BenchError> {
    let memory = runtime.block_on(
        MemoryManager::builder(ChatStore::new(sources.to_vec()))
            .memory_extractor(Extractor { probe: false })
            .embedding_provider(providers::FixtureEmbedder)
            .build(),
    )?;
    if matches!(mode, "cached_batch" | "summary_only") {
        runtime.block_on(memory.ingest_many(sources).into_future())?;
    }
    let mut failure = None;
    let allocation = allocation_counter::measure(|| {
        if let Err(error) = runtime.block_on(request(&memory, sources, mode).into_future()) {
            failure = Some(error);
        }
    });
    if let Some(error) = failure {
        return Err(error.into());
    }
    Ok((allocation.count_total, allocation.bytes_total))
}

/// Constructs an unpolled borrowed request without allocating or copying source content.
fn request<'a>(
    memory: &'a MemoryManager<ChatStore>,
    sources: &'a [Message],
    mode: &str,
) -> Ingest<'a, ChatStore> {
    match mode {
        "single" => memory.ingest(&sources[0]),
        "summary_batch" | "summary_only" => memory.ingest_many(sources).summary(128),
        _ => memory.ingest_many(sources),
    }
}
