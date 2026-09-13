use std::time::Instant;

use evimora::EmbeddingProvider;
use evimora_fastembed::FastEmbedProvider;

const BATCH_SIZE: usize = 64;
const MEASURED_BATCHES: usize = 20;
const MEASURED_QUERIES: usize = 100;

#[tokio::main]
async fn main() -> Result<(), evimora_fastembed::FastEmbedError> {
    let load_started = Instant::now();
    let provider = FastEmbedProvider::builder()
        .show_download_progress(true)
        .build()
        .await?;
    let load_elapsed = load_started.elapsed();
    let documents = fixture_documents();

    provider
        .embed_documents(&documents)
        .await
        .map_err(provider_failure)?;
    let started = Instant::now();
    for _ in 0..MEASURED_BATCHES {
        provider
            .embed_documents(&documents)
            .await
            .map_err(provider_failure)?;
    }
    let elapsed = started.elapsed();
    let text_count = BATCH_SIZE * MEASURED_BATCHES;
    let query_latencies = measure_queries(&provider).await?;
    let query_total = query_latencies.iter().sum::<std::time::Duration>();

    println!("model={}", provider.profile().model);
    println!("dimensions={}", provider.profile().dimensions);
    println!("load_ms={}", load_elapsed.as_millis());
    println!("batch_size={BATCH_SIZE}");
    println!("measured_batches={MEASURED_BATCHES}");
    println!("elapsed_ms={}", elapsed.as_millis());
    println!(
        "documents_per_second={:.2}",
        text_count as f64 / elapsed.as_secs_f64()
    );
    println!(
        "mean_batch_ms={:.2}",
        elapsed.as_secs_f64() * 1_000.0 / MEASURED_BATCHES as f64
    );
    println!(
        "queries_per_second={:.2}",
        MEASURED_QUERIES as f64 / query_total.as_secs_f64()
    );
    println!("query_p50_ms={:.3}", percentile_ms(&query_latencies, 50));
    println!("query_p95_ms={:.3}", percentile_ms(&query_latencies, 95));
    Ok(())
}

fn fixture_documents() -> Vec<String> {
    (0..BATCH_SIZE)
        .map(|index| {
            format!(
                "On 2026-08-25, user {index} chose Rust for a local evidence-backed memory service."
            )
        })
        .collect()
}

fn provider_failure(error: evimora::ProviderError) -> evimora_fastembed::FastEmbedError {
    evimora_fastembed::FastEmbedError::Inference(error.to_string())
}

async fn measure_queries(
    provider: &FastEmbedProvider,
) -> Result<Vec<std::time::Duration>, evimora_fastembed::FastEmbedError> {
    let query = vec!["Which database does Evimora use?".to_owned()];
    provider
        .embed_queries(&query)
        .await
        .map_err(provider_failure)?;
    let mut latencies = Vec::with_capacity(MEASURED_QUERIES);
    for _ in 0..MEASURED_QUERIES {
        let started = Instant::now();
        provider
            .embed_queries(&query)
            .await
            .map_err(provider_failure)?;
        latencies.push(started.elapsed());
    }
    latencies.sort_unstable();
    Ok(latencies)
}

fn percentile_ms(latencies: &[std::time::Duration], percentile: usize) -> f64 {
    let index = (latencies.len() * percentile / 100).min(latencies.len() - 1);
    latencies[index].as_secs_f64() * 1_000.0
}
