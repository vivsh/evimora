use evimora::*;
use std::{hint::black_box, time::Instant};

pub(super) struct Extractor {
    pub probe: bool,
}

#[async_trait::async_trait]
impl MemoryExtractor for Extractor {
    fn revision(&self) -> &str {
        "bench.batch.1"
    }
    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        if self.probe {
            schema_probe(&request);
        }
        black_box(request.schema());
        let claims = request.extract_indices.iter().map(|&index| serde_json::json!({
            "evidence_index":index,"content":request.evidences[index].content,"kind":"fact","entities":[]
        })).collect::<Vec<_>>();
        request
            .decode(
                &serde_json::json!({"memories":claims,
            "summary":request.summary_max_bytes.map(|_| "The user likes tea and lives in Pune.")})
                .to_string(),
            )
            .map_err(|e| ProviderError::new("fixture", e.to_string(), false))
    }
}

/// Times request-local schema projection independently of immutable validator compilation.
fn schema_probe(request: &ExtractionRequest<'_>) {
    let mut times = Vec::with_capacity(2000);
    for iteration in 0..2020 {
        let started = Instant::now();
        black_box(request.schema());
        if iteration >= 20 {
            times.push(started.elapsed().as_secs_f64() * 1e6);
        }
    }
    let allocation = allocation_counter::measure(|| {
        black_box(request.schema());
    });
    times.sort_by(f64::total_cmp);
    println!(
        "{}",
        serde_json::json!({"schema_projection":{"samples":2000,
        "mean_us":times.iter().sum::<f64>()/2000.0,"p50_us":times[1000],"p95_us":times[1900],
        "allocations":allocation.count_total,"allocated_bytes":allocation.bytes_total}})
    );
}
