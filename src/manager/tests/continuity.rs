use super::fixtures::*;
use crate::*;
use std::sync::{Arc, Mutex};

/// Capture operation-local context and source eligibility without retaining production state.
#[allow(clippy::type_complexity)]
struct ContinuityExtractor(Arc<Mutex<Vec<(Option<String>, Vec<usize>)>>>);

#[async_trait::async_trait]
impl MemoryExtractor for ContinuityExtractor {
    fn revision(&self) -> &str {
        "continuity-test"
    }

    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        self.0.lock().unwrap().push((
            request.previous_summary.map(str::to_owned),
            request.extract_indices.to_vec(),
        ));
        assert_eq!(request.evidences.len(), 1);
        Ok(Extraction {
            summary: Some(
                format!(
                    "{} {}",
                    request.previous_summary.unwrap_or(""),
                    request.evidences[0].content
                )
                .trim()
                .to_owned(),
            ),
            memories: request
                .extract_indices
                .iter()
                .map(|&index| ExtractedMemory {
                    evidence_index: index,
                    content: request.evidences[index].content.to_owned(),
                    entities: Some(vec![]),
                    kind: MemoryKind::Fact,
                    temporal: Default::default(),
                    metadata: serde_json::json!({}),
                })
                .collect(),
        })
    }
}

/// Summaries pass between calls without becoming evidence; cached retries regenerate only the summary.
#[tokio::test]
async fn previous_summary_is_borrowed_context_on_new_and_cached_sources() {
    let rows = Arc::new(Mutex::new(Default::default()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let manager = MemoryManager::builder(ChatStore { rows: rows.clone() })
        .memory_extractor(ContinuityExtractor(calls.clone()))
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let first = Message {
        id: 1_i64,
        content: "First event.".into(),
    };
    let second = Message {
        id: 2_i64,
        content: "Second event.".into(),
    };
    let a = ingest(&manager, &first, Some("Earlier event.")).await;
    let b = ingest(&manager, &second, a.summary.as_deref()).await;
    let retry = ingest(&manager, &second, a.summary.as_deref()).await;
    assert_eq!(
        b.summary.as_deref(),
        Some("Earlier event. First event. Second event.")
    );
    assert_eq!(retry, b);
    let calls = calls.lock().unwrap();
    assert_eq!(calls[0], (Some("Earlier event.".into()), vec![0]));
    assert_eq!(calls[1], (a.summary.clone(), vec![0]));
    assert_eq!(calls[2], (a.summary, vec![]));
    let rows = rows.lock().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[&2][0].claim.content, "Second event.");
    assert_eq!(rows[&2].len(), 1);
}

/// Invoke the public borrowed-context builder for both new sources and retries.
async fn ingest(
    manager: &MemoryManager<ChatStore<i64>>,
    source: &Message<i64>,
    previous: Option<&str>,
) -> Ingestion<i64> {
    manager
        .ingest(source)
        .summary(usize::MAX)
        .previous_summary(previous)
        .await
        .unwrap()
}

/// Invalid, ignored or oversized prior continuity is rejected before provider calls or publication.
#[tokio::test]
async fn invalid_previous_summary_has_no_side_effects() {
    let rows = Arc::new(Mutex::new(Default::default()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let manager = MemoryManager::builder(ChatStore { rows: rows.clone() })
        .memory_extractor(ContinuityExtractor(calls.clone()))
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let source = Message {
        id: 1_i64,
        content: "Original evidence.".into(),
    };
    let oversized = "x".repeat(MemoryLimits::default().max_ingestion_bytes + 1);
    for previous in [" ", oversized.as_str()] {
        assert!(
            manager
                .ingest(&source)
                .summary(200)
                .previous_summary(Some(previous))
                .await
                .is_err()
        );
    }
    assert!(
        manager
            .ingest(&source)
            .previous_summary(Some("Valid but no summary requested."))
            .await
            .is_err()
    );
    assert!(calls.lock().unwrap().is_empty());
    assert!(rows.lock().unwrap().is_empty());
}

/// Preview borrows prior summary context without publication.
#[tokio::test]
async fn preview_preserves_prior_summary() {
    let rows = Arc::new(Mutex::new(Default::default()));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let manager = MemoryManager::builder(ChatStore { rows: rows.clone() })
        .memory_extractor(ContinuityExtractor(calls.clone()))
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let source = Message {
        id: 1_i64,
        content: "New event.".into(),
    };
    let output = manager
        .ingest(&source)
        .summary(100)
        .previous_summary(Some("Earlier event."))
        .preview()
        .await
        .unwrap();
    assert_eq!(output.summary.as_deref(), Some("Earlier event. New event."));
    assert_eq!(output.memories[0].content, "New event.");
    assert_eq!(
        calls.lock().unwrap()[0],
        (Some("Earlier event.".into()), vec![0])
    );
    assert!(rows.lock().unwrap().is_empty());
}
