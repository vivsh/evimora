use super::fixtures::*;
use evimora::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct RawExtractor(Extraction);
#[async_trait::async_trait]
impl MemoryExtractor for RawExtractor {
    fn revision(&self) -> &str {
        "raw-preview-test"
    }
    async fn extract(&self, _: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        Ok(self.0.clone())
    }
}

struct Entities {
    calls: Arc<AtomicUsize>,
    invalid: bool,
}
#[async_trait::async_trait]
impl EntityExtractor for Entities {
    async fn extract(
        &self,
        inputs: &[EntityExtractionInput],
    ) -> Result<Vec<Vec<ExtractedEntity>>, ProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(inputs[0].text, "Pune is a city.");
        Ok(vec![vec![ExtractedEntity {
            entity_key: if self.invalid {
                "".into()
            } else {
                "pune".into()
            },
            kind: "city".into(),
            canonical_name: "Pune".into(),
            aliases: vec![],
            metadata: serde_json::json!({}),
        }]])
    }
}

fn output() -> Extraction {
    Extraction {
        memories: vec![ExtractedMemory {
            evidence_index: 0,
            content: "Pune is a city.".into(),
            kind: MemoryKind::Fact,
            entities: None,
            temporal: Default::default(),
            metadata: serde_json::json!({}),
        }],
        summary: None,
    }
}

/// Lightweight submission previews apply the same independent claim and entity validation.
#[tokio::test]
async fn lightweight_output_and_entity_validation() {
    for invalid in 0..3 {
        let store = Store::new(&[]);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut extraction = output();
        if invalid == 1 {
            extraction.memories[0].evidence_index = 9;
        }
        let manager = MemoryManager::builder(store.clone())
            .memory_extractor(RawExtractor(extraction))
            .entity_extractor(Entities {
                calls: calls.clone(),
                invalid: invalid == 2,
            })
            .build_preview()
            .await
            .unwrap();
        let result = manager.preview_sources(&1, &[message(1, "source")]).await;
        if invalid == 0 {
            assert_eq!(
                result.unwrap().memories[0].entities.as_ref().unwrap()[0].entity_key,
                "pune"
            );
        } else {
            assert!(result.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(invalid != 1));
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        assert!(store.rows.lock().unwrap().is_empty());
    }
}

/// Preview validates typed provider output independently, before entity enrichment or any storage work.
#[tokio::test]
async fn independent_output_validation() {
    for invalid in 0..4 {
        let mut output = output();
        match invalid {
            0 => output.memories[0].evidence_index = 1,
            1 => output.memories[0].metadata = serde_json::json!([]),
            2 => {
                output.memories[0].content =
                    "x".repeat(MemoryLimits::default().max_memory_bytes + 1)
            }
            _ => output.memories[0].temporal.valid_from = Some(chrono::Utc::now()),
        }
        if invalid == 3 {
            output.memories[0].temporal.valid_until = output.memories[0].temporal.valid_from;
        }
        let store = Store::new(&[]);
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = MemoryManager::builder(store.clone())
            .memory_extractor(RawExtractor(output))
            .embedding_provider(Embedder::default())
            .entity_extractor(Entities {
                calls: calls.clone(),
                invalid: false,
            })
            .build()
            .await
            .unwrap();
        assert!(
            manager
                .ingest(&message(1, "source"))
                .preview()
                .await
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    }
}

/// The optional entity provider is shared with ingestion and invalid enrichment rejects preview.
#[tokio::test]
async fn entity_enrichment_is_preserved_and_validated() {
    for invalid in [false, true] {
        let store = Store::new(&[]);
        let embedder = Embedder::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = MemoryManager::builder(store.clone())
            .memory_extractor(RawExtractor(output()))
            .embedding_provider(embedder.clone())
            .entity_extractor(Entities {
                calls: calls.clone(),
                invalid,
            })
            .build()
            .await
            .unwrap();
        let preview = manager.ingest(&message(1, "source")).preview().await;
        if invalid {
            assert!(preview.is_err());
        } else {
            assert_eq!(
                preview.unwrap().memories[0].entities.as_ref().unwrap()[0].entity_key,
                "pune"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    }
}
