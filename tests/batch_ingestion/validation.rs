use super::*;
use evimora::*;

struct Unchecked(Extraction);
#[async_trait::async_trait]
impl MemoryExtractor for Unchecked {
    fn revision(&self) -> &str {
        "unchecked.fixture"
    }
    async fn extract(&self, _: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        Ok(self.0.clone())
    }
}

/// Returning Rust values without the decoder cannot bypass owner and summary validation.
#[tokio::test]
async fn independent_provider_validation() {
    for output in [
        json!({"memories":[claim(1,"foreign")]}),
        json!({"memories":[],"summary":"unexpected"}),
    ] {
        let source = message(1, "source");
        let store = Store::new(std::slice::from_ref(&source));
        let embedder = Embedder::default();
        let memory = MemoryManager::builder(store.clone())
            .memory_extractor(Unchecked(serde_json::from_value(output).unwrap()))
            .embedding_provider(embedder.clone())
            .build()
            .await
            .unwrap();
        assert!(matches!(
            memory.ingest(&source).await,
            Err(MemoryManagerError::Content(_))
        ));
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
    }
}

/// No work occurs before await; aggregate limits reject rather than chunk or truncate evidence.
#[tokio::test]
async fn lazy_request_and_aggregate_limits() {
    let sources = [message(1, "abc"), message(2, "def")];
    let store = Store::<String>::new(&sources);
    let extractor = Extractor::new(vec![]);
    let memory = MemoryManager::builder(store.clone())
        .memory_extractor(extractor.clone())
        .embedding_provider(Embedder::default())
        .limits(MemoryLimits {
            max_ingestion_bytes: 5,
            max_evidences_per_ingestion: 2,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let allocation = allocation_counter::measure(|| {
        let _unpolled = memory.ingest_many(&sources).summary(64);
    });
    assert_eq!(allocation.count_total, 0);
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    assert!(memory.ingest_many(&sources).await.is_err());
    assert!(
        memory
            .ingest_many(&[message(1, "a"), message(2, "b"), message(3, "c")])
            .await
            .is_err()
    );
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 0);
}

/// Raw decoding rejects noninteger indices, omitted ownership, wrong summary types, and unknown fields.
#[test]
fn raw_envelope_constraints() {
    let contract = ExtractionContract::new::<String>(&MemoryLimits::default()).unwrap();
    for value in [
        json!({"memories":[{"content":"fact","kind":"fact"}]}),
        json!({"memories":[{"evidence_index":-1,"content":"fact","kind":"fact"}]}),
        json!({"memories":[{"evidence_index":0.5,"content":"fact","kind":"fact"}]}),
        json!({"memories":[],"summary":42}),
        json!({"memories":[],"extra":"unknown"}),
    ] {
        assert!(
            contract
                .decode::<String>(&value.to_string(), &[0], None)
                .is_err()
        );
    }
    assert!(contract.decode::<String>("not json", &[0], None).is_err());
    assert!(
        contract
            .decode::<String>(r#"{"memories":[],"summary":null}"#, &[0], Some(64))
            .is_err()
    );
    assert!(
        contract
            .decode::<String>(r#"{"memories":[],"summary":"éé"}"#, &[], Some(4))
            .is_ok()
    );
}

/// Operation schemas constrain eligible indices and preserve complete local type definitions.
#[tokio::test]
async fn projected_schema_matches_request() {
    let sources = [message(1, "old"), message(2, "new")];
    let store = Store::new(&sources);
    store.publish(&sources[..1], &[]).await.unwrap();
    let extractor = Extractor::new(vec![json!({"memories":[claim(1,"fact")],"summary":"done"})]);
    let memory = manager(store, extractor.clone(), Embedder::default()).await;
    memory.ingest_many(&sources).summary(8).await.unwrap();
    let requests = extractor.requests.lock().unwrap();
    let schema = &requests[0].2;
    assert!(schema["$defs"].is_object());
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&json!({"memories":[claim(1,"fact")],"summary":"done"})));
    assert!(!validator.is_valid(&json!({"memories":[claim(0,"fact")],"summary":"done"})));
    assert!(!validator.is_valid(&json!({"memories":[]})));
    assert!(!validator.is_valid(&json!({"memories":[],"summary":"123456789"})));
}

/// Completed sources cannot receive claims, even when a caller asks for a new summary.
#[tokio::test]
async fn completed_source_is_not_an_eligible_owner() {
    let sources = [message(1, "old"), message(2, "new")];
    let store = Store::new(&sources);
    store.publish(&sources[..1], &[]).await.unwrap();
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(0,"old fact")],"summary":"done"}),
        json!({"memories":[claim(0,"old fact")],"summary":"done"}),
    ]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor, embedder.clone()).await;
    assert!(memory.ingest_many(&sources).summary(64).await.is_err());
    assert!(memory.ingest(&sources[0]).summary(64).await.is_err());
    assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
    assert_eq!(
        store.load_ingestions(&sources).await.unwrap(),
        [Some(vec![]), None]
    );
}
