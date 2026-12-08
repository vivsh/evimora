use super::*;

/// Unsaved evidence is previewable; optional summaries and owner indices survive without store I/O.
#[tokio::test]
async fn unsaved_batch_never_touches_storage_or_embeddings() {
    let sources = [message(7, "My sister"), message(8, "lives in Pune.")];
    let store = Store::new(&[]);
    let output = json!({"memories":[claim(1,"The user's sister lives in Pune.")],"summary":"Sister in Pune."});
    let extractor = Extractor::new(vec![output]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
    let preview = memory
        .ingest_many(&sources)
        .summary(64)
        .preview()
        .await
        .unwrap();
    assert_eq!(preview.memories[0].evidence_index, 1);
    assert_eq!(preview.summary.as_deref(), Some("Sister in Pune."));
    assert_eq!(extractor.requests.lock().unwrap()[0].1, [0, 1]);
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    assert_eq!(store.writes.load(Ordering::SeqCst), 0);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
    assert!(store.rows.lock().unwrap().is_empty());
}

/// Completed sources are freshly extracted in preview, without altering committed claims.
#[tokio::test]
async fn preview_is_fresh_even_after_ingestion() {
    let sources = [message(1, "source")];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(0,"committed")]}),
        json!({"memories":[claim(0,"preview only")]}),
    ]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
    memory.ingest(&sources[0]).await.unwrap();
    let reads = store.reads.load(Ordering::SeqCst);
    let preview = memory.ingest(&sources[0]).preview().await.unwrap();
    assert_eq!(preview.memories[0].content, "preview only");
    assert_eq!(extractor.requests.lock().unwrap()[1].1, [0]);
    assert_eq!(store.reads.load(Ordering::SeqCst), reads);
    assert_eq!(store.writes.load(Ordering::SeqCst), 1);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.rows.lock().unwrap()[&1].1.as_ref().unwrap()[0]
            .claim
            .content,
        "committed"
    );
}

/// Preview applies the same envelope/owner/summary validation and pre-provider input bounds.
#[tokio::test]
async fn invalid_output_and_empty_input_are_rejected_without_store_io() {
    let source = message(1, "source");
    for output in [
        json!({"memories":[claim(1,"invalid owner")],"summary":"ok"}),
        json!({"memories":[claim(0,"ok")]}),
        json!({"memories":[],"summary":"   "}),
        json!({"memories":[],"summary":"éé"}),
    ] {
        let store = Store::new(&[]);
        let extractor = Extractor::new(vec![output]);
        let embedder = Embedder::default();
        let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
        assert!(memory.ingest_many(&[]).preview().await.is_err());
        assert!(memory.ingest(&source).summary(0).preview().await.is_err());
        assert!(
            memory
                .ingest(&source)
                .previous_summary(Some("old"))
                .preview()
                .await
                .is_err()
        );
        assert_eq!(extractor.calls.load(Ordering::SeqCst), 0);
        assert!(memory.ingest(&source).summary(3).preview().await.is_err());
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
    }
}

/// Zero-claim preview does not mark evidence completed; subsequent ingestion still extracts.
#[tokio::test]
async fn empty_preview_does_not_complete_ingestion() {
    let source = message(1, "source");
    let store = Store::new(std::slice::from_ref(&source));
    let extractor = Extractor::new(vec![
        json!({"memories":[]}),
        json!({"memories":[claim(0,"later") ]}),
    ]);
    let memory = manager(store.clone(), extractor, Embedder::default()).await;
    assert!(
        memory
            .ingest(&source)
            .preview()
            .await
            .unwrap()
            .memories
            .is_empty()
    );
    assert!(store.rows.lock().unwrap()[&1].1.is_none());
    assert_eq!(memory.ingest(&source).await.unwrap().memory_ids, ["1:0"]);
}
