//! End-to-end batch ownership, request-local summary, and cached-retry acceptance.
#[path = "batch_ingestion/completion_preview.rs"]
mod completion_preview;
#[path = "batch_ingestion/fixtures.rs"]
mod fixtures;
#[path = "batch_ingestion/listing.rs"]
mod listing;
#[path = "batch_ingestion/preview.rs"]
mod preview;
#[path = "batch_ingestion/preview_validation.rs"]
mod preview_validation;
#[path = "batch_ingestion/recovery.rs"]
mod recovery;
#[path = "batch_ingestion/typed.rs"]
mod typed;
#[path = "batch_ingestion/validation.rs"]
mod validation;
use fixtures::*;
use serde_json::json;
use std::sync::atomic::Ordering;

/// Several messages supply context, but each committed claim belongs to exactly one source.
#[tokio::test]
async fn contextual_batch_and_summary_retry() {
    let sources = [
        message(7, "Where does your sister live?"),
        message(8, "Pune."),
    ];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(1,"The user's sister lives in Pune.")],"summary":"Discussed the user's sister in Pune."}),
        json!({"memories":[],"summary":"The sister lives in Pune."}),
    ]);
    let embedder = Embedder::default();
    let memory = manager(store.clone(), extractor.clone(), embedder.clone()).await;
    let first = memory.ingest_many(&sources).summary(128).await.unwrap();
    assert_eq!(first.memory_ids, ["8:0"]);
    assert!(
        store.rows.lock().unwrap()[&7]
            .1
            .as_ref()
            .unwrap()
            .is_empty()
    );
    let cached = memory.ingest_many(&sources).await.unwrap();
    assert_eq!(cached.memory_ids, first.memory_ids);
    assert_eq!(cached.summary, None);
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 1);
    let second = memory.ingest_many(&sources).summary(128).await.unwrap();
    assert_eq!(second.memory_ids, first.memory_ids);
    assert_ne!(second.summary, first.summary);
    assert_eq!(embedder.0.load(Ordering::SeqCst), 1);
    let requests = extractor.requests.lock().unwrap();
    assert_eq!(requests[0].0.len(), 2);
    assert_eq!(requests[0].1, [0, 1]);
    assert!(requests[1].1.is_empty());
    assert_eq!(requests[1].2["properties"]["memories"]["maxItems"], 0);
}

/// Completed items remain context only, and source-local output positions ignore interleaving.
#[tokio::test]
async fn single_then_mixed_batch() {
    let sources = [message(1, "old"), message(2, "new"), message(3, "also new")];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![
        json!({"memories":[claim(0,"old fact")]}),
        json!({"memories":[claim(2,"third first"),claim(1,"second"),claim(2,"third second")]}),
    ]);
    let memory = manager(store.clone(), extractor.clone(), Embedder::default()).await;
    assert_eq!(
        memory.ingest(&sources[0]).await.unwrap().memory_ids,
        ["1:0"]
    );
    let result = memory.ingest_many(&sources).await.unwrap();
    assert_eq!(result.memory_ids, ["1:0", "2:0", "3:0", "3:1"]);
    assert_eq!(extractor.requests.lock().unwrap()[1].1, [1, 2]);
    assert_eq!(
        store.rows.lock().unwrap()[&3].1.as_ref().unwrap()[0].text,
        "third first"
    );
}

/// Every invalid summary or owner rejects the whole output before embeddings and publication.
#[tokio::test]
async fn invalid_outputs_are_atomic() {
    for (output, limit) in [
        (json!({"memories":[claim(0,"ok")]}), Some(16)),
        (json!({"memories":[],"summary":"  "}), Some(16)),
        (json!({"memories":[],"summary":"éé"}), Some(3)),
        (json!({"memories":[],"summary":"unrequested"}), None),
        (json!({"memories":[claim(0,"ok"),claim(1,"foreign")]}), None),
    ] {
        let source = message(1, "source");
        let store = Store::new(std::slice::from_ref(&source));
        let embedder = Embedder::default();
        let memory = manager(
            store.clone(),
            Extractor::new(vec![output]),
            embedder.clone(),
        )
        .await;
        let request = memory.ingest(&source);
        let result = match limit {
            Some(n) => request.summary(n).await,
            None => request.await,
        };
        assert!(result.is_err());
        assert_eq!(store.writes.load(Ordering::SeqCst), 0);
        assert_eq!(embedder.0.load(Ordering::SeqCst), 0);
    }
}

/// Invalid, empty, duplicate, and cross-scope input batches never reach the extractor.
#[tokio::test]
async fn invalid_inputs_do_not_call_provider() {
    let sources = [
        message(1, "a"),
        Message {
            scope: 2,
            ..message(2, "b")
        },
    ];
    let store = Store::new(&sources);
    let extractor = Extractor::new(vec![]);
    let memory = manager(store, extractor.clone(), Embedder::default()).await;
    assert!(memory.ingest_many(&[]).await.is_err());
    assert!(memory.ingest_many(&sources).await.is_err());
    assert!(
        memory
            .ingest_many(&[sources[0].clone(), sources[0].clone()])
            .await
            .is_err()
    );
    assert!(memory.ingest(&sources[0]).summary(0).await.is_err());
    assert_eq!(extractor.calls.load(Ordering::SeqCst), 0);
}
