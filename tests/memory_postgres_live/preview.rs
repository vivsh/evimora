use super::*;
use evimora::postgres::PostgresStoreError;
use evimora::{Extraction, MemoryManagerError, PreviewStore};
use serde_json::{Value, json};
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Value>>>);

#[async_trait]
impl MemoryExtractor for Recorder {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }
    async fn extract(&self, request: ExtractionRequest<'_>) -> Result<Extraction, ProviderError> {
        self.0.lock().unwrap().push(json!({
            "evidence": request.evidences.iter().map(|e| json!({"content":e.content,"at":e.observed_at})).collect::<Vec<_>>(),
            "indices": request.extract_indices, "previous": request.previous_summary,
            "summary_limit": request.summary_max_bytes, "schema":request.schema(),
            "limit":request.max_memories, "target":request.memory_token_target,
        }));
        Ok(Extraction {
            memories: request
                .extract_indices
                .iter()
                .filter(|&&i| request.evidences[i].content != "zero")
                .map(|&i| ExtractedMemory {
                    evidence_index: i,
                    content: request.evidences[i].content.into(),
                    kind: MemoryKind::Fact,
                    temporal: Default::default(),
                    entities: Some(vec![]),
                    metadata: json!({}),
                })
                .collect(),
            summary: request.summary_max_bytes.map(|_| "Summary".into()),
        })
    }
}

/// Uses explicit original source times, as required for unaccepted application submissions.
fn submission(key: &str, text: &str) -> EvidenceSubmission {
    EvidenceSubmission::new(key, text)
        .unwrap()
        .with_observed_at(timestamp("2025-01-01T00:00:00.123456789Z"))
}

/// Seeds both positive and zero-claim completion, leaving one accepted source unprocessed.
async fn seed(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
    sources: &[EvidenceSubmission],
) -> Vec<StoredEvidence> {
    let mut accepted = Vec::new();
    for source in sources {
        accepted.push(manager.store().accept(scope, source.clone()).await.unwrap());
    }
    manager.ingest_many(&accepted[..2]).await.unwrap();
    accepted
}

/// Opens a pool that rejects SQL writes; it holds no transaction across extraction calls.
async fn read_only_pool(schema: &str) -> db::DbPool {
    let database_url = std::env::var("MEMORY_POSTGRES_DATABASE_URL").unwrap();
    postgres::connect(
        &database_url,
        2,
        &[
            ("search_path", &format!("{schema},public")),
            ("default_transaction_read_only", "on"),
        ],
    )
    .await
    .unwrap()
}

/// Captures every Evimora table, including completion, scope revision and retrieval projections.
async fn snapshot(pool: &db::DbPool) -> Vec<(String, Vec<Value>)> {
    let tables = db::query(
        "SELECT tablename FROM pg_tables WHERE schemaname = current_schema() ORDER BY tablename",
    )
    .all::<(String,)>(&mut pool.clone())
    .await
    .unwrap();
    let mut result = Vec::new();
    for (table,) in tables {
        assert!(table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'));
        let rows = db::query(&format!(
            "SELECT to_jsonb(t) FROM {table} t ORDER BY to_jsonb(t)::text"
        ))
        .all::<(Value,)>(&mut pool.clone())
        .await
        .unwrap();
        result.push((table, rows.into_iter().map(|(value,)| value).collect()));
    }
    result
}

/// Read-only unaccepted preview matches live requests, preserves zero completion, and changes no tables.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn read_only_preview_matches_ingestion() {
    let (pool, schema) = test_database().await;
    let scope = ("user".into(), "agent".into());
    let sources = [
        submission("old", "old"),
        submission("zero", "zero"),
        submission("pending", "pending"),
    ];
    let recorder = Recorder::default();
    let full = MemoryManager::builder(store(&pool))
        .memory_extractor(recorder.clone())
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let mut accepted = seed(&full, &scope, &sources).await;
    let mut submissions = sources.to_vec();
    submissions.push(submission("missing", "missing"));
    // Existing acceptance keeps its canonical observation time, ignoring a new timestamp.
    submissions[0] = submissions[0]
        .clone()
        .with_observed_at(timestamp("2026-01-01T00:00:00Z"));
    let read_only = read_only_pool(&schema).await;
    let light = MemoryManager::builder(store(&read_only))
        .memory_extractor(recorder.clone())
        .build_preview()
        .await
        .unwrap();
    assert_read_only(&light, &pool, &scope, &submissions, &accepted, &recorder).await;
    accepted.push(
        full.store()
            .accept(&scope, submissions[3].clone())
            .await
            .unwrap(),
    );
    run_accepted(&full, &accepted).await;
    assert_parity(&recorder);
    drop(read_only);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Runs accepted preview followed by publication at the exact same completion snapshot.
async fn run_accepted(full: &MemoryManager<PostgresStore>, accepted: &[StoredEvidence]) {
    full.ingest_many(accepted)
        .summary(100)
        .previous_summary(Some("  continuity  "))
        .preview_unprocessed()
        .await
        .unwrap();
    full.ingest_many(accepted)
        .summary(100)
        .previous_summary(Some("  continuity  "))
        .await
        .unwrap();
}

/// Verifies preview and guarded full operations against a read-only pool and a full table snapshot.
async fn assert_read_only(
    light: &MemoryManager<PostgresStore>,
    pool: &db::DbPool,
    scope: &(String, String),
    submissions: &[EvidenceSubmission],
    accepted: &[StoredEvidence],
    recorder: &Recorder,
) {
    let before = snapshot(pool).await;
    recorder.0.lock().unwrap().clear();
    let preview = light
        .preview_sources(scope, submissions)
        .summary(100)
        .previous_summary(Some("  continuity  "))
        .await
        .unwrap();
    assert_eq!(
        preview
            .memories
            .iter()
            .map(|c| c.evidence_index)
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert!(light.reconcile(scope, &[]).await.is_err());
    assert!(light.search(scope, "text").await.is_err());
    assert!(light.ingest_many(accepted).await.is_err());
    assert_eq!(snapshot(pool).await, before);
}

/// Checks complete extractor request equivalence, not just the claim counts.
fn assert_parity(recorder: &Recorder) {
    let requests = recorder.0.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1], requests[2]);
    assert_eq!(requests[0]["previous"], json!("  continuity  "));
    assert_eq!(requests[0]["indices"], json!([2, 3]));
}

/// Completion-aware summary still runs for all-processed input, and native keys stay scope-isolated.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn scope_isolation_and_completed_summary() {
    let (pool, schema) = test_database().await;
    let scope = ("user".into(), "agent".into());
    let recorder = Recorder::default();
    let full = MemoryManager::builder(store(&pool))
        .memory_extractor(recorder.clone())
        .embedding_provider(Embedder)
        .build()
        .await
        .unwrap();
    let sources = [submission("old", "old"), submission("zero", "zero")];
    let accepted = seed(&full, &scope, &sources).await;
    recorder.0.lock().unwrap().clear();
    assert!(
        full.preview_sources(&scope, &sources)
            .await
            .unwrap()
            .memories
            .is_empty()
    );
    assert!(recorder.0.lock().unwrap().is_empty());
    let output = full
        .preview_sources(&scope, &sources)
        .summary(100)
        .await
        .unwrap();
    assert!(output.memories.is_empty() && output.summary.is_some());
    full.ingest_many(&accepted)
        .summary(100)
        .preview_unprocessed()
        .await
        .unwrap();
    {
        let requests = recorder.0.lock().unwrap();
        assert_eq!(requests[0], requests[1]);
    }
    assert_scope_isolation(&full).await;
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// The same stable key in another user or agent scope must not inherit completion or payload.
async fn assert_scope_isolation(full: &MemoryManager<PostgresStore>) {
    for other in [
        ("other-user".into(), "agent".into()),
        ("user".into(), "other-agent".into()),
    ] {
        let output = full
            .preview_sources(&other, &[submission("old", "different")])
            .await
            .unwrap();
        assert_eq!(output.memories[0].content, "different");
        assert!(full.store().get(&other, "old").await.unwrap().is_none());
    }
}

/// Invalid submissions and stale sources fail before quota consumption, matching acceptance identity rules.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn source_validation_precedes_extraction() {
    let (pool, schema) = test_database().await;
    let scope = ("user".into(), "agent".into());
    let backend = store(&pool);
    backend
        .accept(&scope, submission("key", "original"))
        .await
        .unwrap();
    assert!(matches!(
        backend.accept(&scope, submission("key", "changed")).await,
        Err(PostgresStoreError::EvidenceKeyConflict)
    ));
    let recorder = Recorder::default();
    let light = MemoryManager::builder(backend.clone())
        .memory_extractor(recorder.clone())
        .build_preview()
        .await
        .unwrap();
    let before = snapshot(&pool).await;
    assert_invalid_submissions(&light, &scope).await;
    assert_eq!(snapshot(&pool).await, before);
    backend.mark_stale(&scope, "key").await.unwrap();
    assert!(matches!(
        light
            .preview_sources(&scope, &[submission("key", "original")])
            .await,
        Err(MemoryManagerError::Store(PostgresStoreError::EvidenceStale))
    ));
    assert!(recorder.0.lock().unwrap().is_empty());
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Rejects changed content, repeated keys, unspecified new-source time and malformed scope/metadata.
async fn assert_invalid_submissions(
    light: &MemoryManager<PostgresStore>,
    scope: &(String, String),
) {
    assert!(matches!(
        light
            .preview_sources(scope, &[submission("key", "changed")])
            .await,
        Err(MemoryManagerError::Store(
            PostgresStoreError::EvidenceKeyConflict
        ))
    ));
    for sources in [
        vec![submission("key", "original"), submission("key", "original")],
        vec![EvidenceSubmission::new("missing", "text").unwrap()],
        vec![submission("missing", "text").with_metadata(json!([]))],
    ] {
        assert!(light.preview_sources(scope, &sources).await.is_err());
    }
    assert!(
        light
            .preview_sources(
                &("".into(), "agent".into()),
                &[submission("key", "original")]
            )
            .await
            .is_err()
    );
}

/// Lightweight construction validates stored content/schema profiles without weakening full embedding checks.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn preview_profile_validation() {
    let (pool, schema) = test_database().await;
    let backend = store(&pool);
    let mut wrong = evimora::ContentProfile::of::<String>().unwrap();
    wrong.revision = "incompatible".into();
    assert!(matches!(
        backend.validate_preview(&wrong).await,
        Err(PostgresStoreError::Content(_))
    ));
    let mut embedding = Embedder.profile();
    embedding.revision = "incompatible".into();
    assert!(
        evimora::MemoryStore::validate(
            &backend,
            &embedding,
            &evimora::ContentProfile::of::<String>().unwrap()
        )
        .await
        .is_err()
    );
    execute_sql(
        &pool,
        "UPDATE evimora_profile SET content_revision = 'incompatible'",
    )
    .await;
    assert!(
        MemoryManager::builder(backend.clone())
            .memory_extractor(Recorder::default())
            .build_preview()
            .await
            .is_err()
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}
