use evimora_eval::{
    LoadFixture, LoadPhase, LoadRun, ReplayPolicy, ScopeBand, default_replay, run_load, run_replay,
};

/// The normal search path returns the expected context throughout a live evidence replay.
#[tokio::test]
#[ignore = "requires EVIMORA_EVAL_DATABASE_URL with pgvector and CREATE SCHEMA privileges"]
async fn replay_preserves_relevance_and_evidence_lifecycle() {
    let database_url = std::env::var("EVIMORA_EVAL_DATABASE_URL").expect("isolated test database");
    let steps = default_replay().expect("fixture");
    let report = run_replay(&database_url, &steps)
        .await
        .expect("successful replay");
    let results: Vec<_> = report
        .observations
        .iter()
        .filter(|observation| observation.policy == ReplayPolicy::Default)
        .collect();
    assert_eq!(results.len(), 10);
    for result in results {
        assert!(
            result.context_recall.is_none_or(|recall| recall == 1.0),
            "{}",
            result.id
        );
        assert!(result.forbidden_context.is_empty(), "{}", result.id);
        assert!(!result.unsupported_context, "{}", result.id);
    }
}

/// Scheduled reads and writes are counted even when customers share the same pool.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires EVIMORA_EVAL_DATABASE_URL with pgvector and CREATE SCHEMA privileges"]
async fn load_exercises_public_reads_and_writes() {
    let database_url = std::env::var("EVIMORA_EVAL_DATABASE_URL").expect("isolated test database");
    let fixture = LoadFixture {
        seed: 42,
        scope_bands: vec![ScopeBand {
            scopes: 3,
            claims_per_scope: 16,
        }],
        hot_scope_percent: 20,
    };
    let run = LoadRun {
        phases: vec![LoadPhase {
            name: "mixed".into(),
            seconds: 1,
            deadline_ms: None,
            searches_per_second: 30,
            ingestion_batches_per_second: 2,
            reconciliations_per_second: 2,
            invalidations_per_second: 1,
        }],
        request_deadline_ms: 5_000,
        max_in_flight: 32,
        pool_connections: 4,
        explicit_recency: false,
    };
    let report = run_load(&database_url, fixture, run)
        .await
        .expect("successful load fixture");
    assert_eq!(report.seeded_claims, 48);
    let phase = &report.phases[0];
    assert_eq!(phase.search.offered, 30);
    assert_eq!(phase.search.completed, 30);
    assert_eq!(phase.operations["ingest"].offered, 2);
    assert_eq!(phase.operations["reconcile"].offered, 2);
    assert_eq!(phase.operations["invalidate"].completed, 1);
}
