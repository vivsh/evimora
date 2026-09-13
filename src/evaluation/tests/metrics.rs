use super::super::*;

/// Verifies the report computes retrieval, unsupported-claim, and latency metrics.
#[test]
fn evaluation_report_aggregates_quality_and_latency() {
    let id = uuid::Uuid::now_v7();
    let observation = EvaluationObservation {
        expected_claims: vec!["claim".to_owned()],
        extracted_claims: vec!["claim".to_owned()],
        unsupported_claims: 0,
        duplicate_claims: 0,
        expected_relations: Vec::new(),
        actual_relations: Vec::new(),
        relevant_memory_ids: vec![id],
        retrieved_memory_ids: vec![id],
        temporal_correct: Some(true),
        abstention_correct: None,
        context_tokens: 20,
        llm_calls: 1,
        llm_tokens: 100,
        reconciliation_attempted: false,
        reconciliation_queue_lag_ms: None,
        searchable_latency_ms: 50.0,
        reconciled_latency_ms: None,
        search_latency_ms: 10.0,
        exact_vector_ids: vec![id],
        hnsw_vector_ids: vec![id],
        storage_bytes: Some(1_000),
        stored_claims: Some(10),
    };
    let report = MemoryEvaluationReport::from_observations(&[observation]);

    assert_eq!(report.extraction_precision, 1.0);
    assert_eq!(report.retrieval_recall_at_k, 1.0);
    assert_eq!(report.search_p99_ms, 10.0);
}

/// Verifies context selection, explicit outcomes, conflicts, and telemetry stay separate.
#[test]
fn context_report_aggregates_budget_and_feedback_metrics() {
    let first = uuid::Uuid::now_v7();
    let second = uuid::Uuid::now_v7();
    let irrelevant = uuid::Uuid::now_v7();
    let observation = ContextEvaluationObservation {
        relevant_memory_ids: vec![first, second],
        retrieved_relevant_memory_ids: vec![first, second],
        selected_memory_ids: vec![first, second],
        accepted_memory_ids: vec![first, irrelevant],
        used_memory_ids: vec![second],
        conflict_groups: vec![vec![first, second]],
        selected_with_provenance: 2,
        rendered_characters: 120,
        rendered_tokens: Some(30),
        assembly_cpu_micros: 80.0,
        assembly_allocations: Some(4),
        telemetry_event_rows: 3,
        telemetry_storage_bytes: Some(900),
    };
    let report = ContextEvaluationReport::from_observations(&[observation]);

    assert_eq!(report.context_selection_recall, 1.0);
    assert_eq!(report.accepted_precision, 0.5);
    assert_eq!(report.used_precision, 1.0);
    assert_eq!(report.conflict_group_preservation, 1.0);
    assert_eq!(report.provenance_preservation, 1.0);
    assert_eq!(report.telemetry_event_rows, 3);
}
