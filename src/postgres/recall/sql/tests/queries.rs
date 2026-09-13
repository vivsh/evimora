use super::super::*;

/// Verifies pruning returns every deleted event so its result is a row count.
#[test]
fn prune_query_does_not_collapse_deleted_memories() {
    assert!(DELETE_PRUNABLE_EVENTS.contains("RETURNING memory_id"));
    assert!(!DELETE_PRUNABLE_EVENTS.contains("DISTINCT"));
}

/// Verifies pending aggregation uses lock-skipping ownership in stable order.
#[test]
fn pending_query_uses_skip_locked() {
    assert!(CLAIM_PENDING_EVENTS.contains("ORDER BY occurred_at, id"));
    assert!(CLAIM_PENDING_EVENTS.contains("FOR UPDATE SKIP LOCKED"));
}

/// Verifies retention claims are bounded and lock-skipping before deletion.
#[test]
fn retention_query_claims_before_deletion() {
    assert!(CLAIM_PRUNABLE_EVENTS.contains("LIMIT :batch_limit"));
    assert!(CLAIM_PRUNABLE_EVENTS.contains("FOR UPDATE SKIP LOCKED"));
}

/// Verifies the advisory-lock statement keeps typed named-array binding.
#[test]
fn memory_lock_query_accepts_named_uuid_array() {
    let statement = mool::query(LOCK_MEMORY_STATS)
        .bind("memory_ids", vec![uuid::Uuid::now_v7()])
        .to_statement();

    assert!(statement.is_ok());
}
