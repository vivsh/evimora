use super::super::*;

/// Keyset listing binds both partitions and cursor, limits lookahead, and ignores visibility flags.
#[test]
fn scoped_keyset_query() {
    let request = ListRequest::new()
        .limit(2)
        .after(MemoryCursor::Id(MemoryId::new()));
    let plan = list_query(&("user".into(), "agent".into()), &request)
        .unwrap()
        .plan()
        .unwrap();
    assert!(plan.sql.contains("user_key ="), "{}", plan.sql);
    assert!(plan.sql.contains("agent_key ="), "{}", plan.sql);
    assert!(plan.sql.contains("id >"), "{}", plan.sql);
    assert!(plan.sql.contains("ORDER BY"), "{}", plan.sql);
    assert!(plan.sql.contains("LIMIT 3"), "{}", plan.sql);
    assert_eq!(plan.sql.matches("stale =").count(), 2, "{}", plan.sql);
    assert!(!plan.sql.contains("current_for_retrieval ="));
    assert!(!plan.sql.contains("FOR UPDATE"));
    assert!(!plan.sql.contains("COUNT("));
}

/// Including stale claims removes both lifecycle predicates but keeps scoped source validity.
#[test]
fn stale_inventory_retains_scope() {
    let request = ListRequest::new().include_stale(true);
    let plan = list_query(&("user".into(), "agent".into()), &request)
        .unwrap()
        .plan()
        .unwrap();
    assert!(!plan.sql.contains("stale ="));
    assert_eq!(plan.sql.matches("user_key =").count(), 2);
    assert_eq!(plan.sql.matches("agent_key =").count(), 2);
    assert!(plan.sql.contains("evidence_id IN"), "{}", plan.sql);
}

/// Every ordering uses matching exclusive predicates and deterministic same-direction tie-breakers.
#[test]
fn all_sort_plans_and_cursor_roundtrips() {
    let id = MemoryId::new();
    let created_at = chrono::Utc::now();
    for (sort, cursor, order, predicate) in [
        (MemorySort::IdAsc, MemoryCursor::Id(id), "id ASC", "id >"),
        (MemorySort::IdDesc, MemoryCursor::Id(id), "id DESC", "id <"),
        (
            MemorySort::CreatedAtAsc,
            MemoryCursor::CreatedAt { created_at, id },
            "created_at ASC, evimora_memories.id ASC",
            "created_at >",
        ),
        (
            MemorySort::CreatedAtDesc,
            MemoryCursor::CreatedAt { created_at, id },
            "created_at DESC, evimora_memories.id DESC",
            "created_at <",
        ),
    ] {
        let cursor: MemoryCursor =
            serde_json::from_value(serde_json::to_value(cursor).unwrap()).unwrap();
        let request = ListRequest::new().sort(sort).after(cursor).limit(2);
        let plan = list_query(&("u".into(), "a".into()), &request)
            .unwrap()
            .plan()
            .unwrap();
        assert!(plan.sql.contains(order), "{}", plan.sql);
        assert!(plan.sql.contains(predicate), "{}", plan.sql);
        assert_eq!(plan.sql.matches("stale =").count(), 2);
        assert_eq!(plan.sql.matches("user_key =").count(), 2);
        assert!(plan.sql.contains("LIMIT 3"));
        if matches!(cursor, MemoryCursor::CreatedAt { .. }) {
            assert!(plan.sql.contains(" OR "));
            assert!(plan.sql.contains("created_at ="));
        }
    }
}

/// A cursor from a different sort field fails before query execution, never silently changes order.
#[test]
fn incompatible_cursor_field_is_rejected() {
    let id = MemoryId::new();
    let scope = ("u".into(), "a".into());
    let request = ListRequest::new()
        .sort(MemorySort::CreatedAtDesc)
        .after(MemoryCursor::Id(id));
    assert!(list_query(&scope, &request).is_err());
    let request = ListRequest::new().after(MemoryCursor::CreatedAt {
        created_at: chrono::Utc::now(),
        id,
    });
    assert!(list_query(&scope, &request).is_err());
}
