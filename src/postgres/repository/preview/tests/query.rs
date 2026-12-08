use super::super::*;

/// Source resolution is a scoped, bound read without row locks or schema mutations.
#[test]
fn resolution_query_is_read_only_and_scoped() {
    let sources = [EvidenceSubmission::new("source", "text").unwrap()];
    let plan = source_query(&("user".into(), "agent".into()), &sources)
        .plan()
        .unwrap();
    assert!(plan.sql.starts_with("SELECT "));
    assert!(plan.sql.contains("user_key = $1"), "{}", plan.sql);
    assert!(plan.sql.contains("agent_key = $2"), "{}", plan.sql);
    assert!(plan.sql.contains("evidence_key IN ($3)"), "{}", plan.sql);
    assert!(!plan.sql.contains("FOR UPDATE"));
    assert!(!plan.sql.contains("source"));
}

/// PostgreSQL precision is matched on either side of its epoch without inventing source times.
#[test]
fn source_time_matches_postgres_precision() {
    for (input, expected) in [
        (
            "2025-01-01T00:00:00.123456789Z",
            "2025-01-01T00:00:00.123456Z",
        ),
        ("1999-12-31T23:59:59.999999789Z", "2000-01-01T00:00:00Z"),
        (
            "1970-01-01T00:00:00.123456789Z",
            "1970-01-01T00:00:00.123457Z",
        ),
    ] {
        let input = chrono::DateTime::parse_from_rfc3339(input)
            .unwrap()
            .to_utc();
        let expected = chrono::DateTime::parse_from_rfc3339(expected)
            .unwrap()
            .to_utc();
        assert_eq!(
            crate::postgres::evidence::postgres_observed_at(input).unwrap(),
            expected
        );
    }
}
