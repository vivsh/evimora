use super::super::*;
use crate::postgres::{MemoryProfile, memory_schema};

#[derive(Debug, Clone, db::Model)]
#[table(name = "evimora_evidence")]
struct EvidenceStub {
    #[column(primary_key)]
    id: uuid::Uuid,
    user_key: String,
    agent_key: String,
}

#[derive(Debug, Clone, db::Model)]
#[table(name = "evimora_memories")]
struct MemoryStub {
    #[column(primary_key)]
    id: uuid::Uuid,
    user_key: String,
    agent_key: String,
}

/// Verifies the optional extension contributes only its two telemetry tables.
#[test]
fn recall_schema_adds_exactly_two_tables() {
    let base = db::schema()
        .model::<EvidenceStub>()
        .model::<MemoryStub>()
        .extend_table("evimora_evidence", |table| {
            table.index(unique_index(
                "evimora_evidence_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .extend_table("evimora_memories", |table| {
            table.index(unique_index(
                "evimora_memories_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .build()
        .expect("valid base schema");
    let extended = db::schema()
        .model::<EvidenceStub>()
        .model::<MemoryStub>()
        .extend_table("evimora_evidence", |table| {
            table.index(unique_index(
                "evimora_evidence_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .extend_table("evimora_memories", |table| {
            table.index(unique_index(
                "evimora_memories_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .extend(memory_recall_schema)
        .build()
        .expect("valid recall schema");

    assert_eq!(extended.tables.len(), base.tables.len() + 2);
    assert!(extended.tables.contains_key("evimora_recall_events"));
    assert!(extended.tables.contains_key("evimora_recall_stats"));
}

/// Verifies the event table owns idempotency, scope, and field-consistency constraints.
#[test]
fn recall_schema_registers_event_contract() {
    let schema = db::schema()
        .model::<EvidenceStub>()
        .model::<MemoryStub>()
        .extend_table("evimora_evidence", |table| {
            table.index(unique_index(
                "evimora_evidence_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .extend_table("evimora_memories", |table| {
            table.index(unique_index(
                "evimora_memories_scope_id_key",
                &["user_key", "agent_key", "id"],
            ))
        })
        .extend(memory_recall_schema)
        .build()
        .expect("valid recall schema");
    let events = &schema.tables["evimora_recall_events"];

    assert!(
        events
            .indexes
            .iter()
            .any(|index| { index.name == "evimora_recall_events_identity_key" && index.unique })
    );
    assert!(events.constraints.iter().any(|constraint| {
        constraint.name() == "evimora_recall_events_explicit_probability_check"
    }));
}

/// Verifies recall composes additively with the real seven-table memory schema.
#[test]
fn recall_schema_composes_with_real_memory_family() {
    let profile = memory_profile();
    let base = db::schema()
        .extend(memory_schema(profile.clone()))
        .build()
        .expect("valid memory schema");
    let extended = db::schema()
        .extend(memory_schema(profile))
        .extend(memory_recall_schema)
        .build()
        .expect("valid memory and recall schema");

    assert_eq!(base.tables.len(), 7);
    assert_eq!(extended.tables.len(), 9);
    assert!(extended.tables.contains_key("evimora_recall_events"));
    assert!(extended.tables.contains_key("evimora_recall_stats"));
}

/// Verifies the memory-v2 to recall migration creates only optional telemetry objects.
#[test]
fn recall_migration_does_not_mutate_base_memory_tables() {
    let profile = memory_profile();
    let base = db::schema()
        .extend(memory_schema(profile.clone()))
        .build()
        .expect("valid memory schema");
    let desired = db::schema()
        .extend(memory_schema(profile))
        .extend(memory_recall_schema)
        .build()
        .expect("valid memory and recall schema");
    let empty = db::gaman::core::OfflinePlanner::new(db::gaman::core::Dialect::Postgres);
    let initial = make_reviewed_migration(&empty, base);
    let planner = db::gaman::core::OfflinePlanner::new(db::gaman::core::Dialect::Postgres)
        .from_migrations(vec![initial]);
    let recall = make_reviewed_migration(&planner, desired);
    let sql = planner
        .sql_migrate(&[recall])
        .expect("recall migration SQL")
        .join("\n");

    assert!(sql.contains("evimora_recall_events"));
    assert!(sql.contains("evimora_recall_stats"));
    assert!(!sql.contains("DROP "));
    for table in base_table_names() {
        assert!(!sql.contains(&format!("ALTER TABLE {table}")));
        assert!(!sql.contains(&format!("ALTER TABLE \"{table}\"")));
    }
}

fn memory_profile() -> MemoryProfile {
    MemoryProfile::new(
        "model",
        "r1",
        3,
        "document-v1",
        "extract-v1",
        "reconcile-v1",
    )
}

fn make_reviewed_migration(
    planner: &db::gaman::core::OfflinePlanner,
    schema: db::gaman::schema::Schema,
) -> db::gaman::Migration {
    let pending = planner
        .make_migration(schema.clone(), &[])
        .expect_err("opaque indexes require review");
    let db::gaman::core::OfflineError::NeedsInput(clarifications) = pending else {
        panic!("expected opaque-index review");
    };
    let decisions = clarifications
        .into_iter()
        .map(|clarification| db::gaman::core::Decision {
            clarification_id: clarification.id,
            answer: db::gaman::core::Answer::AcceptRisk,
        })
        .collect::<Vec<_>>();
    planner
        .make_migration(schema, &decisions)
        .expect("reviewed migration")
        .expect("non-empty migration")
}

fn base_table_names() -> [&'static str; 7] {
    [
        "evimora_evidence",
        "evimora_memories",
        "evimora_entities",
        "evimora_memory_entities",
        "evimora_relations",
        "evimora_scopes",
        "evimora_profile",
    ]
}
