use super::super::*;

/// Verifies one schema extension owns exactly the fixed seven-table family.
#[test]
fn memory_schema_registers_fixed_table_family() {
    let profile = MemoryProfile::new(
        "model",
        "r1",
        3,
        "document-v1",
        "extract-v1",
        "reconcile-v1",
    );
    let schema = db::schema().extend(memory_schema(profile)).build().unwrap();

    assert_eq!(schema.tables.len(), 7);
    assert!(schema.tables.contains_key("evimora_evidence"));
    assert!(schema.tables.contains_key("evimora_relations"));
    assert!(schema.extensions.contains_key("vector"));
    for table in schema.tables.values() {
        assert!(table.columns.iter().all(|column| {
            !column.name.contains("lease")
                && !column.name.starts_with("processing_")
                && !column.name.starts_with("reconciliation_")
                && column.name != "error_code"
        }));
    }
}

/// Verifies generated text search and specialized current indexes remain migration-owned.
#[test]
fn memory_schema_registers_generated_and_opaque_indexes() {
    let profile = MemoryProfile::new(
        "model",
        "r1",
        1536,
        "document-v1",
        "extract-v1",
        "reconcile-v1",
    );
    let schema = db::schema().extend(memory_schema(profile)).build().unwrap();
    let memories = &schema.tables["evimora_memories"];

    assert!(
        memories
            .columns
            .iter()
            .any(|column| column.name == "search_vector")
    );
    assert!(
        memories.indexes.iter().any(
            |index| index.name == "evimora_memories_current_embedding_idx" && index.is_opaque()
        )
    );
}

/// Verifies the registered schema lowers to replayable PostgreSQL migration SQL.
#[test]
fn memory_schema_lowers_to_postgres_migration() {
    let profile = MemoryProfile::new(
        "model",
        "r1",
        1536,
        "document-v1",
        "extract-v1",
        "reconcile-v1",
    );
    let schema = db::schema().extend(memory_schema(profile)).build().unwrap();
    let planner = db::gaman::core::OfflinePlanner::new(db::gaman::core::Dialect::Postgres);
    let pending = planner.make_migration(schema.clone(), &[]).unwrap_err();
    let db::gaman::core::OfflineError::NeedsInput(clarifications) = pending else {
        panic!("opaque indexes should require explicit migration acceptance");
    };
    let decisions = clarifications
        .into_iter()
        .map(|clarification| db::gaman::core::Decision {
            clarification_id: clarification.id,
            answer: db::gaman::core::Answer::AcceptRisk,
        })
        .collect::<Vec<_>>();
    let migration = planner
        .make_migration(schema, &decisions)
        .unwrap()
        .expect("memory schema must create an initial migration");
    let sql = planner.sql_migrate(&[migration]).unwrap().join("\n");

    assert!(sql.contains("CREATE EXTENSION"));
    assert!(sql.contains("evimora_memories_current_embedding_idx"));
    assert!(sql.contains("ON DELETE CASCADE"));
    assert!(sql.contains("GENERATED ALWAYS AS"));
}
