use mool as db;

use super::models::{RecallEventRow, RecallStatsRow};

/// Adds the optional recall event log and rebuildable statistics table.
///
/// Pass this contribution to [`mool::SchemaBuilder::extend`] after the base
/// [`crate::postgres::memory_schema`] contribution.
pub fn memory_recall_schema(schema: db::SchemaBuilder) -> db::SchemaBuilder {
    schema
        .model::<RecallEventRow>()
        .model::<RecallStatsRow>()
        .extend_table("evimora_recall_events", event_schema)
        .extend_table("evimora_recall_stats", stats_schema)
        .opaque(
            "CREATE INDEX evimora_recall_events_pending_idx \
                 ON evimora_recall_events (occurred_at, id) \
                 WHERE aggregated_at IS NULL",
        )
        .opaque(
            "CREATE INDEX evimora_recall_events_occurred_brin_idx \
                 ON evimora_recall_events USING BRIN (occurred_at)",
        )
}

fn event_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .index(unique_index(
            "evimora_recall_events_identity_key",
            &["user_key", "agent_key", "recall_id", "memory_id", "kind"],
        ))
        .foreign_key_columns_with(
            &["user_key", "agent_key", "memory_id"],
            "evimora_memories",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .foreign_key_columns_with(
            &["user_key", "agent_key", "correction_evidence_id"],
            "evimora_evidence",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .index(index(
            "evimora_recall_events_history_idx",
            &["user_key", "agent_key", "memory_id", "occurred_at"],
        ))
        .check(
            "evimora_recall_events_kind_check",
            "kind IN ('retrieved', 'accepted', 'used', 'dismissed', 'corrected')",
        )
        .check(
            "evimora_recall_events_probability_check",
            "sample_probability > 0 AND sample_probability <= 1",
        )
        .check(
            "evimora_recall_events_rank_check",
            "(kind = 'retrieved' AND rank IS NOT NULL AND rank > 0) OR \
             (kind <> 'retrieved' AND rank IS NULL)",
        )
        .check(
            "evimora_recall_events_correction_check",
            "(kind = 'corrected' AND correction_evidence_id IS NOT NULL) OR \
             (kind <> 'corrected' AND correction_evidence_id IS NULL)",
        )
        .check(
            "evimora_recall_events_explicit_probability_check",
            "kind = 'retrieved' OR sample_probability = 1.0",
        )
}

fn stats_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .foreign_key_columns_with(
            &["user_key", "agent_key", "memory_id"],
            "evimora_memories",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .index(index(
            "evimora_recall_stats_scope_idx",
            &["user_key", "agent_key"],
        ))
        .check(
            "evimora_recall_stats_counts_check",
            "sampled_retrieved_count >= 0 AND estimated_retrieved_count >= 0 AND \
             accepted_count >= 0 AND used_count >= 0 AND dismissed_count >= 0 AND \
             corrected_count >= 0",
        )
        .check(
            "evimora_recall_stats_mass_check",
            "decayed_use_mass >= 0 AND decayed_use_mass <> 'NaN'::double precision AND \
             decayed_use_mass < 'Infinity'::double precision AND \
             estimated_retrieved_count <> 'NaN'::double precision AND \
             estimated_retrieved_count < 'Infinity'::double precision",
        )
}

fn index(name: &str, columns: &[&str]) -> db::schema::Index {
    db::schema::Index::columns(columns.iter().copied()).named(name)
}

fn unique_index(name: &str, columns: &[&str]) -> db::schema::Index {
    index(name, columns).unique()
}

#[cfg(test)]
mod tests;
