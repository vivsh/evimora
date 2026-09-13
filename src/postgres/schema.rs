use mool as db;

use super::models::{
    EntityRow, EvidenceRow, MemoryEntityRow, MemoryProfileRow, MemoryRelationRow, MemoryRow,
    MemoryScopeRow,
};

/// Desired singleton database profile registered with the memory schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryProfile {
    /// Memory schema contract revision.
    pub schema_version: i32,
    /// Authoritative content compatibility identity, independent of operation limits.
    pub content: crate::ContentProfile,
    /// Provider/model name.
    pub embedding_model: String,
    /// Provider deployment or model revision.
    pub embedding_revision: String,
    /// Exact active embedding dimensions.
    pub embedding_dimensions: i32,
    /// Text formatting revision passed to the embedder.
    pub document_format_revision: String,
    /// PostgreSQL text search configuration.
    pub text_search_configuration: String,
    /// Active extraction contract revision.
    pub extractor_revision: String,
    /// Active relation-classification revision.
    pub reconciler_revision: String,
    /// Rebuildable retrieval projection revision.
    pub derived_index_revision: i32,
}

impl MemoryProfile {
    /// Selects a Rust content contract; rejects invalid identity or external schema references.
    pub fn content<C: crate::MemoryContent>(mut self) -> Result<Self, crate::ContentError> {
        self.content = crate::ContentProfile::of::<C>()?;
        Ok(self)
    }

    /// Creates the typed-content v4 cosine-profile defaults around an embedding provider.
    pub fn new(
        embedding_model: impl Into<String>,
        embedding_revision: impl Into<String>,
        embedding_dimensions: i32,
        document_format_revision: impl Into<String>,
        extractor_revision: impl Into<String>,
        reconciler_revision: impl Into<String>,
    ) -> Self {
        Self {
            schema_version: 4,
            content: crate::ContentProfile::default(),
            embedding_model: embedding_model.into(),
            embedding_revision: embedding_revision.into(),
            embedding_dimensions,
            document_format_revision: document_format_revision.into(),
            text_search_configuration: "simple".to_owned(),
            extractor_revision: extractor_revision.into(),
            reconciler_revision: reconciler_revision.into(),
            derived_index_revision: 2,
        }
    }
}

/// Creates Evimora's reusable contribution to an application-owned Mool schema.
///
/// The contribution declares the pgvector extension, fixed table family,
/// constraints, managed profile row, and reviewed specialized indexes. Apply it
/// with [`mool::SchemaBuilder::extend`].
pub fn memory_schema(
    profile: MemoryProfile,
) -> impl FnOnce(db::SchemaBuilder) -> db::SchemaBuilder {
    move |schema| {
        let dimensions = profile.embedding_dimensions;
        let text_config = profile.text_search_configuration.clone();
        schema
            .extension("vector")
            .model::<EvidenceRow>()
            .model::<MemoryRow>()
            .model::<EntityRow>()
            .model::<MemoryEntityRow>()
            .model::<MemoryRelationRow>()
            .model::<MemoryScopeRow>()
            .model::<MemoryProfileRow>()
            .managed_rows::<MemoryProfileRow>([profile_row(profile)])
            .extend_table("evimora_evidence", evidence_schema)
            .extend_table("evimora_memories", move |table| {
                memory_table_schema(table, dimensions, &text_config)
            })
            .extend_table("evimora_entities", entity_schema)
            .extend_table("evimora_memory_entities", memory_entity_schema)
            .extend_table("evimora_relations", memory_relation_schema)
            .extend_table("evimora_scopes", |table| {
                table
                    .check(
                        "evimora_scopes_revision_check",
                        "scope_revision >= 0 AND projection_revision >= 0 AND projection_revision <= scope_revision",
                    )
            })
            .opaque("CREATE INDEX evimora_memories_current_text_idx ON evimora_memories USING GIN (search_vector) WHERE stale = FALSE AND current_for_retrieval = TRUE")
            .opaque(format!("CREATE INDEX evimora_memories_current_embedding_idx ON evimora_memories USING HNSW ((embedding::vector({dimensions})) vector_cosine_ops) WHERE stale = FALSE AND current_for_retrieval = TRUE"))
            .opaque(format!("CREATE INDEX evimora_memories_archive_embedding_idx ON evimora_memories USING HNSW ((embedding::vector({dimensions})) vector_cosine_ops) WHERE stale = FALSE"))
            .opaque("CREATE INDEX evimora_entities_aliases_idx ON evimora_entities USING GIN (aliases)")
    }
}

fn profile_row(profile: MemoryProfile) -> MemoryProfileRow {
    MemoryProfileRow {
        id: 1,
        schema_version: profile.schema_version,
        content_schema_id: profile.content.schema_id,
        content_revision: profile.content.revision,
        content_schema_hash: schema_hash_hex(&profile.content.schema_hash),
        embedding_model: profile.embedding_model,
        embedding_revision: profile.embedding_revision,
        embedding_dimensions: profile.embedding_dimensions,
        document_format_revision: profile.document_format_revision,
        distance_metric: "cosine".to_owned(),
        text_search_configuration: profile.text_search_configuration,
        extractor_revision: profile.extractor_revision,
        reconciler_revision: profile.reconciler_revision,
        derived_index_revision: profile.derived_index_revision,
    }
}

/// Uses a scalar hex fingerprint because managed-row JSON arrays are not PostgreSQL bytea literals.
pub(super) fn schema_hash_hex(hash: &[u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn evidence_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .index(unique_index(
            "evimora_evidence_scope_key_key",
            &["user_key", "agent_key", "evidence_key"],
        ))
        .index(unique_index(
            "evimora_evidence_scope_id_key",
            &["user_key", "agent_key", "id"],
        ))
        .index(index(
            "evimora_evidence_scope_hash_idx",
            &["user_key", "agent_key", "content_hash"],
        ))
}

fn memory_table_schema(
    table: db::schema::TableBuilder,
    dimensions: i32,
    text_config: &str,
) -> db::schema::TableBuilder {
    let escaped_text_config = text_config.replace('\'', "''");
    let generated = format!("to_tsvector(CAST('{escaped_text_config}' AS regconfig), text)");
    table
        .column("search_vector", "tsvector", |column| {
            column
                .generated(generated)
                .generated_storage(db::schema::GeneratedStorage::Stored)
        })
        .index(unique_index(
            "evimora_memories_evidence_position_key",
            &["evidence_id", "position"],
        ))
        .index(unique_index(
            "evimora_memories_scope_id_key",
            &["user_key", "agent_key", "id"],
        ))
        .foreign_key_columns_with(
            &["user_key", "agent_key", "evidence_id"],
            "evimora_evidence",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .check(
            "evimora_memories_embedding_dimensions_check",
            format!("vector_dims(embedding) = {dimensions}"),
        )
        .index(index(
            "evimora_memories_scope_hash_idx",
            &["user_key", "agent_key", "content_hash"],
        ))
        .index(index(
            "evimora_memories_temporal_idx",
            &["user_key", "agent_key", "valid_from", "valid_until"],
        ))
        .index(index(
            "evimora_memories_event_idx",
            &["user_key", "agent_key", "event_at"],
        ))
}

fn entity_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .index(unique_index(
            "evimora_entities_scope_key_key",
            &["user_key", "agent_key", "entity_key"],
        ))
        .index(unique_index(
            "evimora_entities_scope_id_key",
            &["user_key", "agent_key", "id"],
        ))
}

fn memory_entity_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .foreign_key_columns_with(
            &["user_key", "agent_key", "memory_id"],
            "evimora_memories",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .foreign_key_columns_with(
            &["user_key", "agent_key", "entity_id"],
            "evimora_entities",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .index(index(
            "evimora_memory_entities_reverse_idx",
            &["entity_id", "memory_id"],
        ))
}

fn memory_relation_schema(table: db::schema::TableBuilder) -> db::schema::TableBuilder {
    table
        .foreign_key_columns_with(
            &["user_key", "agent_key", "from_memory_id"],
            "evimora_memories",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .foreign_key_columns_with(
            &["user_key", "agent_key", "origin_evidence_id"],
            "evimora_evidence",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .foreign_key_columns_with(
            &["user_key", "agent_key", "to_memory_id"],
            "evimora_memories",
            &["user_key", "agent_key", "id"],
            |foreign_key| foreign_key.on_delete("CASCADE"),
        )
        .check(
            "evimora_relations_no_self_check",
            "from_memory_id <> to_memory_id",
        )
        .check(
            "evimora_relations_symmetric_order_check",
            "kind = 'supersedes' OR from_memory_id < to_memory_id",
        )
        .index(index(
            "evimora_relations_to_idx",
            &["to_memory_id", "kind", "from_memory_id"],
        ))
        .index(index(
            "evimora_relations_origin_idx",
            &["origin_evidence_id"],
        ))
        .index(index("evimora_relations_effective_idx", &["effective_at"]))
}

fn index(name: &str, columns: &[&str]) -> db::schema::Index {
    db::schema::Index::columns(columns.iter().copied()).named(name)
}

fn unique_index(name: &str, columns: &[&str]) -> db::schema::Index {
    index(name, columns).unique()
}

#[cfg(test)]
mod tests;
