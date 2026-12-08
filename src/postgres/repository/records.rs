use super::*;
use crate::postgres::vector::db_vector;
use crate::postgres::{EvidenceId, MemoryId};

/// Enforces immutable key/content identity for both acceptance and read-only source resolution.
pub(super) fn validate_content_hash(
    stored: &[u8],
    submitted: &[u8],
) -> Result<(), PostgresStoreError> {
    if stored != submitted {
        return Err(PostgresStoreError::EvidenceKeyConflict);
    }
    Ok(())
}

/// Persists claims, canonical entities, and links through one caller-owned transaction.
pub(super) async fn insert_prepared(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
    prepared: &[PreparedMemory],
) -> Result<(), PostgresStoreError> {
    let now = Utc::now();
    let memories = prepared
        .iter()
        .map(|memory| memory_row(evidence, memory, now))
        .collect::<Result<Vec<_>, _>>()?;
    if !memories.is_empty() {
        db::from(MemoryRow::table())
            .insert_many(&memories)
            .exec(session)
            .await?;
    }
    let entities = canonical_entities(session, evidence, prepared).await?;
    let links = entity_links(evidence, prepared, &entities);
    if !links.is_empty() {
        db::from(MemoryEntityRow::table())
            .insert_many(&links)
            .ignore_conflicts()
            .exec(session)
            .await?;
    }
    Ok(())
}

fn memory_row(
    evidence: &EvidenceRow,
    memory: &PreparedMemory,
    now: DateTime<Utc>,
) -> Result<MemoryRow, PostgresStoreError> {
    let embedding = db_vector(&memory.embedding)?;
    Ok(MemoryRow {
        id: memory.id.as_uuid(),
        user_key: evidence.user_key.clone(),
        agent_key: evidence.agent_key.clone(),
        evidence_id: evidence.id,
        position: memory.position as i32,
        content: memory.content.clone(),
        text: memory.text.clone(),
        content_hash: Sha256::digest(crate::content::profile::canonical(&memory.content)?).to_vec(),
        kind: memory.kind.as_str().to_owned(),
        valid_from: memory.temporal.valid_from,
        valid_until: memory.temporal.valid_until,
        event_at: memory.temporal.event_at,
        temporal_precision: memory.temporal.precision.as_str().to_owned(),
        temporal_state: memory.temporal.state.as_str().to_owned(),
        embedding,
        metadata: memory.metadata.clone(),
        created_at: now,
        stale: false,
        current_for_retrieval: true,
    })
}

async fn canonical_entities(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
    prepared: &[PreparedMemory],
) -> Result<BTreeMap<String, Uuid>, PostgresStoreError> {
    let mut distinct = BTreeMap::<String, ExtractedEntity>::new();
    for entity in prepared.iter().flat_map(|memory| &memory.entities) {
        distinct
            .entry(entity.entity_key.clone())
            .or_insert_with(|| entity.clone());
    }
    insert_entities(session, evidence, distinct.values()).await?;
    load_entity_ids(session, evidence, distinct.keys().cloned().collect()).await
}

async fn insert_entities<'a>(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
    entities: impl Iterator<Item = &'a ExtractedEntity>,
) -> Result<(), PostgresStoreError> {
    let rows = entities
        .map(|entity| EntityRow {
            id: EntityId::new().as_uuid(),
            user_key: evidence.user_key.clone(),
            agent_key: evidence.agent_key.clone(),
            entity_key: entity.entity_key.clone(),
            kind: entity.kind.clone(),
            canonical_name: entity.canonical_name.clone(),
            aliases: entity.aliases.clone(),
            metadata: entity.metadata.clone(),
        })
        .collect::<Vec<_>>();
    if !rows.is_empty() {
        let table = EntityRow::table();
        db::from(&table)
            .upsert_many(
                &rows,
                (&table.user_key, &table.agent_key, &table.entity_key),
            )
            .update_only((
                &table.kind,
                &table.canonical_name,
                &table.aliases,
                &table.metadata,
            ))
            .exec(session)
            .await?;
    }
    Ok(())
}

async fn load_entity_ids(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
    keys: Vec<String>,
) -> Result<BTreeMap<String, Uuid>, PostgresStoreError> {
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let table = EntityRow::table();
    let rows = db::from(&table)
        .filter(
            table
                .user_key
                .eq(db::val(evidence.user_key.clone()))
                .and(table.agent_key.eq(db::val(evidence.agent_key.clone())))
                .and(table.entity_key.in_values(keys)),
        )
        .all::<EntityRow>()
        .exec(session)
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.entity_key, row.id))
        .collect())
}

fn entity_links(
    evidence: &EvidenceRow,
    prepared: &[PreparedMemory],
    ids: &BTreeMap<String, Uuid>,
) -> Vec<MemoryEntityRow> {
    let unique = prepared
        .iter()
        .flat_map(|memory| {
            memory.entities.iter().filter_map(|entity| {
                ids.get(&entity.entity_key)
                    .map(|entity_id| (memory.id.as_uuid(), *entity_id))
            })
        })
        .collect::<BTreeSet<_>>();
    unique
        .into_iter()
        .map(|(memory_id, entity_id)| MemoryEntityRow {
            memory_id,
            entity_id,
            user_key: evidence.user_key.clone(),
            agent_key: evidence.agent_key.clone(),
        })
        .collect()
}

pub(super) async fn mark_ready(
    session: &mut impl db::DbSession,
    evidence_id: Uuid,
) -> Result<(), PostgresStoreError> {
    let table = EvidenceRow::table();
    db::from(&table)
        .filter(table.id.eq(db::val(evidence_id)))
        .update(&EvidenceReadyPatch {
            processed_at: Some(Utc::now()),
        })
        .exec(session)
        .await?;
    Ok(())
}

pub(super) fn relation_rows(
    evidence: &EvidenceRow,
    decisions: &[ReconciliationDecision<MemoryId>],
    revision: &str,
) -> Result<Vec<MemoryRelationRow>, PostgresStoreError> {
    let now = Utc::now();
    decisions
        .iter()
        .filter_map(|decision| relation_row(evidence, decision, revision, now).transpose())
        .collect()
}

fn relation_row(
    evidence: &EvidenceRow,
    decision: &ReconciliationDecision<MemoryId>,
    revision: &str,
    now: DateTime<Utc>,
) -> Result<Option<MemoryRelationRow>, PostgresStoreError> {
    let (kind, effective_at, symmetric) = match decision.outcome {
        ReconciliationOutcome::Independent => return Ok(None),
        ReconciliationOutcome::Corroborates => ("corroborates", None, true),
        ReconciliationOutcome::Supersedes { effective_at } => ("supersedes", effective_at, false),
        ReconciliationOutcome::Conflicts => ("conflicts", None, true),
    };
    let (from, to) = canonical_relation_ids(
        decision.from_memory_id.as_uuid(),
        decision.to_memory_id.as_uuid(),
        symmetric,
    )?;
    Ok(Some(MemoryRelationRow {
        from_memory_id: from,
        to_memory_id: to,
        user_key: evidence.user_key.clone(),
        agent_key: evidence.agent_key.clone(),
        origin_evidence_id: evidence.id,
        kind: kind.to_owned(),
        effective_at,
        reconciler_revision: revision.to_owned(),
        created_at: now,
    }))
}

pub(super) fn canonical_relation_ids(
    from: Uuid,
    to: Uuid,
    symmetric: bool,
) -> Result<(Uuid, Uuid), PostgresStoreError> {
    if from == to {
        return Err(PostgresStoreError::InvalidStoredData(
            "self relation".to_owned(),
        ));
    }
    if symmetric && from > to {
        Ok((to, from))
    } else {
        Ok((from, to))
    }
}

pub(super) fn scope_evidence(
    table: &db::queries::ModelTable<EvidenceRow>,
    user_key: &str,
    agent_key: &str,
    evidence_key: &str,
) -> db::queries::Predicate {
    table
        .user_key
        .eq(db::val(user_key.to_owned()))
        .and(table.agent_key.eq(db::val(agent_key.to_owned())))
        .and(table.evidence_key.eq(db::val(evidence_key.to_owned())))
}

pub(super) fn evidence_by_key_query(
    table: &db::queries::ModelTable<EvidenceRow>,
    user_key: &str,
    agent_key: &str,
    evidence_key: &str,
) -> db::queries::First<EvidenceRow> {
    db::from(table)
        .filter(scope_evidence(table, user_key, agent_key, evidence_key))
        .first::<EvidenceRow>()
}

pub(super) fn scope_filter(
    table: &db::queries::ModelTable<MemoryScopeRow>,
    user_key: &str,
    agent_key: &str,
) -> db::queries::Predicate {
    table
        .user_key
        .eq(db::val(user_key.to_owned()))
        .and(table.agent_key.eq(db::val(agent_key.to_owned())))
}

pub(super) fn evidence_from_row(row: EvidenceRow) -> Result<StoredEvidence, PostgresStoreError> {
    Ok(StoredEvidence {
        id: row.id.into(),
        user_key: row.user_key,
        agent_key: row.agent_key,
        evidence_key: row.evidence_key,
        content: row.content,
        metadata: row.metadata,
        observed_at: row.observed_at,
        created_at: row.created_at,
        stale: row.stale,
        processed_at: row.processed_at,
    })
}

pub(crate) fn memory_from_row<C: crate::MemoryContent>(
    row: MemoryRow,
) -> Result<Memory<MemoryId, EvidenceId, C>, PostgresStoreError> {
    Ok(Memory {
        id: row.id.into(),
        evidence_id: row.evidence_id.into(),
        position: row.position as u32,
        content: serde_json::from_value(row.content)
            .map_err(|_| crate::ContentError::InvalidJson)?,
        kind: memory_kind(&row.kind)?,
        temporal: TemporalMetadata {
            valid_from: row.valid_from,
            valid_until: row.valid_until,
            event_at: row.event_at,
            precision: temporal_precision(&row.temporal_precision)?,
            state: temporal_state(&row.temporal_state)?,
        },
        metadata: row.metadata,
        stale: row.stale,
    })
}

fn memory_kind(value: &str) -> Result<MemoryKind, PostgresStoreError> {
    match value {
        "fact" => Ok(MemoryKind::Fact),
        "event" => Ok(MemoryKind::Event),
        "state" => Ok(MemoryKind::State),
        "plan" => Ok(MemoryKind::Plan),
        "preference" => Ok(MemoryKind::Preference),
        "relationship" => Ok(MemoryKind::Relationship),
        _ => Err(invalid_enum("memory kind", value)),
    }
}

fn temporal_precision(value: &str) -> Result<TemporalPrecision, PostgresStoreError> {
    match value {
        "unknown" => Ok(TemporalPrecision::Unknown),
        "year" => Ok(TemporalPrecision::Year),
        "month" => Ok(TemporalPrecision::Month),
        "day" => Ok(TemporalPrecision::Day),
        "instant" => Ok(TemporalPrecision::Instant),
        _ => Err(invalid_enum("temporal precision", value)),
    }
}

fn temporal_state(value: &str) -> Result<TemporalState, PostgresStoreError> {
    match value {
        "unspecified" => Ok(TemporalState::Unspecified),
        "ongoing" => Ok(TemporalState::Ongoing),
        "completed" => Ok(TemporalState::Completed),
        _ => Err(invalid_enum("temporal state", value)),
    }
}

fn invalid_enum(name: &str, value: &str) -> PostgresStoreError {
    PostgresStoreError::InvalidStoredData(format!("unknown {name}: {value}"))
}
