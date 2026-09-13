use crate::postgres::{EntityId, MemoryId, StoredEvidence};
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use mool as db;
use mool::Model;
use mool::backend::{IgnoreConflictsExt, RowLockExt};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::models::{
    EntityRow, EvidenceReadyPatch, EvidenceRow, EvidenceStalePatch, MemoryEntityRow,
    MemoryProfileRow, MemoryRelationRow, MemoryRow, MemoryScopeRow, MemoryStalePatch,
    ScopeProjectionPatch, ScopeRevisionPatch,
};
use super::projection::{recompute_projection, recompute_projection_ids, relation_neighbourhood};
use super::vector::PgVector;
use crate::{
    ExtractedEntity, Memory, MemoryKind, ReconciliationDecision, ReconciliationOutcome,
    TemporalMetadata, TemporalPrecision, TemporalState,
};

mod embedded;
mod error;
pub use error::PostgresStoreError;
mod records;
pub(crate) use records::memory_from_row;
use records::*;

/// Prepared immutable claim and embedding awaiting one atomic persistence step.
pub(crate) struct PreparedMemory {
    pub id: MemoryId,
    pub position: u32,
    pub content: serde_json::Value,
    pub text: String,
    pub kind: MemoryKind,
    pub temporal: TemporalMetadata,
    pub embedding: crate::Embedding,
    pub entities: Vec<ExtractedEntity>,
    pub metadata: serde_json::Value,
}

#[derive(Clone)]
pub(crate) struct MemoryRepository {
    pool: db::DbPool,
}

impl MemoryRepository {
    /// Creates typed persistence over the application-owned pool.
    pub fn new(pool: db::DbPool) -> Self {
        Self { pool }
    }

    /// Loads the singleton schema/provider profile without modifying schema.
    pub async fn profile(&self) -> Result<MemoryProfileRow, PostgresStoreError> {
        let table = MemoryProfileRow::table();
        let mut pool = self.pool.clone();
        db::from(&table)
            .filter(table.id.eq(db::val(1_i16)))
            .first::<MemoryProfileRow>()
            .exec(&mut pool)
            .await?
            .ok_or(PostgresStoreError::MissingProfile)
    }

    /// Accepts immutable evidence or returns the existing idempotent row.
    pub async fn accept_evidence(
        &self,
        row: EvidenceRow,
    ) -> Result<(EvidenceRow, bool), PostgresStoreError> {
        let table = EvidenceRow::table();
        let mut pool = self.pool.clone();
        let rows = [row.clone()];
        let inserted = db::from(&table)
            .insert_many(&rows)
            .ignore_conflicts_on((&table.user_key, &table.agent_key, &table.evidence_key))
            .exec(&mut pool)
            .await?;
        let stored = self
            .evidence_row(&row.user_key, &row.agent_key, &row.evidence_key)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        if stored.content_hash != row.content_hash {
            return Err(PostgresStoreError::EvidenceKeyConflict);
        }
        Ok((stored, inserted == 1))
    }

    /// Loads one scoped evidence row by its application key.
    pub async fn evidence_row(
        &self,
        user_key: &str,
        agent_key: &str,
        evidence_key: &str,
    ) -> Result<Option<EvidenceRow>, PostgresStoreError> {
        let table = EvidenceRow::table();
        let mut pool = self.pool.clone();
        evidence_by_key_query(&table, user_key, agent_key, evidence_key)
            .exec(&mut pool)
            .await
            .map_err(Into::into)
    }

    /// Loads one scoped evidence item for the public lifecycle API.
    pub async fn evidence(
        &self,
        user_key: &str,
        agent_key: &str,
        evidence_key: &str,
    ) -> Result<Option<StoredEvidence>, PostgresStoreError> {
        self.evidence_row(user_key, agent_key, evidence_key)
            .await?
            .map(evidence_from_row)
            .transpose()
    }

    /// Stales evidence and every directly derived memory in one transaction.
    pub async fn mark_stale(
        &self,
        user_key: &str,
        agent_key: &str,
        evidence_key: &str,
        max_projection_nodes: u32,
    ) -> Result<(), PostgresStoreError> {
        let evidence = self
            .evidence_row(user_key, agent_key, evidence_key)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        let mut transaction = self.pool.begin().await?;
        ensure_scope(&mut transaction, &evidence).await?;
        let evidence = lock_evidence(&mut transaction, evidence.id).await?;
        if evidence.stale {
            transaction.commit().await?;
            return Ok(());
        }
        let seed_ids = stale_evidence_rows(&mut transaction, evidence.id).await?;
        let advance = increment_scope_revision(&mut transaction, &evidence).await?;
        let current = recompute_projection(
            &mut transaction,
            user_key,
            agent_key,
            &seed_ids,
            max_projection_nodes,
        )
        .await?;
        if current && !advance.was_pending {
            mark_projection_current(
                &mut transaction,
                (&evidence.user_key, &evidence.agent_key),
                advance.revision,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Explicitly deletes evidence; database cascades remove derived rows.
    pub async fn delete_evidence(
        &self,
        user_key: &str,
        agent_key: &str,
        evidence_key: &str,
        max_projection_nodes: u32,
    ) -> Result<(), PostgresStoreError> {
        let evidence = self
            .evidence_row(user_key, agent_key, evidence_key)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        let table = EvidenceRow::table();
        let mut transaction = self.pool.begin().await?;
        ensure_scope(&mut transaction, &evidence).await?;
        let evidence = lock_evidence(&mut transaction, evidence.id).await?;
        let seed_ids = load_memories_for_evidence(&mut transaction, evidence.id)
            .await?
            .into_iter()
            .map(|memory| memory.id)
            .collect::<Vec<_>>();
        let neighbourhood = relation_neighbourhood(
            &mut transaction,
            user_key,
            agent_key,
            &seed_ids,
            max_projection_nodes.saturating_add(1),
        )
        .await?;
        let advance = increment_scope_revision(&mut transaction, &evidence).await?;
        let deleted = db::from(&table)
            .filter(table.id.eq(db::val(evidence.id)))
            .delete()
            .exec(&mut transaction)
            .await?;
        if deleted == 0 {
            return Err(PostgresStoreError::EvidenceNotFound);
        }
        if neighbourhood.len() <= max_projection_nodes as usize && !advance.was_pending {
            recompute_projection_ids(&mut transaction, &neighbourhood).await?;
            mark_projection_current(
                &mut transaction,
                (&evidence.user_key, &evidence.agent_key),
                advance.revision,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    /// Loads bounded current candidates excluding claims from the same evidence.
    pub async fn reconciliation_candidates(
        &self,
        evidence: &EvidenceRow,
        claims: &[MemoryRow],
        limit: u32,
        per_claim_limit: u32,
        max_vector_distance: f32,
        text_search_configuration: &str,
    ) -> Result<Vec<MemoryRow>, PostgresStoreError> {
        if claims.is_empty() {
            return Ok(Vec::new());
        }
        let ids = reconciliation_candidate_ids(
            &self.pool,
            evidence,
            claims,
            limit,
            per_claim_limit,
            max_vector_distance,
            text_search_configuration,
        )
        .await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let table = MemoryRow::table();
        let mut pool = self.pool.clone();
        let rows = db::from(&table)
            .filter(table.id.in_values(ids.clone()))
            .all::<MemoryRow>()
            .exec(&mut pool)
            .await?;
        let mut by_id = rows
            .into_iter()
            .map(|row| (row.id, row))
            .collect::<BTreeMap<_, _>>();
        Ok(ids.into_iter().filter_map(|id| by_id.remove(&id)).collect())
    }

    /// Reads the scope revision used as the optimistic reconciliation guard.
    pub async fn scope_revision(
        &self,
        user_key: &str,
        agent_key: &str,
    ) -> Result<i64, PostgresStoreError> {
        let table = MemoryScopeRow::table();
        let mut pool = self.pool.clone();
        let row = db::from(&table)
            .filter(scope_filter(&table, user_key, agent_key))
            .first::<MemoryScopeRow>()
            .exec(&mut pool)
            .await?;
        Ok(row.map_or(0, |scope| scope.scope_revision))
    }

    /// Rebuilds a lagging scope projection inside one short storage transaction.
    pub async fn rebuild_projection(
        &self,
        user_key: &str,
        agent_key: &str,
        claim_limit: u32,
    ) -> Result<usize, PostgresStoreError> {
        let mut transaction = self.pool.begin().await?;
        let scope = lock_scope(&mut transaction, user_key, agent_key).await?;
        let ids = scoped_memory_ids(&mut transaction, user_key, agent_key, claim_limit).await?;
        recompute_projection_ids(&mut transaction, &ids).await?;
        mark_projection_current(
            &mut transaction,
            (&scope.user_key, &scope.agent_key),
            scope.scope_revision,
        )
        .await?;
        transaction.commit().await?;
        Ok(ids.len())
    }

    pub(crate) fn pool(&self) -> db::DbPool {
        self.pool.clone()
    }
}

pub(crate) fn sha256(content: &str) -> Vec<u8> {
    Sha256::digest(content.as_bytes()).to_vec()
}

/// Selects a bounded reconciliation set across entity, lexical, vector, and temporal channels.
/// Fuses bounded database-native candidate channels before semantic reconciliation.
async fn reconciliation_candidate_ids(
    pool: &db::DbPool,
    evidence: &EvidenceRow,
    claims: &[MemoryRow],
    limit: u32,
    per_claim_limit: u32,
    max_vector_distance: f32,
    text_search_configuration: &str,
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let claim_ids = claims.iter().map(|claim| claim.id).collect::<Vec<_>>();
    let mut session = pool.clone();
    db::query(super::sql::RECONCILIATION_CANDIDATES)
        .bind("user_key", evidence.user_key.clone())
        .bind("agent_key", evidence.agent_key.clone())
        .bind("evidence_id", evidence.id)
        .bind("claim_ids", claim_ids)
        .bind("per_claim_limit", i64::from(per_claim_limit))
        .bind("max_vector_distance", max_vector_distance)
        .bind(
            "text_search_configuration",
            text_search_configuration.to_owned(),
        )
        .bind("limit", i64::from(limit))
        .all::<(Uuid,)>(&mut session)
        .await
        .map(|rows| rows.into_iter().map(|(id,)| id).collect())
        .map_err(Into::into)
}

async fn load_memories_for_evidence(
    session: &mut impl db::DbSession,
    evidence_id: Uuid,
) -> Result<Vec<MemoryRow>, PostgresStoreError> {
    let table = MemoryRow::table();
    db::from(&table)
        .filter(table.evidence_id.eq(db::val(evidence_id)))
        .sort(table.position.asc())
        .all::<MemoryRow>()
        .exec(session)
        .await
        .map_err(Into::into)
}

/// Stales one evidence row and its direct claims while returning projection seeds.
async fn stale_evidence_rows(
    session: &mut impl db::DbSession,
    evidence_id: Uuid,
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let memories = load_memories_for_evidence(session, evidence_id).await?;
    let evidence_table = EvidenceRow::table();
    db::from(&evidence_table)
        .filter(evidence_table.id.eq(db::val(evidence_id)))
        .update(&EvidenceStalePatch { stale: true })
        .exec(session)
        .await?;
    let memory_table = MemoryRow::table();
    db::from(&memory_table)
        .filter(memory_table.evidence_id.eq(db::val(evidence_id)))
        .update(&MemoryStalePatch {
            stale: true,
            current_for_retrieval: false,
        })
        .exec(session)
        .await?;
    Ok(memories.into_iter().map(|memory| memory.id).collect())
}

/// Revision transition retaining whether older projection work was already pending.
struct ScopeAdvance {
    revision: i64,
    was_pending: bool,
}

/// Creates and locks a scope before monotonically advancing its claim revision.
async fn increment_scope_revision(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
) -> Result<ScopeAdvance, PostgresStoreError> {
    let scope = ensure_scope(session, evidence).await?;
    advance_locked_scope_revision(session, &scope).await
}

/// Creates or locks the native scope before any evidence lock or mutation.
async fn ensure_scope(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
) -> Result<MemoryScopeRow, PostgresStoreError> {
    let table = MemoryScopeRow::table();
    let initial = MemoryScopeRow {
        user_key: evidence.user_key.clone(),
        agent_key: evidence.agent_key.clone(),
        scope_revision: 0,
        projection_revision: 0,
        projection_pending: false,
        projection_due_at: None,
    };
    let initial_rows = [initial];
    db::from(&table)
        .insert_many(&initial_rows)
        .ignore_conflicts_on((&table.user_key, &table.agent_key))
        .exec(session)
        .await?;
    let scope = lock_scope(session, &evidence.user_key, &evidence.agent_key).await?;
    Ok(scope)
}

/// Advances a previously locked scope and marks its derived projection behind.
async fn advance_locked_scope_revision(
    session: &mut impl db::DbSession,
    scope: &MemoryScopeRow,
) -> Result<ScopeAdvance, PostgresStoreError> {
    let revision = scope.scope_revision.saturating_add(1);
    let table = MemoryScopeRow::table();
    db::from(&table)
        .filter(scope_filter(&table, &scope.user_key, &scope.agent_key))
        .update(&ScopeRevisionPatch {
            scope_revision: revision,
            projection_pending: true,
            projection_due_at: Some(Utc::now()),
        })
        .exec(session)
        .await?;
    Ok(ScopeAdvance {
        revision,
        was_pending: scope.projection_pending,
    })
}

/// Locks one short-lived scope row inside a caller-owned transaction.
async fn lock_scope(
    session: &mut impl db::DbSession,
    user_key: &str,
    agent_key: &str,
) -> Result<MemoryScopeRow, PostgresStoreError> {
    let table = MemoryScopeRow::table();
    db::from(&table)
        .filter(scope_filter(&table, user_key, agent_key))
        .for_update()
        .first::<MemoryScopeRow>()
        .exec(session)
        .await?
        .ok_or_else(|| PostgresStoreError::InvalidStoredData("missing scope row".to_owned()))
}

/// Loads a whole scope only when it fits the caller's explicit rebuild bound.
async fn scoped_memory_ids(
    session: &mut impl db::DbSession,
    user_key: &str,
    agent_key: &str,
    limit: u32,
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let table = MemoryRow::table();
    let rows = db::from(&table)
        .filter(
            table
                .user_key
                .eq(db::val(user_key.to_owned()))
                .and(table.agent_key.eq(db::val(agent_key.to_owned()))),
        )
        .sort(table.id.asc())
        .slice::<MemoryRow>(0, limit.saturating_add(1) as usize)
        .exec(session)
        .await?;
    if rows.len() > limit as usize {
        return Err(PostgresStoreError::ProjectionRebuildLimit {
            actual: rows.len(),
            limit,
        });
    }
    Ok(rows.into_iter().map(|row| row.id).collect())
}

/// Locks one evidence row before validating a fenced lifecycle transition.
async fn lock_evidence(
    session: &mut impl db::DbSession,
    evidence_id: Uuid,
) -> Result<EvidenceRow, PostgresStoreError> {
    let table = EvidenceRow::table();
    db::from(&table)
        .filter(table.id.eq(db::val(evidence_id)))
        .for_update()
        .first::<EvidenceRow>()
        .exec(session)
        .await?
        .ok_or(PostgresStoreError::EvidenceNotFound)
}

/// Marks the synchronous projection current for the completed scope revision.
async fn mark_projection_current(
    session: &mut impl db::DbSession,
    scope: (&str, &str),
    revision: i64,
) -> Result<(), PostgresStoreError> {
    let table = MemoryScopeRow::table();
    db::from(&table)
        .filter(scope_filter(&table, scope.0, scope.1))
        .update(&ScopeProjectionPatch {
            projection_revision: revision,
            projection_pending: false,
            projection_due_at: None,
        })
        .exec(session)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
