use super::*;
use crate::postgres::MemoryId;
use crate::{MemoryLimits, ReconciliationClaim, ReconciliationGroup, ReconciliationSnapshot};

impl MemoryRepository {
    /// Publishes prepared claims with source validation and idempotency in one short transaction.
    pub(crate) async fn publish_embedded<C: crate::MemoryContent>(
        &self,
        evidence: &StoredEvidence,
        memories: &[crate::PreparedMemory<C>],
    ) -> Result<Vec<MemoryId>, PostgresStoreError> {
        let source = self
            .evidence_row(
                &evidence.user_key,
                &evidence.agent_key,
                &evidence.evidence_key,
            )
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        let mut transaction = self.pool.begin().await?;
        ensure_scope(&mut transaction, &source).await?;
        let locked = lock_evidence(&mut transaction, source.id).await?;
        validate_source(&locked, evidence)?;
        if locked.processed_at.is_none() {
            let prepared = prepare_embedded(memories)?;
            let advance = increment_scope_revision(&mut transaction, &locked).await?;
            insert_prepared(&mut transaction, &locked, &prepared).await?;
            mark_ready(&mut transaction, locked.id).await?;
            if !advance.was_pending {
                mark_projection_current(
                    &mut transaction,
                    (&locked.user_key, &locked.agent_key),
                    advance.revision,
                )
                .await?;
            }
        }
        let ids = load_memories_for_evidence(&mut transaction, locked.id)
            .await?
            .into_iter()
            .map(|row| row.id.into())
            .collect();
        transaction.commit().await?;
        Ok(ids)
    }

    /// Reads bounded source groups between matching scope revisions without holding provider-time locks.
    pub(crate) async fn load_embedded_reconciliation<C: crate::MemoryContent>(
        &self,
        scope: &(String, String),
        ids: &[MemoryId],
        limits: &MemoryLimits,
        text_config: &str,
    ) -> Result<ReconciliationSnapshot<MemoryId, i64, C>, PostgresStoreError> {
        let revision = self.scope_revision(&scope.0, &scope.1).await?;
        let raw_ids = ids.iter().map(|id| id.as_uuid()).collect::<Vec<_>>();
        let mut pool = self.pool.clone();
        let claims = load_scoped_claims(&mut pool, scope, &raw_ids).await?;
        let groups = source_groups(&claims);
        let mut candidates = BTreeMap::new();
        let capacity = limits.max_reconciliation_group.saturating_sub(claims.len());
        for (source, group) in groups {
            let evidence = load_source(&mut pool, scope, source).await?;
            let selected = self
                .reconciliation_candidates(
                    &evidence,
                    &group,
                    capacity as u32,
                    limits.reconciliation_candidates_per_claim,
                    limits.reconciliation_max_cosine_distance,
                    text_config,
                )
                .await?;
            for candidate in selected {
                if !raw_ids.contains(&candidate.id) && candidates.len() < capacity {
                    candidates.insert(candidate.id, candidate);
                }
            }
        }
        if revision != self.scope_revision(&scope.0, &scope.1).await? {
            return Err(PostgresStoreError::ScopeRevisionChanged);
        }
        Ok(ReconciliationSnapshot {
            revision,
            group: ReconciliationGroup {
                new_claims: claims
                    .into_iter()
                    .map(reconciliation_claim)
                    .collect::<Result<_, _>>()?,
                candidates: candidates
                    .into_values()
                    .map(reconciliation_claim)
                    .collect::<Result<_, _>>()?,
            },
        })
    }

    /// Atomically replaces selected claims' classifications with an optimistic scope revision check.
    pub(crate) async fn commit_embedded_reconciliation<C: crate::MemoryContent>(
        &self,
        scope: &(String, String),
        snapshot: &ReconciliationSnapshot<MemoryId, i64, C>,
        decisions: &[ReconciliationDecision<MemoryId>],
        revision: &str,
    ) -> Result<(), PostgresStoreError> {
        let mut transaction = self.pool.begin().await?;
        let locked = lock_scope(&mut transaction, &scope.0, &scope.1).await?;
        if locked.scope_revision != snapshot.revision {
            return Err(PostgresStoreError::ScopeRevisionChanged);
        }
        let new = validate_snapshot(&mut transaction, scope, snapshot, decisions).await?;
        let seeds =
            replace_classifications(&mut transaction, scope, &new, decisions, revision).await?;
        let advance = advance_locked_scope_revision(&mut transaction, &locked).await?;
        let current = recompute_projection(
            &mut transaction,
            &scope.0,
            &scope.1,
            &seeds,
            MemoryLimits::default().max_foreground_projection_nodes,
        )
        .await?;
        if current && !advance.was_pending {
            mark_projection_current(&mut transaction, (&scope.0, &scope.1), advance.revision)
                .await?;
        }
        transaction.commit().await?;
        Ok(())
    }
}

/// Rechecks scoped endpoints under the publication transaction before any relation mutation.
async fn validate_snapshot<C: crate::MemoryContent>(
    session: &mut impl db::DbSession,
    scope: &(String, String),
    snapshot: &ReconciliationSnapshot<MemoryId, i64, C>,
    decisions: &[ReconciliationDecision<MemoryId>],
) -> Result<Vec<MemoryRow>, PostgresStoreError> {
    let new_ids = snapshot
        .group
        .new_claims
        .iter()
        .map(|c| c.id.as_uuid())
        .collect::<Vec<_>>();
    let candidate_ids = snapshot
        .group
        .candidates
        .iter()
        .map(|c| c.id.as_uuid())
        .collect::<Vec<_>>();
    let new = load_scoped_claims(session, scope, &new_ids).await?;
    load_scoped_claims(session, scope, &candidate_ids).await?;
    validate_embedded_decisions(&new_ids, &candidate_ids, decisions)?;
    Ok(new)
}

/// Replaces only relations owned by the selected claims, preserving other source classifications.
async fn publish_source_classification(
    session: &mut impl db::DbSession,
    evidence: &EvidenceRow,
    claims: &[MemoryRow],
    new_ids: &[Uuid],
    decisions: &[ReconciliationDecision<MemoryId>],
    revision: &str,
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let ids = claims.iter().map(|c| c.id).collect::<Vec<_>>();
    let owned = decisions
        .iter()
        .filter(|d| {
            ids.contains(&d.from_memory_id.as_uuid())
                || (!new_ids.contains(&d.from_memory_id.as_uuid())
                    && ids.contains(&d.to_memory_id.as_uuid()))
        })
        .cloned()
        .collect::<Vec<_>>();
    let rows = relation_rows(evidence, &owned, revision)?;
    let seeds = replace_selected_relations(session, evidence.id, &ids, &rows).await?;
    Ok(seeds)
}

/// Converts temporary provider output to backend-assigned UUID rows in source order.
fn prepare_embedded<C: crate::MemoryContent>(
    memories: &[crate::PreparedMemory<C>],
) -> Result<Vec<PreparedMemory>, PostgresStoreError> {
    memories
        .iter()
        .enumerate()
        .map(|(position, m)| {
            Ok(PreparedMemory {
                id: MemoryId::new(),
                position: u32::try_from(position).map_err(|_| {
                    PostgresStoreError::InvalidStoredData("too many memories".into())
                })?,
                content: serde_json::to_value(&m.claim.content)
                    .map_err(|_| crate::ContentError::InvalidJson)?,
                text: m.text.clone(),
                kind: m.claim.kind,
                temporal: m.claim.temporal.clone(),
                embedding: m.embedding.clone(),
                entities: m.claim.entities.clone().unwrap_or_default(),
                metadata: m.claim.metadata.clone(),
            })
        })
        .collect()
}

/// Loads exactly the supplied non-stale IDs within one authorization partition.
async fn load_scoped_claims(
    session: &mut impl db::DbSession,
    scope: &(String, String),
    ids: &[Uuid],
) -> Result<Vec<MemoryRow>, PostgresStoreError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let table = MemoryRow::table();
    let rows = db::from(&table)
        .filter(
            table
                .user_key
                .eq(db::val(scope.0.clone()))
                .and(table.agent_key.eq(db::val(scope.1.clone())))
                .and(table.id.in_values(ids.to_vec()))
                .and(table.stale.eq(db::val(false))),
        )
        .all::<MemoryRow>()
        .exec(session)
        .await?;
    if rows.len() != ids.len() {
        return Err(PostgresStoreError::EvidenceNotFound);
    }
    Ok(rows)
}

/// Loads a non-stale source from the same scope as the classification transaction.
async fn load_source(
    session: &mut impl db::DbSession,
    scope: &(String, String),
    id: Uuid,
) -> Result<EvidenceRow, PostgresStoreError> {
    let table = EvidenceRow::table();
    db::from(&table)
        .filter(
            table
                .id
                .eq(db::val(id))
                .and(table.user_key.eq(db::val(scope.0.clone())))
                .and(table.agent_key.eq(db::val(scope.1.clone())))
                .and(table.stale.eq(db::val(false))),
        )
        .first::<EvidenceRow>()
        .exec(session)
        .await?
        .ok_or(PostgresStoreError::EvidenceNotFound)
}

/// Groups operation-local claim rows by their authoritative source for relation ownership.
fn source_groups(claims: &[MemoryRow]) -> BTreeMap<Uuid, Vec<MemoryRow>> {
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for claim in claims {
        groups
            .entry(claim.evidence_id)
            .or_default()
            .push(claim.clone());
    }
    groups
}

/// Validates a stored row before exposing only the provider's claim fields.
fn reconciliation_claim<C: crate::MemoryContent>(
    row: MemoryRow,
) -> Result<ReconciliationClaim<MemoryId, C>, PostgresStoreError> {
    let memory = memory_from_row(row)?;
    Ok(ReconciliationClaim {
        id: memory.id,
        content: memory.content,
        kind: memory.kind,
        temporal: memory.temporal,
    })
}

/// Guards direct store callers against foreign or incorrectly directed relation endpoints.
fn validate_embedded_decisions(
    new: &[Uuid],
    candidates: &[Uuid],
    decisions: &[ReconciliationDecision<MemoryId>],
) -> Result<(), PostgresStoreError> {
    let mut seen = BTreeSet::new();
    for decision in decisions {
        let from = decision.from_memory_id.as_uuid();
        let to = decision.to_memory_id.as_uuid();
        let forward = new.contains(&from) && candidates.contains(&to);
        let reverse = candidates.contains(&from) && new.contains(&to);
        if !(forward || reverse)
            || from == to
            || (!forward && matches!(decision.outcome, ReconciliationOutcome::Supersedes { .. }))
            || !seen.insert((from.min(to), from.max(to)))
        {
            return Err(PostgresStoreError::InvalidStoredData(
                "invalid reconciliation endpoints".into(),
            ));
        }
    }
    Ok(())
}

/// Replaces only relations owned by the selected claims, preserving unrelated source classifications.
async fn replace_selected_relations(
    session: &mut impl db::DbSession,
    source: Uuid,
    ids: &[Uuid],
    rows: &[MemoryRelationRow],
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let table = MemoryRelationRow::table();
    let filter = table.origin_evidence_id.eq(db::val(source)).and(
        table
            .from_memory_id
            .in_values(ids.to_vec())
            .or(table.to_memory_id.in_values(ids.to_vec())),
    );
    let previous = db::from(&table)
        .filter(filter.clone())
        .all::<MemoryRelationRow>()
        .exec(session)
        .await?;
    let seeds = previous
        .iter()
        .chain(rows)
        .flat_map(|r| [r.from_memory_id, r.to_memory_id])
        .collect::<Vec<_>>();
    db::from(&table)
        .filter(filter)
        .delete()
        .exec(session)
        .await?;
    if !rows.is_empty() {
        db::from(&table)
            .upsert_many(rows, (&table.from_memory_id, &table.to_memory_id))
            .exec(session)
            .await?;
    }
    Ok(seeds)
}

/// Rejects deleted/replaced/stale evidence snapshots before any prepared output is persisted.
fn validate_source(row: &EvidenceRow, evidence: &StoredEvidence) -> Result<(), PostgresStoreError> {
    if row.stale {
        return Err(PostgresStoreError::EvidenceStale);
    }
    if row.id != evidence.id.as_uuid()
        || row.content_hash != sha256(&evidence.content)
        || row.observed_at != evidence.observed_at
    {
        return Err(PostgresStoreError::EvidenceKeyConflict);
    }
    Ok(())
}

/// Replaces each selected source classification and collects the affected projection roots.
async fn replace_classifications(
    session: &mut impl db::DbSession,
    scope: &(String, String),
    new: &[MemoryRow],
    decisions: &[ReconciliationDecision<MemoryId>],
    revision: &str,
) -> Result<Vec<Uuid>, PostgresStoreError> {
    let new_ids = new.iter().map(|claim| claim.id).collect::<Vec<_>>();
    let mut seeds = BTreeSet::new();
    for (source, claims) in source_groups(new) {
        let evidence = load_source(session, scope, source).await?;
        seeds.extend(
            publish_source_classification(
                session, &evidence, &claims, &new_ids, decisions, revision,
            )
            .await?,
        );
    }
    Ok(seeds.into_iter().collect())
}
