use super::embedded::{prepare_embedded, validate_source};
use super::*;

impl MemoryRepository {
    /// Validates every source and reads first-commit results in one short source-locked snapshot.
    pub(crate) async fn load_ingestions(
        &self,
        evidences: &[StoredEvidence],
    ) -> Result<Vec<Option<Vec<MemoryId>>>, PostgresStoreError> {
        validate_batch(evidences)?;
        let mut transaction = self.pool.begin().await?;
        let rows = lock_sources(&mut transaction, evidences).await?;
        let mut groups = Vec::with_capacity(rows.len());
        for source in evidences {
            let row = &rows[&source.id.as_uuid()];
            groups.push(if row.processed_at.is_some() {
                Some(committed_ids(&mut transaction, row.id).await?)
            } else {
                None
            });
        }
        transaction.commit().await?;
        Ok(groups)
    }

    /// Publishes all incomplete owners atomically after locking the scope and every context source.
    pub(crate) async fn publish_embedded<C: crate::MemoryContent>(
        &self,
        evidences: &[StoredEvidence],
        memories: &[crate::PreparedMemory<C>],
    ) -> Result<Vec<Vec<MemoryId>>, PostgresStoreError> {
        validate_batch(evidences)?;
        if memories
            .iter()
            .any(|m| m.claim.evidence_index >= evidences.len())
        {
            return Err(PostgresStoreError::InvalidInput(
                "invalid evidence index".into(),
            ));
        }
        let first = &evidences[0];
        let source = self
            .evidence_row(&first.user_key, &first.agent_key, &first.evidence_key)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        let mut transaction = self.pool.begin().await?;
        ensure_scope(&mut transaction, &source).await?;
        let rows = lock_sources(&mut transaction, evidences).await?;
        publish_sources(&mut transaction, evidences, &rows, memories).await?;
        let mut groups = Vec::with_capacity(evidences.len());
        for source in evidences {
            groups.push(committed_ids(&mut transaction, source.id.as_uuid()).await?);
        }
        transaction.commit().await?;
        Ok(groups)
    }
}

/// Rejects duplicate native identities, ambiguous scoped keys, and mixed authorization partitions.
fn validate_batch(evidences: &[StoredEvidence]) -> Result<(), PostgresStoreError> {
    let Some(first) = evidences.first() else {
        return Err(PostgresStoreError::InvalidInput(
            "empty evidence batch".into(),
        ));
    };
    let mut ids = BTreeSet::new();
    let mut keys = BTreeSet::new();
    if evidences.iter().any(|source| {
        source.user_key != first.user_key
            || source.agent_key != first.agent_key
            || !ids.insert(source.id)
            || !keys.insert(&source.evidence_key)
    }) {
        return Err(PostgresStoreError::InvalidInput(
            "duplicate or mixed-scope evidence".into(),
        ));
    }
    Ok(())
}

/// Uses deterministic UUID ordering independent of caller order; no locks survive provider calls.
async fn lock_sources(
    session: &mut impl db::DbSession,
    evidences: &[StoredEvidence],
) -> Result<BTreeMap<Uuid, EvidenceRow>, PostgresStoreError> {
    let ordered = evidences
        .iter()
        .map(|source| (source.id.as_uuid(), source))
        .collect::<BTreeMap<_, _>>();
    let mut rows = BTreeMap::new();
    for (id, source) in ordered {
        let row = lock_evidence(session, id).await?;
        validate_source(&row, source)?;
        rows.insert(id, row);
    }
    Ok(rows)
}

/// Assigns positions within each owner and advances the scope once, including zero-claim completion.
async fn publish_sources<C: crate::MemoryContent>(
    session: &mut impl db::DbSession,
    evidences: &[StoredEvidence],
    rows: &BTreeMap<Uuid, EvidenceRow>,
    memories: &[crate::PreparedMemory<C>],
) -> Result<(), PostgresStoreError> {
    let mut changed = false;
    for (index, source) in evidences.iter().enumerate() {
        let row = &rows[&source.id.as_uuid()];
        if row.processed_at.is_none() {
            let prepared = prepare_embedded(memories, index)?;
            insert_prepared(session, row, &prepared).await?;
            mark_ready(session, row.id).await?;
            changed = true;
        }
    }
    if changed {
        let first = &rows[&evidences[0].id.as_uuid()];
        let advance = increment_scope_revision(session, first).await?;
        if !advance.was_pending {
            mark_projection_current(
                session,
                (&first.user_key, &first.agent_key),
                advance.revision,
            )
            .await?;
        }
    }
    Ok(())
}

/// Returns committed identifiers in stable source-local position order.
async fn committed_ids(
    session: &mut impl db::DbSession,
    id: Uuid,
) -> Result<Vec<MemoryId>, PostgresStoreError> {
    Ok(load_memories_for_evidence(session, id)
        .await?
        .into_iter()
        .map(|row| row.id.into())
        .collect())
}
