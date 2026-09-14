use super::*;

impl MemoryRepository {
    /// Accept immutable evidence under the caller's transaction and scope lock.
    pub(crate) async fn accept_evidence_in(
        transaction: &mut db::DbTransaction<'_>,
        row: EvidenceRow,
    ) -> Result<(EvidenceRow, bool), PostgresStoreError> {
        ensure_scope(transaction, &row).await?;
        let table = EvidenceRow::table();
        let rows = [row.clone()];
        let inserted = db::from(&table)
            .insert_many(&rows)
            .ignore_conflicts_on((&table.user_key, &table.agent_key, &table.evidence_key))
            .exec(transaction)
            .await?;
        let stored =
            evidence_by_key_query(&table, &row.user_key, &row.agent_key, &row.evidence_key)
                .exec(transaction)
                .await?
                .ok_or(PostgresStoreError::EvidenceNotFound)?;
        if stored.content_hash != row.content_hash {
            return Err(PostgresStoreError::EvidenceKeyConflict);
        }
        Ok((stored, inserted == 1))
    }

    /// Delete a source and repair surviving relation visibility without committing.
    pub(crate) async fn delete_evidence_in(
        transaction: &mut db::DbTransaction<'_>,
        user_key: &str,
        agent_key: &str,
        evidence_key: &str,
        max_projection_nodes: u32,
    ) -> Result<(), PostgresStoreError> {
        let table = EvidenceRow::table();
        let evidence = evidence_by_key_query(&table, user_key, agent_key, evidence_key)
            .exec(transaction)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)?;
        ensure_scope(transaction, &evidence).await?;
        let evidence = lock_evidence(transaction, evidence.id).await?;
        let seeds = load_memories_for_evidence(transaction, evidence.id)
            .await?
            .into_iter()
            .map(|memory| memory.id)
            .collect::<Vec<_>>();
        let neighbourhood = relation_neighbourhood(
            transaction,
            user_key,
            agent_key,
            &seeds,
            max_projection_nodes.saturating_add(1),
        )
        .await?;
        let advance = increment_scope_revision(transaction, &evidence).await?;
        db::from(&table)
            .filter(table.id.eq(db::val(evidence.id)))
            .delete()
            .exec(transaction)
            .await?;
        if neighbourhood.len() <= max_projection_nodes as usize && !advance.was_pending {
            recompute_projection_ids(transaction, &neighbourhood).await?;
            mark_projection_current(transaction, (user_key, agent_key), advance.revision).await?;
        }
        Ok(())
    }

    /// Remove an entire scope, including unreferenced entities, in the caller's transaction.
    /// The application must coordinate source acceptance with deletion of its scope owner.
    pub(crate) async fn delete_scope_in(
        transaction: &mut db::DbTransaction<'_>,
        user_key: &str,
        agent_key: &str,
    ) -> Result<(), PostgresStoreError> {
        let scopes = MemoryScopeRow::table();
        db::from(&scopes)
            .filter(scope_filter(&scopes, user_key, agent_key))
            .for_update()
            .first::<MemoryScopeRow>()
            .exec(transaction)
            .await?;
        let evidence = EvidenceRow::table();
        db::from(&evidence)
            .filter(
                evidence
                    .user_key
                    .eq(db::val(user_key.to_owned()))
                    .and(evidence.agent_key.eq(db::val(agent_key.to_owned()))),
            )
            .delete()
            .exec(transaction)
            .await?;
        let entities = EntityRow::table();
        db::from(&entities)
            .filter(
                entities
                    .user_key
                    .eq(db::val(user_key.to_owned()))
                    .and(entities.agent_key.eq(db::val(agent_key.to_owned()))),
            )
            .delete()
            .exec(transaction)
            .await?;
        db::from(&scopes)
            .filter(scope_filter(&scopes, user_key, agent_key))
            .delete()
            .exec(transaction)
            .await?;
        Ok(())
    }

    /// Convert a validated database source into the public immutable evidence value.
    pub(crate) fn stored_evidence(row: EvidenceRow) -> Result<StoredEvidence, PostgresStoreError> {
        evidence_from_row(row)
    }
}
