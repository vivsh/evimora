use super::{EvidenceRow, MemoryRepository, PostgresStoreError, sha256, validate_content_hash};
use crate::postgres::EvidenceSubmission;
use crate::{ExtractionEvidence, ResolvedEvidence};
use mool as db;
use mool::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

impl MemoryRepository {
    /// Resolves original source keys and completion in one scoped SELECT snapshot, without locks.
    pub(crate) async fn resolve_preview<'a>(
        &self,
        scope: &(String, String),
        sources: &'a [EvidenceSubmission],
    ) -> Result<Vec<ResolvedEvidence<'a>>, PostgresStoreError> {
        validate_sources(scope, sources)?;
        let mut pool = self.pool.clone();
        let rows = source_query(scope, sources).exec(&mut pool).await?;
        let rows = rows
            .into_iter()
            .map(|row| (row.evidence_key.clone(), row))
            .collect::<BTreeMap<_, _>>();
        sources
            .iter()
            .map(|source| resolve_source(source, rows.get(&source.evidence_key)))
            .collect()
    }
}

/// Checks native input constraints and duplicate ownership keys before any database access.
fn validate_sources(
    scope: &(String, String),
    sources: &[EvidenceSubmission],
) -> Result<(), PostgresStoreError> {
    if sources.is_empty() {
        return Err(PostgresStoreError::InvalidInput(
            "empty evidence batch".into(),
        ));
    }
    let mut keys = BTreeSet::new();
    for source in sources {
        source.validate(scope)?;
        if !keys.insert(&source.evidence_key) {
            return Err(PostgresStoreError::InvalidInput(
                "duplicate evidence key".into(),
            ));
        }
    }
    Ok(())
}

/// Loads existing rows only; missing submissions need neither generated IDs nor scope rows.
fn source_query(
    scope: &(String, String),
    sources: &[EvidenceSubmission],
) -> db::queries::All<EvidenceRow> {
    let table = EvidenceRow::table();
    db::from(&table)
        .filter(
            table
                .user_key
                .eq(db::val(scope.0.clone()))
                .and(table.agent_key.eq(db::val(scope.1.clone())))
                .and(
                    table
                        .evidence_key
                        .in_values(sources.iter().map(|source| source.evidence_key.clone())),
                ),
        )
        .all::<EvidenceRow>()
}

/// Borrows the validated payload while retaining accepted timestamps and zero-claim completion.
fn resolve_source<'a>(
    source: &'a EvidenceSubmission,
    stored: Option<&EvidenceRow>,
) -> Result<ResolvedEvidence<'a>, PostgresStoreError> {
    let (observed_at, completed) = match stored {
        Some(row) => {
            validate_content_hash(&row.content_hash, &sha256(&source.content))?;
            if row.stale {
                return Err(PostgresStoreError::EvidenceStale);
            }
            (row.observed_at, row.processed_at.is_some())
        }
        None => (
            crate::postgres::evidence::postgres_observed_at(source.observed_at.ok_or_else(
                || {
                    PostgresStoreError::InvalidInput(
                        "unaccepted preview sources require an explicit observed_at".into(),
                    )
                },
            )?)?,
            false,
        ),
    };
    Ok(ResolvedEvidence {
        evidence: ExtractionEvidence {
            content: &source.content,
            observed_at,
        },
        completed,
    })
}

#[cfg(test)]
mod tests;
