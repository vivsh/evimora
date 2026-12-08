use super::{EvidenceRow, MemoryRepository, MemoryRow, PostgresStoreError, memory_from_row};
use crate::postgres::{EvidenceId, MemoryCursor, MemoryId};
use crate::{ListRequest, Memory, MemoryContent, MemoryPage, MemorySort};
use mool as db;
use mool::prelude::*;

impl MemoryRepository {
    /// Uses exclusive ID or creation-time keysets; all ordering values survive cursor-row deletion.
    pub(crate) async fn list<C: MemoryContent>(
        &self,
        scope: &(String, String),
        request: &ListRequest<MemoryCursor>,
    ) -> Result<MemoryPage<Memory<MemoryId, EvidenceId, C>, MemoryCursor>, PostgresStoreError> {
        request
            .validate()
            .map_err(|e| PostgresStoreError::InvalidInput(e.to_string()))?;
        let mut session = self.pool.clone();
        let mut rows = list_query(scope, request)?.exec(&mut session).await?;
        let has_more = rows.len() > request.limit;
        rows.truncate(request.limit);
        let next_cursor = if has_more {
            rows.last().map(|row| cursor_for(row, request.sort))
        } else {
            None
        };
        let items = rows
            .into_iter()
            .map(memory_from_row)
            .collect::<Result<_, _>>()?;
        Ok(MemoryPage { items, next_cursor })
    }
}

/// Builds the scoped inventory query; lifecycle filters never depend on retrieval projections.
/// The caller validates the page bound before adding the one-row lookahead.
fn list_query(
    scope: &(String, String),
    request: &ListRequest<MemoryCursor>,
) -> Result<db::queries::Slice<MemoryRow>, PostgresStoreError> {
    let memories = MemoryRow::table();
    let mut query = db::from(&memories).filter(
        memories
            .user_key
            .eq(db::val(scope.0.clone()))
            .and(memories.agent_key.eq(db::val(scope.1.clone()))),
    );
    if !request.include_stale {
        query = query.filter(memories.stale.eq(db::val(false)));
    }
    let sources = source_query(scope, request.include_stale).subquery();
    query = query.filter(memories.evidence_id.in_(sources.pick(&sources.id)));
    if let Some(cursor) = request.after {
        query = query.filter(cursor_filter(cursor, request.sort)?);
    }
    query = match request.sort {
        MemorySort::IdAsc => query.sort(memories.id.asc()),
        MemorySort::IdDesc => query.sort(memories.id.desc()),
        MemorySort::CreatedAtAsc => query
            .sort(memories.created_at.asc())
            .sort(memories.id.asc()),
        MemorySort::CreatedAtDesc => query
            .sort(memories.created_at.desc())
            .sort(memories.id.desc()),
    };
    Ok(query.slice::<MemoryRow>(0, request.limit + 1))
}

/// Preserves source scope and lifecycle checks independently of the selected claim ordering.
fn source_query(scope: &(String, String), include_stale: bool) -> db::queries::All<EvidenceRow> {
    let evidence = EvidenceRow::table();
    let mut query = db::from(&evidence).filter(
        evidence
            .user_key
            .eq(db::val(scope.0.clone()))
            .and(evidence.agent_key.eq(db::val(scope.1.clone()))),
    );
    if !include_stale {
        query = query.filter(evidence.stale.eq(db::val(false)));
    }
    query.all::<EvidenceRow>()
}

/// Keeps immutable ordering values in the caller's cursor, never in manager lifecycle state.
fn cursor_for(row: &MemoryRow, sort: MemorySort) -> MemoryCursor {
    match sort {
        MemorySort::IdAsc | MemorySort::IdDesc => MemoryCursor::Id(row.id.into()),
        MemorySort::CreatedAtAsc | MemorySort::CreatedAtDesc => MemoryCursor::CreatedAt {
            created_at: row.created_at,
            id: row.id.into(),
        },
    }
}

/// Builds lexicographic continuation with the same direction for timestamps and ID tie-breakers.
/// A different cursor key shape is rejected before any query is executed.
fn cursor_filter(
    cursor: MemoryCursor,
    sort: MemorySort,
) -> Result<db::queries::Predicate, PostgresStoreError> {
    let m = MemoryRow::table();
    Ok(match (sort, cursor) {
        (MemorySort::IdAsc, MemoryCursor::Id(id)) => m.id.gt(db::val(id.as_uuid())),
        (MemorySort::IdDesc, MemoryCursor::Id(id)) => m.id.lt(db::val(id.as_uuid())),
        (MemorySort::CreatedAtAsc, MemoryCursor::CreatedAt { created_at, id }) => {
            m.created_at.gt(db::val(created_at)).or(m
                .created_at
                .eq(db::val(created_at))
                .and(m.id.gt(db::val(id.as_uuid()))))
        }
        (MemorySort::CreatedAtDesc, MemoryCursor::CreatedAt { created_at, id }) => {
            m.created_at.lt(db::val(created_at)).or(m
                .created_at
                .eq(db::val(created_at))
                .and(m.id.lt(db::val(id.as_uuid()))))
        }
        _ => {
            return Err(PostgresStoreError::InvalidInput(
                "cursor does not match the requested sort field".into(),
            ));
        }
    })
}

#[cfg(test)]
mod tests;
