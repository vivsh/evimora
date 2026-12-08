use super::{MemoryManager, MemoryManagerError};
use crate::{ListRequest, Memory, MemoryPage, MemoryStore};
use std::collections::BTreeSet;

impl<S: MemoryStore> MemoryManager<S> {
    /// Lists scoped stored claims without providers or mutations. Includes claims hidden
    /// by reconciliation, but excludes stale claims by default. Invalid bounds, malformed
    /// pages, and storage failures are returned without retries or partial results.
    #[allow(clippy::type_complexity)]
    pub async fn list(
        &self,
        scope: &S::Scope,
        request: ListRequest<S::Cursor>,
    ) -> Result<
        MemoryPage<Memory<S::MemoryId, S::EvidenceId, S::Content>, S::Cursor>,
        MemoryManagerError<S::Error>,
    > {
        request.validate()?;
        let page = self
            .store
            .list(scope, &request)
            .await
            .map_err(MemoryManagerError::Store)?;
        let mut ids = BTreeSet::new();
        if page.items.len() > request.limit
            || (page.next_cursor.is_some() && page.items.len() != request.limit)
            || page
                .items
                .iter()
                .any(|m| !ids.insert(&m.id) || (!request.include_stale && m.stale))
        {
            return Err(MemoryManagerError::InvalidInput(
                "store returned an invalid memory page".into(),
            ));
        }
        Ok(page)
    }
}
