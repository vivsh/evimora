use super::{EvidenceSubmission, PostgresStore, PostgresStoreError};
use crate::{ContentProfile, MemoryContent, PreviewStore, ResolvedEvidence};

impl<C: MemoryContent> PreviewStore for PostgresStore<C> {
    type Submission = EvidenceSubmission;

    async fn validate_preview(&self, content: &ContentProfile) -> Result<(), Self::Error> {
        self.validate_profile(content).await
    }

    async fn resolve_preview<'a>(
        &self,
        scope: &Self::Scope,
        sources: &'a [EvidenceSubmission],
    ) -> Result<Vec<ResolvedEvidence<'a>>, Self::Error> {
        self.repository.resolve_preview(scope, sources).await
    }
}

impl<C: MemoryContent> PostgresStore<C> {
    /// Checks the configured and stored contracts without constructing an embedding provider.
    /// Full initialization additionally checks the runtime embedding profile before this read.
    pub(super) async fn validate_profile(
        &self,
        content: &ContentProfile,
    ) -> Result<(), PostgresStoreError> {
        if self.profile.schema_version != 4
            || &self.profile.content != content
            || content != &ContentProfile::of::<C>()?
        {
            return Err(crate::ContentError::ProfileMismatch.into());
        }
        let stored = self.repository.profile().await?;
        if stored.content_schema_id != content.schema_id
            || stored.content_revision != content.revision
            || stored.content_schema_hash
                != crate::postgres::schema::schema_hash_hex(&content.schema_hash)
        {
            return Err(crate::ContentError::ProfileMismatch.into());
        }
        if stored.schema_version != self.profile.schema_version
            || stored.derived_index_revision != self.profile.derived_index_revision
            || stored.embedding_model != self.profile.embedding_model
            || stored.embedding_revision != self.profile.embedding_revision
            || stored.embedding_dimensions != self.profile.embedding_dimensions
            || stored.document_format_revision != self.profile.document_format_revision
            || stored.distance_metric != "cosine"
            || stored.text_search_configuration != self.profile.text_search_configuration
            || stored.extractor_revision != self.profile.extractor_revision
            || stored.reconciler_revision != self.profile.reconciler_revision
        {
            return Err(PostgresStoreError::InvalidStoredData(
                "embedding or schema profile mismatch".into(),
            ));
        }
        Ok(())
    }
}
