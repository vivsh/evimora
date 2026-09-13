use super::models::EvidenceRow;
use super::{
    EvidenceSubmission, MemoryProfile, MemoryRepository, PostgresStoreError, hybrid_search,
};
use crate::postgres::{EvidenceId, MemoryId, StoredEvidence};
use crate::{
    EmbeddingProfile, MemoryLimits, MemoryStore, PreparedMemory, PreparedSearch,
    ReconciliationDecision, ReconciliationSnapshot, ReconciliationStore, SearchResult,
};
use chrono::Utc;

/// Ready-made PostgreSQL store over the existing migrated Evimora schema.
/// Applications own scheduling and leases; storage uses only short atomic transactions.
#[derive(Clone)]
pub struct PostgresStore<Content = String> {
    content: std::marker::PhantomData<Content>,
    repository: MemoryRepository,
    profile: MemoryProfile,
}

impl<Content: crate::MemoryContent> PostgresStore<Content> {
    /// Configures native PostgreSQL persistence; validation occurs when the core manager builds.
    pub fn new(pool: mool::DbPool, profile: MemoryProfile) -> Self {
        Self {
            content: std::marker::PhantomData,
            repository: MemoryRepository::new(pool),
            profile,
        }
    }

    /// Accepts immutable evidence into this backend's optional owned evidence table.
    /// Same scoped key/content returns the original record; changed content is rejected.
    pub async fn accept(
        &self,
        scope: &(String, String),
        submission: EvidenceSubmission,
    ) -> Result<StoredEvidence, PostgresStoreError> {
        if scope.0.trim().is_empty()
            || scope.1.trim().is_empty()
            || scope.0.len() > 512
            || scope.1.len() > 512
            || submission.evidence_key.trim().is_empty()
            || submission.evidence_key.len() > 512
            || submission.content.trim().is_empty()
            || !submission.metadata.is_object()
        {
            return Err(PostgresStoreError::InvalidInput(
                "invalid scope, evidence key, content or metadata".into(),
            ));
        }
        let now = Utc::now();
        let row = EvidenceRow {
            id: EvidenceId::new().as_uuid(),
            user_key: scope.0.clone(),
            agent_key: scope.1.clone(),
            evidence_key: submission.evidence_key,
            content_hash: super::repository::sha256(&submission.content),
            content: submission.content,
            metadata: submission.metadata,
            observed_at: submission.observed_at.unwrap_or(now),
            created_at: now,
            processed_at: None,
            extractor_revision: self.profile.extractor_revision.clone(),
            reconciler_revision: Some(self.profile.reconciler_revision.clone()),
            stale: false,
        };
        let (stored, _) = self.repository.accept_evidence(row).await?;
        self.repository
            .evidence(&scope.0, &scope.1, &stored.evidence_key)
            .await?
            .ok_or(PostgresStoreError::EvidenceNotFound)
    }

    /// Loads accepted evidence without creating a job or acquiring a processing lease.
    pub async fn get(
        &self,
        scope: &(String, String),
        evidence_key: &str,
    ) -> Result<Option<StoredEvidence>, PostgresStoreError> {
        self.repository
            .evidence(&scope.0, &scope.1, evidence_key)
            .await
    }

    /// Rebuilds a pending retrieval projection explicitly, bounded by the supplied claim limit.
    pub async fn refresh_projection(
        &self,
        scope: &(String, String),
        claim_limit: u32,
    ) -> Result<usize, PostgresStoreError> {
        self.repository
            .rebuild_projection(&scope.0, &scope.1, claim_limit)
            .await
    }

    /// Invalidates evidence and all derived claims using the backend's atomic lifecycle operation.
    pub async fn mark_stale(
        &self,
        scope: &(String, String),
        evidence_key: &str,
    ) -> Result<(), PostgresStoreError> {
        self.repository
            .mark_stale(
                &scope.0,
                &scope.1,
                evidence_key,
                MemoryLimits::default().max_foreground_projection_nodes,
            )
            .await
    }

    /// Deletes one scoped evidence record and its dependent data explicitly.
    pub async fn delete(
        &self,
        scope: &(String, String),
        evidence_key: &str,
    ) -> Result<(), PostgresStoreError> {
        self.repository
            .delete_evidence(
                &scope.0,
                &scope.1,
                evidence_key,
                MemoryLimits::default().max_foreground_projection_nodes,
            )
            .await
    }
}

impl<Content: crate::MemoryContent> MemoryStore for PostgresStore<Content> {
    type Content = Content;
    type Evidence = StoredEvidence;
    type Scope = (String, String);
    type EvidenceId = EvidenceId;
    type MemoryId = MemoryId;
    type Error = PostgresStoreError;

    async fn validate(
        &self,
        profile: &EmbeddingProfile,
        content: &crate::ContentProfile,
    ) -> Result<(), Self::Error> {
        if self.profile.schema_version != 4
            || &self.profile.content != content
            || content != &crate::ContentProfile::of::<Content>()?
        {
            return Err(PostgresStoreError::Content(
                crate::ContentError::ProfileMismatch,
            ));
        }
        if self.profile.embedding_model != profile.model
            || self.profile.embedding_revision != profile.revision
            || usize::try_from(self.profile.embedding_dimensions).ok() != Some(profile.dimensions)
            || self.profile.document_format_revision != profile.document_format_revision
        {
            return Err(PostgresStoreError::InvalidStoredData(
                "configured embedding profile mismatch".into(),
            ));
        }
        let stored = self.repository.profile().await?;
        if stored.content_schema_id != content.schema_id
            || stored.content_revision != content.revision
            || stored.content_schema_hash != super::schema::schema_hash_hex(&content.schema_hash)
        {
            return Err(PostgresStoreError::Content(
                crate::ContentError::ProfileMismatch,
            ));
        }
        if stored.schema_version != self.profile.schema_version
            || stored.derived_index_revision != self.profile.derived_index_revision
            || stored.embedding_model != profile.model
            || stored.embedding_revision != profile.revision
            || usize::try_from(stored.embedding_dimensions).ok() != Some(profile.dimensions)
            || stored.document_format_revision != profile.document_format_revision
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

    async fn publish(
        &self,
        evidence: &StoredEvidence,
        memories: &[PreparedMemory<Content>],
    ) -> Result<Vec<MemoryId>, Self::Error> {
        self.repository.publish_embedded(evidence, memories).await
    }

    async fn search(
        &self,
        scope: &Self::Scope,
        search: &PreparedSearch,
    ) -> Result<Vec<SearchResult<MemoryId, EvidenceId, Content>>, Self::Error> {
        hybrid_search(
            &self.repository,
            (&scope.0, &scope.1),
            &search.request,
            search.embedding.as_ref(),
            self.profile.embedding_dimensions,
            &self.profile.text_search_configuration,
            MemoryLimits::default().max_retrieval_relation_edges,
        )
        .await
    }
}

impl<Content: crate::MemoryContent> ReconciliationStore for PostgresStore<Content> {
    type Revision = i64;

    async fn load_reconciliation(
        &self,
        scope: &Self::Scope,
        ids: &[MemoryId],
        limits: &MemoryLimits,
    ) -> Result<ReconciliationSnapshot<MemoryId, i64, Content>, Self::Error> {
        self.repository
            .load_embedded_reconciliation(
                scope,
                ids,
                limits,
                &self.profile.text_search_configuration,
            )
            .await
    }

    async fn publish_reconciliation(
        &self,
        scope: &Self::Scope,
        snapshot: &ReconciliationSnapshot<MemoryId, i64, Content>,
        decisions: &[ReconciliationDecision<MemoryId>],
        revision: &str,
    ) -> Result<(), Self::Error> {
        if revision != self.profile.reconciler_revision {
            return Err(PostgresStoreError::InvalidStoredData(
                "reconciler profile mismatch".into(),
            ));
        }
        self.repository
            .commit_embedded_reconciliation(scope, snapshot, decisions, revision)
            .await
    }
}
