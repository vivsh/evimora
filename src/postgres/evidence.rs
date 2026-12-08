use super::EvidenceId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Matches SQLx's PostgreSQL timestamp encoding: signed microseconds from 2000-01-01.
/// Round-trip normalization keeps unaccepted preview and later accepted evidence equivalent,
/// including timestamps before the PostgreSQL epoch and sub-microsecond source precision.
pub(super) fn postgres_observed_at(
    observed_at: DateTime<Utc>,
) -> Result<DateTime<Utc>, super::PostgresStoreError> {
    let invalid =
        || super::PostgresStoreError::InvalidInput("observation time out of range".into());
    let epoch = DateTime::from_timestamp(946_684_800, 0).ok_or_else(invalid)?;
    let micros = observed_at
        .signed_duration_since(epoch)
        .num_microseconds()
        .ok_or_else(invalid)?;
    epoch
        .checked_add_signed(chrono::Duration::microseconds(micros))
        .ok_or_else(invalid)
}

/// Immutable source submitted to the optional PostgreSQL evidence table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceSubmission {
    pub(super) evidence_key: String,
    pub(super) content: String,
    pub(super) observed_at: Option<DateTime<Utc>>,
    pub(super) metadata: JsonValue,
}

impl EvidenceSubmission {
    /// Validates the same immutable submission contract for acceptance and read-only resolution.
    pub(super) fn validate(
        &self,
        scope: &(String, String),
    ) -> Result<(), super::PostgresStoreError> {
        if scope.0.trim().is_empty()
            || scope.1.trim().is_empty()
            || scope.0.len() > 512
            || scope.1.len() > 512
            || self.evidence_key.trim().is_empty()
            || self.evidence_key.len() > 512
            || self.content.trim().is_empty()
            || !self.metadata.is_object()
        {
            return Err(super::PostgresStoreError::InvalidInput(
                "invalid scope, evidence key, content or metadata".into(),
            ));
        }
        Ok(())
    }

    /// Creates a submission; blank keys/content and keys exceeding 512 bytes are rejected.
    pub fn new(
        evidence_key: impl Into<String>,
        content: impl Into<String>,
    ) -> Result<Self, super::PostgresStoreError> {
        let evidence_key = evidence_key.into();
        let content = content.into();
        if evidence_key.trim().is_empty() || evidence_key.len() > 512 || content.trim().is_empty() {
            return Err(super::PostgresStoreError::InvalidInput(
                "evidence requires nonblank content and a nonblank key of at most 512 bytes".into(),
            ));
        }
        Ok(Self {
            evidence_key,
            content,
            observed_at: None,
            metadata: JsonValue::Object(Default::default()),
        })
    }

    /// Sets the observation time used to interpret relative temporal language.
    pub fn with_observed_at(mut self, observed_at: DateTime<Utc>) -> Self {
        self.observed_at = Some(observed_at);
        self
    }

    /// Attaches opaque metadata; acceptance requires a JSON object.
    pub fn with_metadata(mut self, metadata: JsonValue) -> Self {
        self.metadata = metadata;
        self
    }
}

/// One immutable, normalized evidence item owned by Evimora.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredEvidence {
    /// Internal UUIDv7 identity.
    pub id: EvidenceId,
    /// Application scope owning the evidence.
    pub user_key: String,
    /// Agent scope owning the evidence.
    pub agent_key: String,
    /// Application-supplied idempotency and provenance key.
    pub evidence_key: String,
    /// Immutable normalized textual content.
    pub content: String,
    /// Application metadata that Evimora does not interpret.
    pub metadata: JsonValue,
    /// Time used to resolve relative temporal language.
    pub observed_at: DateTime<Utc>,
    /// Evidence acceptance time.
    pub created_at: DateTime<Utc>,
    /// Whether the source is excluded by default from retrieval.
    pub stale: bool,
    /// Successful publication time, including zero-claim extraction.
    pub processed_at: Option<DateTime<Utc>>,
}

impl crate::Evidence for StoredEvidence {
    fn content(&self) -> &str {
        &self.content
    }
    fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }
}
