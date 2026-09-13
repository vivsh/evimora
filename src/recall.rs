//! Backend-neutral recall receipts and validated telemetry reports.

use std::{collections::BTreeSet, fmt, str::FromStr};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use super::SearchResult;

/// Identity shared by one tracked retrieval and every outcome reported for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RecallId(Uuid);

impl RecallId {
    /// Creates a time-ordered UUIDv7 recall identity.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Returns the underlying UUID.
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl Default for RecallId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RecallId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for RecallId {
    type Err = uuid::Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(value).map(Self)
    }
}

impl From<Uuid> for RecallId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

/// One result included in a tracked retrieval receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallCandidate<Id> {
    /// Retrieved immutable claim identity.
    pub memory_id: Id,
    /// One-based rank in the final returned result order.
    pub rank: u32,
}

/// Immutable vocabulary for reporting outcomes against one retrieval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallReceipt<Scope, Id> {
    /// Unique identity of this tracked retrieval.
    pub id: RecallId,
    /// Native application scope; its validity is enforced by the caller and telemetry sink.
    pub scope: Scope,
    /// Time at which the retrieval completed.
    pub retrieved_at: DateTime<Utc>,
    /// Ordered memory identities returned to the application.
    pub candidates: Vec<RecallCandidate<Id>>,
}

impl<Scope, Id: Clone + Ord + fmt::Display> RecallReceipt<Scope, Id> {
    /// Creates a validated receipt at the current time.
    pub fn new(
        scope: Scope,
        candidates: Vec<RecallCandidate<Id>>,
    ) -> Result<Self, RecallError<Id>> {
        Self::at(scope, candidates, Utc::now())
    }

    /// Creates a receipt with an explicit completion time.
    pub fn at(
        scope: Scope,
        candidates: Vec<RecallCandidate<Id>>,
        retrieved_at: DateTime<Utc>,
    ) -> Result<Self, RecallError<Id>> {
        let receipt = Self {
            id: RecallId::new(),
            scope,
            retrieved_at,
            candidates,
        };
        receipt.validate()?;
        Ok(receipt)
    }

    /// Validates candidate identity and rank invariants; the sink validates native scope.
    pub fn validate(&self) -> Result<(), RecallError<Id>> {
        validate_candidates(&self.candidates)
    }
}

/// A tracked retrieval whose results are otherwise identical to untracked search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrackedSearch<Scope, Id, Source, Content = String> {
    /// Receipt used by optional outcome reports.
    pub receipt: RecallReceipt<Scope, Id>,
    /// Ordered structured search results.
    pub results: Vec<SearchResult<Id, Source, Content>>,
}

/// Observe-only recall event classes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecallEventKind {
    /// A sampled result was returned by retrieval.
    Retrieved,
    /// The application explicitly selected a result.
    Accepted,
    /// The application actually consumed a result.
    Used,
    /// The application explicitly rejected a result.
    Dismissed,
    /// Separately accepted evidence corrects a result.
    Corrected,
}

impl RecallEventKind {
    #[cfg(feature = "recall-postgres")]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Retrieved => "retrieved",
            Self::Accepted => "accepted",
            Self::Used => "used",
            Self::Dismissed => "dismissed",
            Self::Corrected => "corrected",
        }
    }
}

/// A validated, retry-safe group of recall events for one receipt.
#[derive(Debug, Clone, PartialEq)]
pub struct RecallBatch<Scope, Id, Source> {
    scope: Scope,
    recall_id: RecallId,
    events: Vec<RecallEvent<Id, Source>>,
}

impl<Scope: Clone, Id: Clone + Ord + fmt::Display, Source: Clone> RecallBatch<Scope, Id, Source> {
    /// Samples retrieved candidates deterministically at the supplied probability.
    ///
    /// Probability zero creates an empty batch, allowing durable retrieval telemetry
    /// to be disabled without a special caller branch.
    pub fn retrieved(
        receipt: &RecallReceipt<Scope, Id>,
        sample_probability: f64,
    ) -> Result<Self, RecallError<Id>> {
        receipt.validate()?;
        validate_probability(sample_probability)?;
        let events = sampled_retrieval_events(receipt, sample_probability);
        Ok(Self::from_events(receipt, events))
    }

    /// Reports claims explicitly selected by the application.
    pub fn accepted(
        receipt: &RecallReceipt<Scope, Id>,
        memory_ids: impl IntoIterator<Item = Id>,
    ) -> Result<Self, RecallError<Id>> {
        Self::outcomes(receipt, memory_ids, RecallEventKind::Accepted)
    }

    /// Reports claims actually consumed by the application.
    pub fn used(
        receipt: &RecallReceipt<Scope, Id>,
        memory_ids: impl IntoIterator<Item = Id>,
    ) -> Result<Self, RecallError<Id>> {
        Self::outcomes(receipt, memory_ids, RecallEventKind::Used)
    }

    /// Reports claims explicitly rejected by the application.
    pub fn dismissed(
        receipt: &RecallReceipt<Scope, Id>,
        memory_ids: impl IntoIterator<Item = Id>,
    ) -> Result<Self, RecallError<Id>> {
        Self::outcomes(receipt, memory_ids, RecallEventKind::Dismissed)
    }

    /// Reports claims corrected by separately accepted evidence.
    pub fn corrected(
        receipt: &RecallReceipt<Scope, Id>,
        corrections: impl IntoIterator<Item = (Id, Source)>,
    ) -> Result<Self, RecallError<Id>> {
        receipt.validate()?;
        let mut seen = BTreeSet::new();
        let membership = receipt_membership(receipt);
        let mut events = Vec::new();
        for (memory_id, evidence_id) in corrections {
            validate_reported_id(memory_id.clone(), &membership, &mut seen)?;
            events.push(RecallEvent::explicit(
                memory_id,
                RecallEventKind::Corrected,
                Some(evidence_id),
            ));
        }
        Ok(Self::from_events(receipt, events))
    }

    /// Returns the number of durable events in this batch.
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Returns whether sampling or an empty outcome selection produced no events.
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    fn outcomes(
        receipt: &RecallReceipt<Scope, Id>,
        memory_ids: impl IntoIterator<Item = Id>,
        kind: RecallEventKind,
    ) -> Result<Self, RecallError<Id>> {
        receipt.validate()?;
        let mut seen = BTreeSet::new();
        let membership = receipt_membership(receipt);
        let mut events = Vec::new();
        for memory_id in memory_ids {
            validate_reported_id(memory_id.clone(), &membership, &mut seen)?;
            events.push(RecallEvent::explicit(memory_id, kind, None));
        }
        Ok(Self::from_events(receipt, events))
    }

    fn from_events(
        receipt: &RecallReceipt<Scope, Id>,
        events: Vec<RecallEvent<Id, Source>>,
    ) -> Self {
        Self {
            scope: receipt.scope.clone(),
            recall_id: receipt.id,
            events,
        }
    }

    /// Borrows the native scope used by the application-owned telemetry sink.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Returns the receipt identity shared by these events.
    pub const fn recall_id(&self) -> RecallId {
        self.recall_id
    }

    /// Borrows validated native-key events for an application-owned telemetry sink.
    pub fn events(&self) -> &[RecallEvent<Id, Source>] {
        &self.events
    }
}

/// One observe-only telemetry event; batch access is read-only and never mutates memory.
#[derive(Debug, Clone, PartialEq)]
pub struct RecallEvent<Id, Source> {
    /// Event identity; durable sinks should also deduplicate by receipt, memory and event kind.
    pub id: Uuid,
    /// Store-native claim identity.
    pub memory_id: Id,
    /// Reported observation or explicit outcome.
    pub kind: RecallEventKind,
    /// One-based retrieval rank, present for sampled retrieval events.
    pub rank: Option<u32>,
    /// Observation timestamp.
    pub occurred_at: DateTime<Utc>,
    /// Native source identity supplied with a correction outcome.
    pub correction_evidence_id: Option<Source>,
    /// Retrieval sampling probability; explicit outcomes use one.
    pub sample_probability: f64,
}

impl<Id: Clone + Ord + fmt::Display, Source: Clone> RecallEvent<Id, Source> {
    fn retrieved(
        candidate: RecallCandidate<Id>,
        occurred_at: DateTime<Utc>,
        probability: f64,
    ) -> Self {
        Self {
            id: Uuid::now_v7(),
            memory_id: candidate.memory_id,
            kind: RecallEventKind::Retrieved,
            rank: Some(candidate.rank),
            occurred_at,
            correction_evidence_id: None,
            sample_probability: probability,
        }
    }

    fn explicit(
        memory_id: Id,
        kind: RecallEventKind,
        correction_evidence_id: Option<Source>,
    ) -> Self {
        Self {
            id: Uuid::now_v7(),
            memory_id,
            kind,
            rank: None,
            occurred_at: Utc::now(),
            correction_evidence_id,
            sample_probability: 1.0,
        }
    }
}

/// Validation failures raised before telemetry reaches a durable backend.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum RecallError<Id> {
    /// Receipt candidates repeated an identity.
    #[error("recall receipt contains duplicate {0}")]
    DuplicateReceiptField(&'static str),
    /// Receipt ranks must be one-based.
    #[error("recall candidate rank must be greater than zero")]
    InvalidRank,
    /// Receipt ranks must exactly match their one-based result positions.
    #[error("recall candidate ranks must be contiguous and match result order")]
    InvalidRankOrder,
    /// A reported memory was not returned by this receipt.
    #[error("reported memory {0} does not belong to the recall receipt")]
    ForeignMemory(Id),
    /// A report repeated one memory identity.
    #[error("reported memory {0} occurs more than once")]
    DuplicateMemory(Id),
    /// Retrieved sampling must be finite and within the closed unit interval.
    #[error("retrieved sample probability must be finite and between zero and one")]
    InvalidSampleProbability,
}

fn validate_candidates<Id: Clone + Ord + fmt::Display>(
    candidates: &[RecallCandidate<Id>],
) -> Result<(), RecallError<Id>> {
    let mut ids = BTreeSet::new();
    for (position, candidate) in candidates.iter().enumerate() {
        if candidate.rank == 0 {
            return Err(RecallError::InvalidRank);
        }
        if usize::try_from(candidate.rank).ok() != position.checked_add(1) {
            return Err(RecallError::InvalidRankOrder);
        }
        if !ids.insert(candidate.memory_id.clone()) {
            return Err(RecallError::DuplicateReceiptField("memory identity"));
        }
    }
    Ok(())
}

fn validate_probability<Id>(probability: f64) -> Result<(), RecallError<Id>> {
    if probability.is_finite() && (0.0..=1.0).contains(&probability) {
        Ok(())
    } else {
        Err(RecallError::InvalidSampleProbability)
    }
}

fn receipt_membership<Scope, Id: Clone + Ord + fmt::Display>(
    receipt: &RecallReceipt<Scope, Id>,
) -> BTreeSet<Id> {
    receipt
        .candidates
        .iter()
        .map(|candidate| candidate.memory_id.clone())
        .collect()
}

fn validate_reported_id<Id: Clone + Ord + fmt::Display>(
    memory_id: Id,
    membership: &BTreeSet<Id>,
    seen: &mut BTreeSet<Id>,
) -> Result<(), RecallError<Id>> {
    if !membership.contains(&memory_id) {
        return Err(RecallError::ForeignMemory(memory_id));
    }
    if !seen.insert(memory_id.clone()) {
        return Err(RecallError::DuplicateMemory(memory_id));
    }
    Ok(())
}

fn sampled_retrieval_events<Scope, Id: Clone + Ord + fmt::Display, Source: Clone>(
    receipt: &RecallReceipt<Scope, Id>,
    probability: f64,
) -> Vec<RecallEvent<Id, Source>> {
    if probability == 0.0 {
        return Vec::new();
    }
    receipt
        .candidates
        .iter()
        .filter(|candidate| sampled(receipt.id, candidate.rank, probability))
        .cloned()
        .map(|candidate| RecallEvent::retrieved(candidate, receipt.retrieved_at, probability))
        .collect()
}

fn sampled(recall_id: RecallId, rank: u32, probability: f64) -> bool {
    if probability == 1.0 {
        return true;
    }
    let recall = recall_id.as_uuid().as_u128();
    let memory = u128::from(rank);
    let mixed = recall ^ memory.rotate_left(61) ^ 0x9e37_79b9_7f4a_7c15_6a09_e667_f3bc_c909;
    let bucket = (mixed ^ (mixed >> 64)) as u64;
    (bucket as f64) / (u64::MAX as f64) < probability
}

#[cfg(test)]
mod tests;
