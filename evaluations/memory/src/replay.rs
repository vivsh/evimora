//! Chronological quality comparison through the public manager and context assembler.

use std::collections::BTreeMap;
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use evimora::context::{ContextAssembler, ContextOptions};
use evimora::postgres::{EvidenceId, PostgresStore};
use evimora::{MemoryManager, SearchRequest};
use serde::{Deserialize, Serialize};

use crate::baseline::EvaluationDatabase;
use crate::fixtures::{self, FixtureEmbedding};
use crate::{EvaluationError, EvaluationEvidence};

/// A committed fixture action or query within an isolated evidence scope.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ReplayStep {
    /// Accept immutable records, publish them as one batch, and classify their relations.
    PublishBatch {
        /// Ordered sources in the batch.
        evidence: Vec<EvaluationEvidence>,
    },
    /// Mark a previously accepted source stale.
    Invalidate {
        /// Previously accepted source key.
        evidence_key: String,
    },
    /// Delete a previously accepted source.
    Delete {
        /// Previously accepted source key.
        evidence_key: String,
    },
    /// Evaluate retrieval and rendered context at the current point in the fixture.
    Ask {
        /// Stable question identifier.
        id: String,
        /// Complete query and temporal options.
        request: Box<SearchRequest>,
        /// Each inner list contains interchangeable evidence keys for one fact.
        expected: Vec<Vec<String>>,
        /// Evidence keys that must never reach the rendered context.
        forbidden: Vec<String>,
    },
}

/// Query policy compared against current defaults on the same committed replay state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayPolicy {
    /// Preserve the request's original weights.
    Default,
    /// Add a current-time reference for requests whose fixture timeline is unspecified.
    ExplicitRecency,
}

/// Evidence observed at retrieval and after applying the context budget.
#[derive(Debug, Serialize)]
pub struct ReplayObservation {
    /// Stable fixture question ID.
    pub id: String,
    /// Evaluated ranking policy.
    pub policy: ReplayPolicy,
    /// Evidence keys in result order.
    pub retrieved: Vec<String>,
    /// Evidence keys that made it into complete context groups.
    pub context: Vec<String>,
    /// Fraction of expected evidence groups in search results.
    pub retrieved_recall: Option<f64>,
    /// Fraction of expected evidence groups in the context.
    pub context_recall: Option<f64>,
    /// Reciprocal rank of the first relevant search result.
    pub reciprocal_rank: Option<f64>,
    /// Known wrong evidence entering the rendered context.
    pub forbidden_context: Vec<String>,
    /// Whether an answerless query produced any context.
    pub unsupported_context: bool,
    /// Search and assembly time in microseconds.
    pub elapsed_us: u64,
}

/// Paired chronological replay results.
#[derive(Debug, Serialize)]
pub struct ReplayReport {
    /// PostgreSQL identity of the isolated fixture.
    pub postgres_version: String,
    /// pgvector version.
    pub pgvector_version: String,
    /// Stable provider identity for this run.
    pub embedding_model: String,
    /// Observations in fixture order.
    pub observations: Vec<ReplayObservation>,
}

/// Runs the replay in one isolated PostgreSQL schema and always attempts schema cleanup.
pub async fn run_replay(
    database_url: &str,
    steps: &[ReplayStep],
) -> Result<ReplayReport, EvaluationError> {
    run_replay_with(database_url, steps, FixtureEmbedding).await
}

#[cfg(feature = "fastembed")]
/// Runs the same replay with the pinned local FastEmbed provider.
pub async fn run_fastembed_replay(
    database_url: &str,
    steps: &[ReplayStep],
    cache: std::path::PathBuf,
) -> Result<ReplayReport, EvaluationError> {
    run_replay_with(database_url, steps, fixtures::fastembed(cache).await?).await
}

/// Creates one isolated fixture with the supplied embedding profile and drops it after use.
async fn run_replay_with(
    database_url: &str,
    steps: &[ReplayStep],
    embedder: impl evimora::EmbeddingProvider + 'static,
) -> Result<ReplayReport, EvaluationError> {
    let profile = fixtures::profile(&embedder);
    let embedding_model = profile.embedding_model.clone();
    let database = EvaluationDatabase::create(database_url, &profile, 4).await?;
    let outcome = async {
        let manager = fixtures::manager(&database.pool, profile, embedder).await?;
        let observations = replay(&manager, steps).await?;
        Ok(ReplayReport {
            postgres_version: database.postgres_version().await?,
            pgvector_version: database.pgvector_version().await?,
            embedding_model,
            observations,
        })
    }
    .await;
    database.finish(outcome).await
}

/// Applies fixture actions in order so later evidence cannot affect an earlier question.
async fn replay(
    manager: &MemoryManager<PostgresStore>,
    steps: &[ReplayStep],
) -> Result<Vec<ReplayObservation>, EvaluationError> {
    let scope = ("replay".to_owned(), "fixture".to_owned());
    let mut evidence_keys = BTreeMap::new();
    let mut observations = Vec::new();
    for step in steps {
        match step {
            ReplayStep::PublishBatch { evidence } => {
                let mut sources = Vec::with_capacity(evidence.len());
                for item in evidence {
                    let submission = fixtures::evidence(
                        &item.evidence_key,
                        &item.content,
                        item.observed_at.unwrap_or(DateTime::UNIX_EPOCH),
                    )?;
                    let source = manager.store().accept(&scope, submission).await?;
                    evidence_keys.insert(source.id, item.evidence_key.as_str());
                    sources.push(source);
                }
                let published = manager.ingest_many(&sources).await?;
                for id in published.memory_ids {
                    manager.reconcile(&scope, &[id]).await?;
                }
            }
            ReplayStep::Invalidate { evidence_key } => {
                manager.store().mark_stale(&scope, evidence_key).await?;
            }
            ReplayStep::Delete { evidence_key } => {
                manager.store().delete(&scope, evidence_key).await?;
            }
            ReplayStep::Ask {
                id,
                request,
                expected,
                forbidden,
            } => {
                for policy in [ReplayPolicy::Default, ReplayPolicy::ExplicitRecency] {
                    let mut request = request.as_ref().clone();
                    if policy == ReplayPolicy::ExplicitRecency
                        && request.timeline == Default::default()
                    {
                        request.timeline.reference_time = Some(Utc::now());
                    }
                    let started = Instant::now();
                    let hits = manager.search_with(&scope, request).await?;
                    let context = ContextAssembler::compact()
                        .assemble(&hits, ContextOptions::default())
                        .map_err(|error| {
                            EvaluationError::InvalidConfiguration(error.to_string())
                        })?;
                    let elapsed_us =
                        u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                    let retrieved = resolve_keys(
                        &evidence_keys,
                        hits.iter().map(|hit| hit.memory.evidence_id),
                    )?;
                    let selected = resolve_keys(
                        &evidence_keys,
                        context
                            .groups
                            .iter()
                            .flat_map(|group| group.claims())
                            .map(|hit| hit.memory.evidence_id),
                    )?;
                    let reciprocal_rank = (!expected.is_empty()).then(|| {
                        retrieved
                            .iter()
                            .position(|key| expected.iter().any(|group| group.contains(key)))
                            .map_or(0.0, |rank| 1.0 / (rank + 1) as f64)
                    });
                    observations.push(ReplayObservation {
                        id: id.clone(),
                        policy,
                        retrieved_recall: recall(&retrieved, expected),
                        context_recall: recall(&selected, expected),
                        reciprocal_rank,
                        forbidden_context: selected
                            .iter()
                            .filter(|key| forbidden.contains(key))
                            .cloned()
                            .collect(),
                        unsupported_context: expected.is_empty() && !selected.is_empty(),
                        retrieved,
                        context: selected,
                        elapsed_us,
                    });
                }
            }
        }
    }
    Ok(observations)
}

/// Rejects a result whose provenance did not originate in the active fixture.
fn resolve_keys(
    evidence_keys: &BTreeMap<EvidenceId, &str>,
    ids: impl Iterator<Item = EvidenceId>,
) -> Result<Vec<String>, EvaluationError> {
    ids.map(|id| {
        evidence_keys
            .get(&id)
            .map(|key| (*key).to_owned())
            .ok_or_else(|| {
                EvaluationError::InvalidConfiguration("replay returned foreign evidence".into())
            })
    })
    .collect()
}

fn recall(actual: &[String], expected: &[Vec<String>]) -> Option<f64> {
    (!expected.is_empty()).then(|| {
        expected
            .iter()
            .filter(|group| group.iter().any(|key| actual.contains(key)))
            .count() as f64
            / expected.len() as f64
    })
}

/// Builds fixed-time regression cases for relevance, lifecycle, and relations.
pub fn default_replay() -> Result<Vec<ReplayStep>, EvaluationError> {
    let old = DateTime::UNIX_EPOCH + Duration::days(19_700);
    let recent = old + Duration::days(365);
    let ask = |id: &str, request, wanted: &[&str], forbidden: &[&str]| ReplayStep::Ask {
        id: id.into(),
        request: Box::new(request),
        expected: wanted.iter().map(|key| vec![(*key).to_owned()]).collect(),
        forbidden: forbidden.iter().map(|key| (*key).into()).collect(),
    };
    let lexical = |text| -> Result<SearchRequest, EvaluationError> {
        let mut req = SearchRequest::new(text)?;
        req.weights.vector = 0.0;
        Ok(req)
    };
    let hybrid_cutoff = |text| -> Result<SearchRequest, EvaluationError> {
        let mut request = SearchRequest::new(text)?;
        request.minimum_fused_score = 0.02;
        Ok(request)
    };
    Ok(vec![
        publish_fixture("platform-blue", "Harbor train platform blue", old),
        publish_fixture("distractor", "Dated event bakery opened", recent),
        ask(
            "ordinary-distractor",
            lexical("Harbor platform")?,
            &["platform-blue"],
            &["distractor"],
        ),
        ask(
            "answerless",
            lexical("astronomy observatory")?,
            &[],
            &["distractor"],
        ),
        ask(
            "hybrid-answerless-cutoff",
            hybrid_cutoff("astronomy observatory")?,
            &[],
            &["distractor", "platform-blue"],
        ),
        ask(
            "hybrid-match-with-cutoff",
            hybrid_cutoff("Harbor platform")?,
            &["platform-blue"],
            &["distractor"],
        ),
        ask(
            "explicit-time",
            lexical("bakery")?.as_of(recent),
            &["distractor"],
            &[],
        ),
        publish_fixture("platform-green", "Harbor train platform green", recent),
        ask(
            "after-correction",
            lexical("Harbor platform")?,
            &["platform-green"],
            &["platform-blue"],
        ),
        ask(
            "before-correction",
            lexical("Harbor platform")?.as_of(old),
            &["platform-blue"],
            &["platform-green", "distractor"],
        ),
        publish_fixture("conflict-one", "Fixture conflict: meeting = Tuesday", old),
        publish_fixture("conflict-two", "Fixture conflict: meeting = Thursday", old),
        ask(
            "whole-conflict",
            lexical("meeting")?,
            &["conflict-one", "conflict-two"],
            &[],
        ),
        ReplayStep::Invalidate {
            evidence_key: "conflict-two".into(),
        },
        ask(
            "invalidate",
            lexical("meeting")?,
            &["conflict-one"],
            &["conflict-two"],
        ),
        ReplayStep::Delete {
            evidence_key: "platform-green".into(),
        },
        ask(
            "delete-correction",
            lexical("Harbor platform")?,
            &["platform-blue"],
            &["platform-green"],
        ),
    ])
}

/// Labels a fixture source with stable provenance and a fixed observation time.
fn publish_fixture(key: &str, text: &str, observed_at: DateTime<Utc>) -> ReplayStep {
    ReplayStep::PublishBatch {
        evidence: vec![EvaluationEvidence {
            evidence_key: key.into(),
            content: text.into(),
            observed_at: Some(observed_at),
            source_session_id: "fixture".into(),
            source_turn_id: None,
        }],
    }
}
