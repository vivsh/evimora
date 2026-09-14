use std::{sync::Arc, time::Instant};

use evimora::postgres::{EvidenceId, EvidenceSubmission, MemoryId, PostgresStore};
use evimora::{MemoryManager, SearchRequest, SearchResult, ValidTime};
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::json;
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::{
    EvaluationDataset, EvaluationError, EvaluationEvidence, EvaluationGroup, EvaluationRun,
    EvaluationRunManifest, QuestionObservation, RetrievedClaim,
};

/// Executes an already normalized benchmark through an application-configured manager.
#[derive(Clone)]
pub struct EvaluationRunner {
    manager: Arc<MemoryManager<PostgresStore>>,
    options: Arc<RunnerOptions>,
}

struct RunnerOptions {
    system_label: String,
    user_key: String,
    agent_prefix: String,
    search_limit: u32,
    candidate_limit: u32,
    group_concurrency: usize,
    reconciliation: bool,
}

/// Deferred-validation builder for a reproducible evaluation runner.
pub struct EvaluationRunnerBuilder {
    manager: Arc<MemoryManager<PostgresStore>>,
    system_label: Option<String>,
    user_key: String,
    agent_prefix: String,
    search_limit: u32,
    candidate_limit: u32,
    group_concurrency: usize,
    reconciliation: bool,
    errors: Vec<String>,
}

impl EvaluationRunner {
    /// Starts a builder around providers and persistence chosen by the application.
    pub fn builder(manager: MemoryManager<PostgresStore>) -> EvaluationRunnerBuilder {
        EvaluationRunnerBuilder {
            manager: Arc::new(manager),
            system_label: None,
            user_key: "evimora-eval".to_owned(),
            agent_prefix: "memory".to_owned(),
            search_limit: 10,
            candidate_limit: 50,
            group_concurrency: 1,
            reconciliation: false,
            errors: Vec::new(),
        }
    }

    /// Ingests isolated histories and records ranked retrieval provenance.
    pub async fn run(&self, dataset: &EvaluationDataset) -> Result<EvaluationRun, EvaluationError> {
        let run_id = Uuid::now_v7();
        let mut groups = stream::iter(dataset.groups.iter().cloned().enumerate())
            .map(|(index, group)| self.run_group(run_id, index, group))
            .buffer_unordered(self.options.group_concurrency)
            .try_collect::<Vec<_>>()
            .await?;
        groups.sort_by_key(|(index, _)| *index);
        let observations = groups.into_iter().flat_map(|(_, rows)| rows).collect();
        Ok(EvaluationRun {
            manifest: self.manifest(dataset, run_id),
            observations,
        })
    }

    async fn run_group(
        &self,
        run_id: Uuid,
        index: usize,
        group: EvaluationGroup,
    ) -> Result<(usize, Vec<QuestionObservation>), EvaluationError> {
        let scope = (
            self.options.user_key.clone(),
            format!("{}:{run_id}:{}", self.options.agent_prefix, group.id),
        );
        let mut sources = BTreeMap::new();
        for evidence in &group.evidence {
            let source = self
                .manager
                .store()
                .accept(&scope, submission(evidence, &group.id)?)
                .await?;
            let ids = self.manager.ingest(&source).await?.memory_ids;
            sources.insert(source.id, evidence.evidence_key.clone());
            if self.options.reconciliation {
                self.manager.reconcile(&scope, &ids).await?;
            }
        }
        let mut observations = Vec::with_capacity(group.questions.len());
        for question in &group.questions {
            let request = self.search_request(question)?;
            let started = Instant::now();
            let results = self.manager.search_with(&scope, request).await?;
            observations.push(observation(
                &group.id, question, results, &sources, started,
            )?);
        }
        Ok((index, observations))
    }

    fn search_request(
        &self,
        question: &crate::EvaluationQuestion,
    ) -> Result<SearchRequest, EvaluationError> {
        let mut request = SearchRequest::new(&question.question)?.history();
        request.limit = self.options.search_limit;
        request.candidate_limit = self.options.candidate_limit;
        request.timeline.valid_time = ValidTime::Any;
        request.timeline.reference_time = question.asked_at;
        Ok(request)
    }

    fn manifest(&self, dataset: &EvaluationDataset, run_id: Uuid) -> EvaluationRunManifest {
        EvaluationRunManifest {
            run_id,
            dataset: dataset.kind,
            dataset_revision: dataset.revision.clone(),
            dataset_variant: dataset.variant.clone(),
            source_sha256: dataset.source_sha256.clone(),
            granularity: dataset.granularity,
            system_label: self.options.system_label.clone(),
            search_limit: self.options.search_limit,
            candidate_limit: self.options.candidate_limit,
            reconciliation_enabled: self.options.reconciliation,
            evaluated_groups: dataset.groups.len(),
            observed_questions: dataset
                .groups
                .iter()
                .map(|group| group.questions.len())
                .sum(),
            completed_at: chrono::Utc::now(),
        }
    }
}

impl EvaluationRunnerBuilder {
    /// Records the exact provider, prompt, model, and configuration identity.
    pub fn system_label(mut self, label: impl Into<String>) -> Self {
        let label = label.into();
        if label.trim().is_empty() {
            self.errors
                .push("system label must not be empty".to_owned());
        }
        self.system_label = Some(label);
        self
    }

    /// Replaces the evaluation-only database scope prefix.
    pub fn scope(mut self, user_key: impl Into<String>, agent_prefix: impl Into<String>) -> Self {
        self.user_key = user_key.into();
        self.agent_prefix = agent_prefix.into();
        validate_scope_key("user key", &self.user_key, &mut self.errors);
        validate_scope_key("agent prefix", &self.agent_prefix, &mut self.errors);
        self
    }

    /// Sets final and per-channel candidate bounds.
    pub fn search_limits(mut self, result_limit: u32, candidate_limit: u32) -> Self {
        if result_limit == 0 || candidate_limit < result_limit {
            self.errors.push(
                "search limits require result_limit > 0 and candidate_limit >= result_limit"
                    .to_owned(),
            );
        }
        self.search_limit = result_limit;
        self.candidate_limit = candidate_limit;
        self
    }

    /// Bounds concurrently processed isolated histories.
    pub fn group_concurrency(mut self, concurrency: usize) -> Self {
        if concurrency == 0 || concurrency > 128 {
            self.errors
                .push("group concurrency must be between 1 and 128".to_owned());
        }
        self.group_concurrency = concurrency;
        self
    }

    /// Classifies each published source before ingesting the next source in its history.
    pub fn reconcile(mut self, enabled: bool) -> Self {
        self.reconciliation = enabled;
        self
    }

    /// Returns all accumulated configuration failures at the terminal step.
    pub fn build(self) -> Result<EvaluationRunner, EvaluationError> {
        let mut errors = self.errors;
        if self.system_label.is_none() {
            errors.push("system label is required".to_owned());
        }
        if !errors.is_empty() {
            return Err(EvaluationError::InvalidConfiguration(errors.join("; ")));
        }
        Ok(EvaluationRunner {
            manager: self.manager,
            options: Arc::new(RunnerOptions {
                system_label: self.system_label.unwrap_or_default(),
                user_key: self.user_key,
                agent_prefix: self.agent_prefix,
                search_limit: self.search_limit,
                candidate_limit: self.candidate_limit,
                group_concurrency: self.group_concurrency,
                reconciliation: self.reconciliation,
            }),
        })
    }
}

fn validate_scope_key(name: &str, value: &str, errors: &mut Vec<String>) {
    if value.trim().is_empty() || value.len() > 128 {
        errors.push(format!("{name} must contain 1 to 128 bytes"));
    }
}

fn submission(
    evidence: &EvaluationEvidence,
    group_id: &str,
) -> Result<EvidenceSubmission, EvaluationError> {
    let metadata = json!({
        "evaluation_group": group_id,
        "source_session_id": evidence.source_session_id,
        "source_turn_id": evidence.source_turn_id,
    });
    let submission =
        EvidenceSubmission::new(&evidence.evidence_key, &evidence.content)?.with_metadata(metadata);
    Ok(match evidence.observed_at {
        Some(observed_at) => submission.with_observed_at(observed_at),
        None => submission,
    })
}

fn observation(
    group_id: &str,
    question: &crate::EvaluationQuestion,
    results: Vec<SearchResult<MemoryId, EvidenceId>>,
    sources: &BTreeMap<EvidenceId, String>,
    started: Instant,
) -> Result<QuestionObservation, EvaluationError> {
    let retrieved = results
        .into_iter()
        .enumerate()
        .map(|(index, result)| {
            Ok(RetrievedClaim {
                memory_id: result.memory.id,
                evidence_key: sources
                    .get(&result.memory.evidence_id)
                    .cloned()
                    .ok_or_else(|| {
                        EvaluationError::InvalidConfiguration(
                            "retrieved source is absent from this history".into(),
                        )
                    })?,
                text: result.memory.content,
                rank: u32::try_from(index + 1).unwrap_or(u32::MAX),
                score: result.score,
                support_count: result.support_count,
            })
        })
        .collect::<Result<Vec<_>, EvaluationError>>()?;
    Ok(QuestionObservation {
        group_id: group_id.to_owned(),
        question_id: question.id.clone(),
        category: question.category.clone(),
        relevant_evidence_keys: question.relevant_evidence_keys.clone(),
        abstention: question.abstention,
        retrieved,
        retrieval_latency_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
    })
}
