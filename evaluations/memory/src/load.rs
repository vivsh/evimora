//! Open-loop benchmarks against disposable Evimora PostgreSQL schemas.

mod fixture;
mod schedule;

use evimora::EmbeddingProvider;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::EvaluationError;
use crate::baseline::EvaluationDatabase;
use crate::fixtures::{self, FixtureEmbedding};

pub use schedule::{LatencyPercentiles, OperationReport, PhaseReport};

/// Deterministic collection of scopes to seed before measuring.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LoadFixture {
    /// Seed for per-scope text and the offered query stream.
    pub seed: u64,
    /// Scope cardinalities, largest scopes first during request selection.
    pub scope_bands: Vec<ScopeBand>,
    /// Percent of reads directed to the largest one percent of scopes.
    pub hot_scope_percent: u8,
}

/// A set of identically sized evidence scopes.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeBand {
    /// Number of independently partitioned scopes.
    pub scopes: u32,
    /// Claims initially published per scope.
    pub claims_per_scope: u32,
}

/// Parameters for a single bounded load-generator run.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LoadRun {
    /// Consecutive phases, including any warmup or recovery phases.
    pub phases: Vec<LoadPhase>,
    /// End-to-end deadline relative to offered arrival.
    pub request_deadline_ms: u64,
    /// Maximum number of unfinished operations held by the benchmark process.
    pub max_in_flight: usize,
    /// PostgreSQL pool capacity on this benchmark process.
    pub pool_connections: u32,
    /// Add an explicit recency anchor to ordinary search traffic to compare its cost.
    #[serde(default)]
    pub explicit_recency: bool,
}

/// A continuous interval with an independently scheduled rate for each operation.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LoadPhase {
    /// Stable label for comparison across runs.
    pub name: String,
    /// Nominal phase duration in seconds.
    pub seconds: u64,
    /// Optional deadline override for burst or recovery phases.
    #[serde(default)]
    pub deadline_ms: Option<u64>,
    /// Open-loop search rate.
    pub searches_per_second: u32,
    /// Open-loop eight-claim batch publication rate.
    #[serde(default)]
    pub ingestion_batches_per_second: u32,
    /// Open-loop reconciliation rate.
    #[serde(default)]
    pub reconciliations_per_second: u32,
    /// Open-loop source invalidation rate.
    #[serde(default)]
    pub invalidations_per_second: u32,
}

/// Machine-readable fixture identity, database versions, and observed results.
#[derive(Debug, Serialize)]
pub struct LoadReport {
    /// Workload seed and scope distribution used by the runner.
    pub fixture: LoadFixture,
    /// SHA-256 of the serialized fixture definition.
    pub fixture_sha256: String,
    /// Initial number of scopes.
    pub seeded_scopes: usize,
    /// Initial number of claims.
    pub seeded_claims: u64,
    /// Actual request schedule and resource bounds.
    pub run: LoadRun,
    /// PostgreSQL server version string.
    pub postgres_version: String,
    /// Installed pgvector extension version.
    pub pgvector_version: String,
    /// Actual embedding provider/model identity.
    pub embedding_model: String,
    /// Actual embedding revision.
    pub embedding_revision: String,
    /// Results attributed to the phase in which requests were offered.
    pub phases: Vec<PhaseReport>,
}

/// Seeds a disposable schema and exercises the public search and write paths.
pub async fn run_load(
    database_url: &str,
    fixture: LoadFixture,
    run: LoadRun,
) -> Result<LoadReport, EvaluationError> {
    run_with(database_url, fixture, run, FixtureEmbedding).await
}

#[cfg(feature = "fastembed")]
/// Uses the pinned local FastEmbed provider for both seed and query embeddings.
pub async fn run_fastembed_load(
    database_url: &str,
    fixture: LoadFixture,
    run: LoadRun,
    cache: std::path::PathBuf,
) -> Result<LoadReport, EvaluationError> {
    run_with(
        database_url,
        fixture,
        run,
        fixtures::fastembed(cache).await?,
    )
    .await
}

/// Builds the validated fixture before admitting measured arrivals and drops it afterward.
async fn run_with(
    database_url: &str,
    fixture: LoadFixture,
    run: LoadRun,
    embedder: impl EmbeddingProvider + 'static,
) -> Result<LoadReport, EvaluationError> {
    validate(&fixture, &run)?;
    let profile = fixtures::profile(&embedder);
    let embedding_model = profile.embedding_model.clone();
    let embedding_revision = profile.embedding_revision.clone();
    let database = EvaluationDatabase::create(database_url, &profile, run.pool_connections).await?;
    let outcome = async {
        let manager =
            std::sync::Arc::new(fixtures::manager(&database.pool, profile, embedder).await?);
        let scopes = fixture::seed(&manager, &fixture, run.pool_connections as usize).await?;
        mool::query("ANALYZE evimora_memories")
            .execute(&mut database.pool.clone())
            .await?;
        let seeded_scopes = scopes.len();
        let seeded_claims = scopes.iter().map(|scope| u64::from(scope.claims)).sum();
        let phases = schedule::execute(manager, scopes, &fixture, &run).await?;
        let fixture_sha256 = format!("{:x}", Sha256::digest(serde_json::to_vec(&fixture)?));
        Ok(LoadReport {
            fixture,
            fixture_sha256,
            seeded_scopes,
            seeded_claims,
            run,
            postgres_version: database.postgres_version().await?,
            pgvector_version: database.pgvector_version().await?,
            embedding_model,
            embedding_revision,
            phases,
        })
    }
    .await;
    database.finish(outcome).await
}

/// Checks fixture shape and finite workload bounds before schema creation.
fn validate(fixture: &LoadFixture, run: &LoadRun) -> Result<(), EvaluationError> {
    let scope_count = fixture
        .scope_bands
        .iter()
        .map(|band| u64::from(band.scopes))
        .sum::<u64>();
    if !(1..=100_000).contains(&scope_count)
        || fixture.hot_scope_percent > 100
        || fixture
            .scope_bands
            .iter()
            .any(|band| band.scopes == 0 || band.claims_per_scope < 3)
    {
        return Err(configuration(
            "require 1–100000 scopes, at least three claims per scope, and a hot scope percentage in 0–100",
        ));
    }
    if !(1..=128).contains(&run.phases.len())
        || !(1..=60_000).contains(&run.request_deadline_ms)
        || !(1..=65_536).contains(&run.max_in_flight)
        || !(1..=1_000).contains(&run.pool_connections)
    {
        return Err(configuration(
            "invalid phases, request deadline, in-flight bound, or pool size",
        ));
    }
    if run.phases.iter().any(|phase| {
        phase.name.trim().is_empty()
            || !(1..=86_400).contains(&phase.seconds)
            || phase
                .deadline_ms
                .is_some_and(|deadline| !(1..=60_000).contains(&deadline))
            || phase.rates().iter().any(|&rate| rate > 100_000)
    }) || run.phases.iter().all(|phase| phase.rates() == [0; 4])
    {
        return Err(configuration(
            "invalid phase name, duration, or arrival rate",
        ));
    }
    let invalidations = run
        .phases
        .iter()
        .map(|phase| phase.seconds * u64::from(phase.invalidations_per_second))
        .sum::<u64>();
    if invalidations > fixture::invalidation_slots(fixture) {
        return Err(configuration(
            "fixture has fewer distinct seed sources than requested invalidations",
        ));
    }
    Ok(())
}

fn configuration(message: &str) -> EvaluationError {
    EvaluationError::InvalidConfiguration(message.to_owned())
}
