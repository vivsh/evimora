//! Provider-free, deterministic Evimora retrieval baseline.

use async_trait::async_trait;
use evimora::MemoryManager;
use evimora::postgres::PostgresStore;
use evimora::postgres::{MemoryProfile, memory_schema};
use evimora::{
    Embedding, EmbeddingProfile, EmbeddingProvider, ExtractedMemory, ExtractionRequest,
    MemoryExtractor, MemoryKind, MemoryLimits, ProviderError, TemporalMetadata,
};
use mool as db;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    EvaluationDataset, EvaluationError, EvaluationRun, EvaluationRunner, RetrievalScore,
    score_retrieval,
};

const DIMENSIONS: usize = 128;
const MAX_CLAIM_BYTES: usize = 3_500;

/// Configuration for the deterministic no-provider retrieval baseline.
#[derive(Debug, Clone)]
pub struct BaselineOptions {
    /// Final ranked result count.
    pub search_limit: u32,
    /// Per-channel candidate bound.
    pub candidate_limit: u32,
    /// Maximum isolated histories evaluated; zero means all histories.
    pub max_groups: usize,
}

impl Default for BaselineOptions {
    fn default() -> Self {
        Self {
            search_limit: 10,
            candidate_limit: 50,
            max_groups: 0,
        }
    }
}

/// Machine-readable outcome of one deterministic baseline execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BaselineReport {
    /// Explicitly non-generative baseline identity.
    pub baseline: String,
    /// PostgreSQL server version string.
    pub postgres_version: String,
    /// Installed pgvector extension version.
    pub pgvector_version: String,
    /// Complete ranked retrieval observations.
    pub run: EvaluationRun,
    /// Evidence-provenance retrieval metrics.
    pub retrieval: RetrievalScore,
}

/// Runs actual Evimora ingestion and retrieval with deterministic local providers.
pub async fn run_baseline(
    database_url: &str,
    mut dataset: EvaluationDataset,
    options: BaselineOptions,
) -> Result<BaselineReport, EvaluationError> {
    validate_options(&options)?;
    if options.max_groups > 0 {
        dataset.groups.truncate(options.max_groups);
    }
    if dataset.groups.is_empty() {
        return Err(configuration("baseline dataset contains no histories"));
    }
    let database = EvaluationDatabase::create(database_url, &memory_profile(), 8).await?;
    let outcome = execute(&database, dataset, options).await;
    database.finish(outcome).await
}

fn validate_options(options: &BaselineOptions) -> Result<(), EvaluationError> {
    if options.search_limit == 0 || options.candidate_limit < options.search_limit {
        return Err(EvaluationError::InvalidConfiguration(
            "baseline requires search_limit > 0 and candidate_limit >= search_limit".to_owned(),
        ));
    }
    Ok(())
}

async fn execute(
    database: &EvaluationDatabase,
    dataset: EvaluationDataset,
    options: BaselineOptions,
) -> Result<BaselineReport, EvaluationError> {
    let manager = baseline_manager(&database.pool).await?;
    let runner = EvaluationRunner::builder(manager)
        .system_label("deterministic-hash-v1; no answer model or judge")
        .search_limits(options.search_limit, options.candidate_limit)
        .build()?;
    let run = runner.run(&dataset).await?;
    let retrieval = score_retrieval(&run.observations);
    Ok(BaselineReport {
        baseline: "deterministic-hash-v1".to_owned(),
        postgres_version: database.postgres_version().await?,
        pgvector_version: database.pgvector_version().await?,
        run,
        retrieval,
    })
}

async fn baseline_manager(
    pool: &db::DbPool,
) -> Result<MemoryManager<PostgresStore>, EvaluationError> {
    let limits = MemoryLimits {
        max_ingestion_bytes: 4 * 1024 * 1024,
        max_memories_per_ingestion: 512,
        max_memory_bytes: 4 * 1024,
        max_reconciliation_group: 1_000,
        ..MemoryLimits::default()
    };
    Ok(
        MemoryManager::builder(PostgresStore::new(pool.clone(), memory_profile()))
            .memory_extractor(BaselineExtractor)
            .embedding_provider(HashEmbedder)
            .limits(limits)
            .build()
            .await?,
    )
}

struct BaselineExtractor;

#[async_trait]
impl MemoryExtractor for BaselineExtractor {
    fn revision(&self) -> &str {
        "deterministic-chunks-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        let chunks = chunks(request.evidences[0].content, MAX_CLAIM_BYTES);
        if chunks.len() > request.max_memories {
            return Err(provider_error("evidence exceeds deterministic chunk bound"));
        }
        Ok(evimora::Extraction {
            memories: chunks
                .into_iter()
                .enumerate()
                .map(|(index, text)| extracted_memory(text, index))
                .collect(),
            summary: None,
        })
    }
}

fn extracted_memory(text: String, index: usize) -> ExtractedMemory {
    ExtractedMemory {
        evidence_index: 0,
        content: text,
        entities: Some(Vec::new()),
        kind: MemoryKind::Fact,
        temporal: TemporalMetadata::default(),
        metadata: serde_json::json!({"baseline_chunk": index}),
    }
}

fn chunks(text: &str, limit: usize) -> Vec<String> {
    let mut output = Vec::new();
    let mut start = 0;
    while start < text.len() {
        let mut end = (start + limit).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        if let Some(boundary) = text[start..end].rfind(char::is_whitespace) {
            end = start + boundary + 1;
        }
        output.push(text[start..end].trim().to_owned());
        start = end;
    }
    output.retain(|chunk| !chunk.is_empty());
    output
}

struct HashEmbedder;

#[async_trait]
impl EmbeddingProvider for HashEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "evimora-feature-hash".to_owned(),
            revision: "v1".to_owned(),
            dimensions: DIMENSIONS,
            document_format_revision: "raw-text-v1".to_owned(),
        }
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts.iter().map(|text| hash_embedding(text)).collect()
    }
}

fn hash_embedding(text: &str) -> Result<Embedding, ProviderError> {
    hash_embedding_with_dimensions(text, DIMENSIONS)
}

pub(crate) fn hash_embedding_with_dimensions(
    text: &str,
    dimensions: usize,
) -> Result<Embedding, ProviderError> {
    let mut vector = vec![0.0_f32; dimensions];
    for token in text.split(|character: char| !character.is_alphanumeric()) {
        add_token(&mut vector, token);
    }
    normalize(&mut vector);
    Embedding::new(vector).map_err(|error| provider_error(error.to_string()))
}

fn add_token(vector: &mut [f32], token: &str) {
    if token.is_empty() {
        return;
    }
    let digest = Sha256::digest(token.to_lowercase().as_bytes());
    let index = (usize::from(digest[0]) << 8 | usize::from(digest[1])) % vector.len();
    let sign = if digest[2] & 1 == 0 { 1.0 } else { -1.0 };
    vector[index] += sign;
}

fn normalize(vector: &mut [f32]) {
    let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
    if norm == 0.0 {
        vector[0] = 1.0;
        return;
    }
    for value in vector {
        *value /= norm;
    }
}

fn provider_error(message: impl Into<String>) -> ProviderError {
    ProviderError::new("baseline_input", message, false)
}

pub(crate) struct EvaluationDatabase {
    admin: db::DbPool,
    pub(crate) pool: db::DbPool,
    schema: String,
}

impl EvaluationDatabase {
    pub(crate) async fn create(
        database_url: &str,
        profile: &MemoryProfile,
        connections: u32,
    ) -> Result<Self, EvaluationError> {
        let mut conf = db::DbConf::from_url(database_url)?;
        conf.min_connections = 0;
        conf.max_connections = 1;
        conf.lazy = false;
        let mut admin = db::DbPool::from_conf(&conf).await?;
        let schema = format!("evimora_eval_{}", uuid::Uuid::now_v7().simple());
        db::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&mut admin)
            .await?;
        match prepare_pool(database_url, &schema, profile, connections).await {
            Ok(pool) => Ok(Self {
                admin,
                pool,
                schema,
            }),
            Err(error) => {
                drop_schema(&admin, &schema).await;
                Err(error)
            }
        }
    }

    pub(crate) async fn finish<T>(
        mut self,
        outcome: Result<T, EvaluationError>,
    ) -> Result<T, EvaluationError> {
        drop(self.pool);
        let cleanup = db::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&mut self.admin)
            .await;
        let value = outcome?;
        cleanup?;
        Ok(value)
    }

    pub(crate) async fn postgres_version(&self) -> Result<String, EvaluationError> {
        Ok(db::query("SELECT version()")
            .scalar(&mut self.pool.clone())
            .await?)
    }

    pub(crate) async fn pgvector_version(&self) -> Result<String, EvaluationError> {
        Ok(
            db::query("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
                .scalar(&mut self.pool.clone())
                .await?,
        )
    }
}

async fn prepare_pool(
    database_url: &str,
    schema: &str,
    profile: &MemoryProfile,
    connections: u32,
) -> Result<db::DbPool, EvaluationError> {
    let mut conf = db::DbConf::from_url(database_url)?;
    let mut url = url::Url::parse(&conf.url).map_err(|error| configuration(error.to_string()))?;
    url.query_pairs_mut()
        .append_pair("options[search_path]", &format!("{schema},public"));
    conf.url = url.into();
    conf.min_connections = 0;
    conf.max_connections = connections;
    conf.lazy = false;
    let mut pool = db::DbPool::from_conf(&conf).await?;
    apply_migration(&mut pool, profile).await?;
    Ok(pool)
}

async fn drop_schema(admin: &db::DbPool, schema: &str) {
    let _ = db::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&mut admin.clone())
        .await;
}

async fn apply_migration(
    pool: &mut db::DbPool,
    profile: &MemoryProfile,
) -> Result<(), EvaluationError> {
    for statement in migration_sql(profile)? {
        db::query(&statement).execute(pool).await?;
    }
    Ok(())
}

fn migration_sql(profile: &MemoryProfile) -> Result<Vec<String>, EvaluationError> {
    let schema = mool::schema()
        .extend(memory_schema(profile.clone()))
        .build()
        .map_err(|error| configuration(error.to_string()))?;
    let planner = mool::gaman::core::OfflinePlanner::new(mool::gaman::core::Dialect::Postgres);
    let pending = planner.make_migration(schema.clone(), &[]);
    let clarifications = match pending {
        Err(mool::gaman::core::OfflineError::NeedsInput(items)) => items,
        Err(error) => return Err(configuration(error.to_string())),
        Ok(_) => return Err(configuration("expected opaque index review prompts")),
    };
    reviewed_sql(&planner, schema, clarifications)
}

fn reviewed_sql(
    planner: &mool::gaman::core::OfflinePlanner,
    schema: mool::gaman::schema::Schema,
    clarifications: Vec<mool::gaman::core::Clarification>,
) -> Result<Vec<String>, EvaluationError> {
    let decisions = clarifications
        .into_iter()
        .map(|item| mool::gaman::core::Decision {
            clarification_id: item.id,
            answer: mool::gaman::core::Answer::AcceptRisk,
        })
        .collect::<Vec<_>>();
    let migration = planner
        .make_migration(schema, &decisions)
        .map_err(|error| configuration(error.to_string()))?
        .ok_or_else(|| configuration("baseline migration unexpectedly empty"))?;
    planner
        .sql_migrate(&[migration])
        .map_err(|error| configuration(error.to_string()))
}

fn memory_profile() -> MemoryProfile {
    MemoryProfile::new(
        "evimora-feature-hash",
        "v1",
        DIMENSIONS as i32,
        "raw-text-v1",
        "deterministic-chunks-v1",
        "disabled",
    )
}

fn configuration(message: impl Into<String>) -> EvaluationError {
    EvaluationError::InvalidConfiguration(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verifies chunking preserves multibyte UTF-8 content without empty claims.
    #[test]
    fn chunks_preserve_utf8_boundaries() {
        let output = chunks("tea ☕ and coffee ☕", 8);
        assert_eq!(output.join(" "), "tea ☕ and coffee ☕");
    }

    /// Verifies feature hashing is deterministic and normalized.
    #[test]
    fn embeddings_are_stable() {
        let left = hash_embedding("Tea and coffee").expect("valid embedding");
        let right = hash_embedding("Tea and coffee").expect("valid embedding");
        assert_eq!(left, right);
        let norm = left.values().iter().map(|value| value * value).sum::<f32>();
        assert!((norm - 1.0).abs() < 0.0001);
    }
}
