use std::path::PathBuf;

use argh::FromArgs;
use evimora_eval::{
    BaselineOptions, DatasetKind, EvaluationRun, EvidenceGranularity, HnswComparator,
    HnswComparisonOptions, HnswQuery, LoadFixture, LoadRun, ReplayStep, datasets, default_replay,
    run_baseline, run_load, run_replay, score_retrieval,
};

/// Normalize and score Evimora memory evaluations.
#[derive(FromArgs)]
struct Args {
    #[argh(subcommand)]
    command: Command,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum Command {
    Normalize(NormalizeArgs),
    Baseline(BaselineArgs),
    Score(ScoreArgs),
    Hnsw(HnswArgs),
    Replay(ReplayArgs),
    Load(LoadArgs),
}

/// Replay evidence changes in order and compare final context quality.
#[derive(FromArgs)]
#[argh(subcommand, name = "replay")]
struct ReplayArgs {
    /// postgreSQL URL with pgvector preinstalled
    #[argh(option)]
    database_url: String,
    /// JSON array of replay steps; defaults to the built-in regression cases
    #[argh(option)]
    fixture: Option<PathBuf>,
    /// replay report output JSON file
    #[argh(option)]
    output: PathBuf,
    /// use local FastEmbed with this cache directory; requires the fastembed feature
    #[argh(option)]
    fastembed_cache: Option<PathBuf>,
}

/// Measure fixed-rate search and write traffic through Evimora's public API.
#[derive(FromArgs)]
#[argh(subcommand, name = "load")]
struct LoadArgs {
    /// postgreSQL URL with pgvector preinstalled
    #[argh(option)]
    database_url: String,
    /// JSON scope distribution and deterministic seed
    #[argh(option)]
    fixture: PathBuf,
    /// JSON request schedule and resource bounds
    #[argh(option)]
    run: PathBuf,
    /// load report output JSON file
    #[argh(option)]
    output: PathBuf,
    /// use local FastEmbed with this cache directory; requires the fastembed feature
    #[argh(option)]
    fastembed_cache: Option<PathBuf>,
}

/// Run the deterministic no-provider Evimora retrieval baseline.
#[derive(FromArgs)]
#[argh(subcommand, name = "baseline")]
struct BaselineArgs {
    /// locomo, longmemeval, or beam
    #[argh(option)]
    dataset: String,
    /// session or turn
    #[argh(option, default = "String::from(\"session\")")]
    granularity: String,
    /// official source file, or verified BEAM tier directory
    #[argh(option)]
    input: PathBuf,
    /// postgreSQL URL with pgvector preinstalled
    #[argh(option)]
    database_url: String,
    /// baseline report output JSON file
    #[argh(option)]
    output: PathBuf,
    /// maximum histories; zero evaluates all histories
    #[argh(option, default = "0")]
    max_groups: usize,
    /// final result count
    #[argh(option, default = "10")]
    limit: u32,
    /// per-channel candidate count
    #[argh(option, default = "50")]
    candidate_limit: u32,
}

/// Checksum-validate and normalize an official dataset JSON file.
#[derive(FromArgs)]
#[argh(subcommand, name = "normalize")]
struct NormalizeArgs {
    /// locomo, longmemeval, or beam
    #[argh(option)]
    dataset: String,
    /// session or turn
    #[argh(option, default = "String::from(\"session\")")]
    granularity: String,
    /// official source JSON file
    #[argh(option)]
    input: PathBuf,
    /// normalized output JSON file
    #[argh(option)]
    output: PathBuf,
}

/// Score an EvaluationRun JSON artifact by evidence provenance.
#[derive(FromArgs)]
#[argh(subcommand, name = "score")]
struct ScoreArgs {
    /// evaluation run JSON file
    #[argh(option)]
    input: PathBuf,
    /// retrieval score output JSON file
    #[argh(option)]
    output: PathBuf,
}

/// Compare forced exact and HNSW top-K over precomputed query vectors.
#[derive(FromArgs)]
#[argh(subcommand, name = "hnsw")]
struct HnswArgs {
    /// postgreSQL URL for an already migrated Evimora database
    #[argh(option)]
    database_url: String,
    /// JSON array of scoped HnswQuery values
    #[argh(option)]
    queries: PathBuf,
    /// comparison output JSON file
    #[argh(option)]
    output: PathBuf,
    /// top-K result count
    #[argh(option, default = "10")]
    k: u32,
    /// pgvector HNSW ef_search
    #[argh(option, default = "40")]
    ef_search: u32,
    /// strict iterative-scan tuple bound
    #[argh(option, default = "20_000")]
    max_scan_tuples: u32,
    /// unmeasured executions per path and query
    #[argh(option, default = "1")]
    warmups: u32,
    /// measured executions per path and query
    #[argh(option, default = "3")]
    repetitions: u32,
}

#[tokio::main]
async fn main() -> Result<(), evimora_eval::EvaluationError> {
    match argh::from_env::<Args>().command {
        Command::Normalize(args) => normalize(args).await,
        Command::Baseline(args) => baseline(args).await,
        Command::Score(args) => score(args).await,
        Command::Hnsw(args) => hnsw(args).await,
        Command::Replay(args) => replay(args).await,
        Command::Load(args) => load(args).await,
    }
}

async fn replay(args: ReplayArgs) -> Result<(), evimora_eval::EvaluationError> {
    let steps: Vec<ReplayStep> = match args.fixture {
        Some(path) => read_json(path).await?,
        None => default_replay()?,
    };
    let report = match args.fastembed_cache {
        #[cfg(feature = "fastembed")]
        Some(cache) => {
            evimora_eval::run_fastembed_replay(&args.database_url, &steps, cache).await?
        }
        #[cfg(not(feature = "fastembed"))]
        Some(_) => return Err(configuration("FastEmbed requires --features fastembed")),
        None => run_replay(&args.database_url, &steps).await?,
    };
    write_json(args.output, &report).await
}

async fn load(args: LoadArgs) -> Result<(), evimora_eval::EvaluationError> {
    let fixture: LoadFixture = read_json(args.fixture).await?;
    let run: LoadRun = read_json(args.run).await?;
    let report = match args.fastembed_cache {
        #[cfg(feature = "fastembed")]
        Some(cache) => {
            evimora_eval::run_fastembed_load(&args.database_url, fixture, run, cache).await?
        }
        #[cfg(not(feature = "fastembed"))]
        Some(_) => return Err(configuration("FastEmbed requires --features fastembed")),
        None => run_load(&args.database_url, fixture, run).await?,
    };
    write_json(args.output, &report).await
}

async fn baseline(args: BaselineArgs) -> Result<(), evimora_eval::EvaluationError> {
    let kind = parse_dataset(&args.dataset)?;
    let granularity = parse_granularity(&args.granularity)?;
    let dataset = datasets::load_official(args.input, kind, granularity).await?;
    let options = BaselineOptions {
        search_limit: args.limit,
        candidate_limit: args.candidate_limit,
        max_groups: args.max_groups,
    };
    let report = run_baseline(&args.database_url, dataset, options).await?;
    write_json(args.output, &report).await
}

async fn normalize(args: NormalizeArgs) -> Result<(), evimora_eval::EvaluationError> {
    let kind = parse_dataset(&args.dataset)?;
    let granularity = parse_granularity(&args.granularity)?;
    let dataset = datasets::load_official(args.input, kind, granularity).await?;
    write_json(args.output, &dataset).await
}

async fn score(args: ScoreArgs) -> Result<(), evimora_eval::EvaluationError> {
    let run: EvaluationRun = read_json(args.input).await?;
    write_json(args.output, &score_retrieval(&run.observations)).await
}

async fn hnsw(args: HnswArgs) -> Result<(), evimora_eval::EvaluationError> {
    let queries: Vec<HnswQuery> = read_json(args.queries).await?;
    let conf = mool::DbConf::from_url(&args.database_url)?;
    let pool = mool::DbPool::from_conf(&conf).await?;
    let options = HnswComparisonOptions {
        k: args.k,
        ef_search: args.ef_search,
        max_scan_tuples: args.max_scan_tuples,
        warmups: args.warmups,
        repetitions: args.repetitions,
    };
    let comparison = HnswComparator::new(pool).compare(&queries, options).await?;
    write_json(args.output, &comparison).await
}

fn parse_dataset(value: &str) -> Result<DatasetKind, evimora_eval::EvaluationError> {
    match value {
        "locomo" => Ok(DatasetKind::LoCoMo),
        "longmemeval" => Ok(DatasetKind::LongMemEval),
        "beam" => Ok(DatasetKind::Beam),
        _ => Err(configuration(
            "dataset must be locomo, longmemeval, or beam",
        )),
    }
}

fn parse_granularity(value: &str) -> Result<EvidenceGranularity, evimora_eval::EvaluationError> {
    match value {
        "session" => Ok(EvidenceGranularity::Session),
        "turn" => Ok(EvidenceGranularity::Turn),
        _ => Err(configuration("granularity must be session or turn")),
    }
}

async fn read_json<T: serde::de::DeserializeOwned>(
    path: PathBuf,
) -> Result<T, evimora_eval::EvaluationError> {
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|error| evimora_eval::EvaluationError::io(&path, error))?;
    Ok(serde_json::from_slice(&bytes)?)
}

async fn write_json<T: serde::Serialize>(
    path: PathBuf,
    value: &T,
) -> Result<(), evimora_eval::EvaluationError> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| evimora_eval::EvaluationError::io(parent, error))?;
    }
    let bytes = serde_json::to_vec_pretty(value)?;
    tokio::fs::write(&path, bytes)
        .await
        .map_err(|error| evimora_eval::EvaluationError::io(path, error))
}

fn configuration(message: impl Into<String>) -> evimora_eval::EvaluationError {
    evimora_eval::EvaluationError::InvalidConfiguration(message.into())
}
