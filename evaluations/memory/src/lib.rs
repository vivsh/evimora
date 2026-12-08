//! Isolated, reproducible memory evaluations for Evimora.
//!
//! Dataset normalization is deterministic, evaluation runs require an explicitly
//! configured [`evimora::MemoryManager`], and PostgreSQL ANN comparison
//! keeps exact and HNSW execution paths separate.

mod baseline;
mod error;
mod fixtures;
mod hnsw;
mod load;
mod model;
mod replay;
mod runner;
mod score;

/// Adapters for pinned public memory-evaluation datasets.
pub mod datasets;

pub use baseline::{BaselineOptions, BaselineReport, run_baseline};
pub use error::EvaluationError;
pub use hnsw::{
    HnswCase, HnswComparator, HnswComparison, HnswComparisonOptions, HnswQuery, LatencyDistribution,
};
#[cfg(feature = "fastembed")]
pub use load::run_fastembed_load;
pub use load::{
    LatencyPercentiles, LoadFixture, LoadPhase, LoadReport, LoadRun, OperationReport, PhaseReport,
    ScopeBand, run_load,
};
pub use model::{
    DatasetKind, EvaluationDataset, EvaluationEvidence, EvaluationGroup, EvaluationQuestion,
    EvaluationRun, EvaluationRunManifest, EvidenceGranularity, QuestionObservation, RetrievedClaim,
};
#[cfg(feature = "fastembed")]
pub use replay::run_fastembed_replay;
pub use replay::{
    ReplayObservation, ReplayPolicy, ReplayReport, ReplayStep, default_replay, run_replay,
};
pub use runner::{EvaluationRunner, EvaluationRunnerBuilder};
pub use score::{CategoryScore, RetrievalScore, score_retrieval};
