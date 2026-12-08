#![doc = include_str!("../README.md")]

mod content;
mod manager;

pub use content::{ContentError, ContentProfile, ExtractionContract, MemoryContent};
mod model;
mod providers;
mod recall;
mod storage;

pub use manager::{
    Ingest, Ingestion, MemoryManager, MemoryManagerBuilder, MemoryManagerError, Preview,
};
pub use storage::{
    Evidence, ListRequest, MemoryPage, MemorySort, MemoryStore, PreparedMemory, PreparedSearch,
    PreviewStore, ReconciliationSnapshot, ReconciliationStore, ResolvedEvidence,
};

/// Deterministic, backend-neutral selection and rendering of retrieved claims.
pub mod context;

/// Dataset-neutral quality, cost, latency, and ANN-recall evaluation primitives.
pub mod evaluation;

pub use model::{
    ClaimView, Embedding, Memory, MemoryError, MemoryKind, MemoryLimits, RelationKind,
    SearchRequest, SearchResult, SearchTimeline, SearchWeights, StalePolicy, TemporalMetadata,
    TemporalPrecision, TemporalState, ValidTime,
};
pub use providers::{
    EmbeddingProfile, EmbeddingProvider, EntityExtractionInput, EntityExtractor, ExtractedEntity,
    ExtractedMemory, Extraction, ExtractionEvidence, ExtractionRequest, MemoryExtractor,
    MemoryReconciler, MemoryReranker, ProviderError, ReconciliationClaim, ReconciliationDecision,
    ReconciliationGroup, ReconciliationOutcome, RerankCandidate, RerankRequest, RerankResult,
};
pub use recall::{
    RecallBatch, RecallCandidate, RecallError, RecallEvent, RecallEventKind, RecallId,
    RecallReceipt, TrackedSearch,
};

/// Optional PostgreSQL store, schema, and backend-specific records.
#[cfg(feature = "postgres")]
pub mod postgres;
