//! PostgreSQL persistence, schema registration, and hybrid retrieval.

mod entity;
mod evidence;
mod ids;
mod listing;
pub(crate) mod models;
mod projection;
pub(crate) mod repository;
mod schema;
mod search;
mod sql;
mod store;
mod vector;

pub use entity::Entity;
pub use evidence::{EvidenceSubmission, StoredEvidence};
pub use ids::{EntityId, EvidenceId, MemoryId};
pub use listing::MemoryCursor;

#[cfg(feature = "recall-postgres")]
mod recall;

#[cfg(feature = "recall-postgres")]
pub use recall::{
    RecallRecorder, RecallStore, RecallStoreBuilder, RecallStoreError, memory_recall_schema,
};
pub(crate) use repository::MemoryRepository;
pub use repository::PostgresStoreError;
pub use schema::{MemoryProfile, memory_schema};
pub(crate) use search::hybrid_search;
pub use store::PostgresStore;
