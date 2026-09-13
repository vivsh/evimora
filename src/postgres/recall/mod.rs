//! Optional PostgreSQL recall-event recording and rebuildable analytics.

mod models;
mod schema;
mod sql;
mod store;

pub use schema::memory_recall_schema;
pub use store::{RecallRecorder, RecallStore, RecallStoreBuilder, RecallStoreError};
