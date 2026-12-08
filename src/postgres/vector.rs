use mool::types::Vector;

use super::PostgresStoreError;
use crate::Embedding;

/// Converts an application embedding to Mool's native PostgreSQL vector binding.
pub(super) fn db_vector(embedding: &Embedding) -> Result<Vector, PostgresStoreError> {
    Vector::try_from_vec(embedding.values().to_vec())
        .map_err(|error| PostgresStoreError::InvalidInput(error.to_string()))
}
