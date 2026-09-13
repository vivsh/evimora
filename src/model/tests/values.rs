use super::super::*;

/// Verifies invalid temporal ranges cannot cross the provider boundary.
#[test]
fn temporal_ranges_must_advance() {
    let now = Utc::now();
    let temporal = TemporalMetadata {
        valid_from: Some(now),
        valid_until: Some(now),
        ..Default::default()
    };
    assert!(matches!(
        temporal.validate(),
        Err(MemoryError::InvalidTemporalRange)
    ));
}

/// Verifies non-finite embedding values are rejected before persistence.
#[test]
fn embeddings_require_finite_values() {
    assert!(matches!(
        Embedding::new(vec![f32::NAN]),
        Err(MemoryError::NonFiniteEmbedding)
    ));
}
