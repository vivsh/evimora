use crate::{
    Embedding, EmbeddingProfile, ExtractedEntity, ExtractedMemory, MemoryLimits, SearchRequest,
    SearchResult, ValidTime,
};
use std::collections::BTreeSet;

/// Checks portable configuration bounds independently of any backend index limits.
pub(super) fn limits(limits: &MemoryLimits, errors: &mut Vec<String>) {
    for (name, value) in [
        ("ingestion bytes", limits.max_ingestion_bytes),
        (
            "evidences per ingestion",
            limits.max_evidences_per_ingestion,
        ),
        ("memories per ingestion", limits.max_memories_per_ingestion),
        ("memory bytes", limits.max_memory_bytes),
        ("token target", limits.memory_token_target as usize),
        (
            "relation edges",
            limits.max_retrieval_relation_edges as usize,
        ),
    ] {
        if value == 0 {
            errors.push(format!("{name} must be positive"));
        }
    }
    if limits.max_reconciliation_group <= limits.max_memories_per_ingestion
        || limits.max_reconciliation_group > 1_000
    {
        errors.push(
            "reconciliation group must exceed memories per ingestion and not exceed 1000".into(),
        );
    }
    if !(1..=100).contains(&limits.reconciliation_candidates_per_claim) {
        errors.push("reconciliation candidates must be between 1 and 100".into());
    }
    if !limits.reconciliation_max_cosine_distance.is_finite()
        || !(0.0..=2.0).contains(&limits.reconciliation_max_cosine_distance)
    {
        errors.push("invalid reconciliation cosine distance".into());
    }
    if limits.max_aliases_per_entity > 64 {
        errors.push("entity aliases must not exceed 64".into());
    }
}

/// Validates embedding identity without imposing PostgreSQL HNSW dimensions.
pub(super) fn profile(profile: &EmbeddingProfile, errors: &mut Vec<String>) {
    for (name, value) in [
        ("embedding model", &profile.model),
        ("embedding revision", &profile.revision),
        (
            "document format revision",
            &profile.document_format_revision,
        ),
    ] {
        if value.trim().is_empty() {
            errors.push(format!("{name} must not be empty"));
        }
    }
    if profile.dimensions == 0 {
        errors.push("embedding dimensions must be positive".into());
    }
}

/// Enforces claim, temporal, entity, and metadata contracts before publication.
pub(super) fn claims<C>(
    claims: &[ExtractedMemory<C>],
    limits: &MemoryLimits,
) -> Result<(), String> {
    if claims.len() > limits.max_memories_per_ingestion {
        return Err("too many extracted memories".into());
    }
    for claim in claims {
        claim
            .temporal
            .validate()
            .map_err(|error| error.to_string())?;
        if !claim.metadata.is_object() {
            return Err("memory metadata must be an object".into());
        }
        if let Some(values) = &claim.entities {
            entities(values, limits)?;
        }
    }
    Ok(())
}

/// Validates bounded canonical entity identities and aliases after either provider path.
pub(super) fn entities(entities: &[ExtractedEntity], limits: &MemoryLimits) -> Result<(), String> {
    if entities.len() > limits.max_entities_per_memory {
        return Err("too many entities".into());
    }
    let mut keys = BTreeSet::new();
    for entity in entities {
        for value in [&entity.entity_key, &entity.kind, &entity.canonical_name] {
            if value.trim().is_empty() || value.len() > 512 {
                return Err("empty or oversized entity field".into());
            }
        }
        if !keys.insert(&entity.entity_key) {
            return Err("duplicate canonical entity key".into());
        }
        if entity.aliases.len() > limits.max_aliases_per_entity
            || entity
                .aliases
                .iter()
                .any(|alias| alias.trim().is_empty() || alias.len() > 512)
        {
            return Err("invalid entity aliases".into());
        }
        if !entity.metadata.is_object() {
            return Err("entity metadata must be an object".into());
        }
    }
    Ok(())
}

pub(super) fn embeddings(
    values: &[Embedding],
    expected: usize,
    dimensions: usize,
) -> Result<(), String> {
    if values.len() != expected {
        return Err("embedding batch length mismatch".into());
    }
    if values.iter().any(|value| {
        value.dimensions() != dimensions || value.values().iter().any(|v| !v.is_finite())
    }) {
        return Err("invalid embedding dimensions or values".into());
    }
    Ok(())
}

/// Rejects invalid query bounds before any embedding or store call.
pub(super) fn search(request: &SearchRequest) -> Result<(), String> {
    if request.text.trim().is_empty() {
        return Err("empty search text".into());
    }
    if request.limit == 0
        || request.limit > 100
        || request.candidate_limit < request.limit
        || request.candidate_limit > 500
        || request.reciprocal_rank_k == 0
    {
        return Err("invalid search bounds".into());
    }
    if request.entity_keys.len() > 64
        || request
            .entity_keys
            .iter()
            .any(|key| key.trim().is_empty() || key.len() > 512)
    {
        return Err("invalid query entity keys".into());
    }
    if request
        .rerank_candidate_limit
        .is_some_and(|n| n < request.limit || n > request.candidate_limit)
    {
        return Err("invalid rerank candidate bound".into());
    }
    if !request.minimum_fused_score.is_finite() || request.minimum_fused_score < 0.0 {
        return Err("invalid minimum score".into());
    }
    if matches!(request.timeline.valid_time, ValidTime::Between{start,end} if start >= end) {
        return Err("invalid temporal range".into());
    }
    let weights = [
        request.weights.lexical,
        request.weights.vector,
        request.weights.entity,
        request.weights.temporal,
    ];
    if weights.iter().any(|v| !v.is_finite() || *v < 0.0) || weights.iter().all(|v| *v == 0.0) {
        return Err("invalid search weights".into());
    }
    Ok(())
}

/// Prevents malformed storage results from weakening conflict-safe context or reranking.
pub(super) fn results<Id: Ord, Source, C>(
    results: &[SearchResult<Id, Source, C>],
    limits: &MemoryLimits,
) -> Result<(), String> {
    let ids = results
        .iter()
        .map(|r| &r.memory.id)
        .collect::<BTreeSet<_>>();
    if ids.len() != results.len() {
        return Err("duplicate result identity".into());
    }
    let edges = results
        .iter()
        .try_fold(0usize, |sum, r| sum.checked_add(r.conflicts.len()))
        .ok_or("relation count overflow")?;
    if edges > limits.max_retrieval_relation_edges as usize {
        return Err("relation expansion limit exceeded".into());
    }
    for result in results {
        if !result.score.is_finite() || result.rerank_score.is_some_and(|score| !score.is_finite())
        {
            return Err("non-finite result score".into());
        }
        if result
            .conflicts
            .iter()
            .any(|id| id == &result.memory.id || !ids.contains(id))
        {
            return Err("incomplete or invalid conflict references".into());
        }
    }
    Ok(())
}
