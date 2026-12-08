use super::{MemoryManager, MemoryManagerError};
use crate::{
    MemoryLimits, ReconciliationDecision, ReconciliationGroup, ReconciliationOutcome,
    ReconciliationStore,
};
use std::collections::BTreeSet;

impl<S: ReconciliationStore> MemoryManager<S> {
    /// Classifies explicit native claim IDs and conditionally publishes their relations.
    /// Revision conflicts and provider failures leave scheduling/retry decisions with the caller.
    pub async fn reconcile(
        &self,
        scope: &S::Scope,
        memory_ids: &[S::MemoryId],
    ) -> Result<(), MemoryManagerError<S::Error>> {
        self.require_embedder()?;
        let provider = self
            .reconciler
            .as_ref()
            .ok_or(MemoryManagerError::ReconcilerDisabled)?;
        if memory_ids.is_empty() {
            return Ok(());
        }
        let ids = memory_ids.iter().collect::<BTreeSet<_>>();
        if ids.len() != memory_ids.len() || ids.len() > self.limits.max_memories_per_ingestion {
            return Err(MemoryManagerError::InvalidInput(
                "duplicate or excessive reconciliation IDs".into(),
            ));
        }
        let snapshot = self
            .store
            .load_reconciliation(scope, memory_ids, &self.limits)
            .await
            .map_err(MemoryManagerError::Store)?;
        validate_group(&snapshot.group, &ids, &self.limits)
            .map_err(MemoryManagerError::InvalidInput)?;
        let mut decisions = exact_relations(&snapshot.group)?;
        if decisions.len() < snapshot.group.new_claims.len() * snapshot.group.candidates.len() {
            let semantic = provider.reconcile(&snapshot.group).await?;
            validate_decisions(&snapshot.group, &semantic)
                .map_err(MemoryManagerError::InvalidInput)?;
            let exact = decisions.iter().map(pair).collect::<BTreeSet<_>>();
            decisions.extend(
                semantic
                    .into_iter()
                    .filter(|decision| !exact.contains(&pair(decision))),
            );
        }
        self.store
            .publish_reconciliation(scope, &snapshot, &decisions, provider.revision())
            .await
            .map_err(MemoryManagerError::Store)
    }
}

/// Verifies the store returned every requested claim exactly once and obeyed candidate bounds.
fn validate_group<Id: Ord, C: crate::MemoryContent>(
    group: &ReconciliationGroup<Id, C>,
    requested: &BTreeSet<&Id>,
    limits: &MemoryLimits,
) -> Result<(), String> {
    if group.new_claims.len() + group.candidates.len() > limits.max_reconciliation_group {
        return Err("reconciliation snapshot exceeded group limit".into());
    }
    let new_ids = group
        .new_claims
        .iter()
        .map(|claim| &claim.id)
        .collect::<BTreeSet<_>>();
    if &new_ids != requested || new_ids.len() != group.new_claims.len() {
        return Err("snapshot did not return exactly the requested claims".into());
    }
    let mut all = new_ids;
    for candidate in &group.candidates {
        if !all.insert(&candidate.id) {
            return Err("duplicate or overlapping candidate ID".into());
        }
    }
    for claim in group.new_claims.iter().chain(&group.candidates) {
        if claim.text().trim().is_empty() || claim.text().len() > limits.max_memory_bytes {
            return Err("empty or oversized reconciliation claim".into());
        }
        claim
            .temporal
            .validate()
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

/// Corroborates equal canonical payloads only when kind and temporal qualifiers agree.
fn exact_relations<Id: Clone, C: crate::MemoryContent>(
    group: &ReconciliationGroup<Id, C>,
) -> Result<Vec<ReconciliationDecision<Id>>, crate::ContentError> {
    let new_content = group
        .new_claims
        .iter()
        .map(|claim| crate::content::profile::canonical(&claim.content))
        .collect::<Result<Vec<_>, _>>()?;
    let old_content = group
        .candidates
        .iter()
        .map(|claim| crate::content::profile::canonical(&claim.content))
        .collect::<Result<Vec<_>, _>>()?;
    let mut decisions = Vec::new();
    for (new, payload) in group.new_claims.iter().zip(&new_content) {
        for (candidate, other) in group.candidates.iter().zip(&old_content) {
            if new.kind == candidate.kind && new.temporal == candidate.temporal && payload == other
            {
                decisions.push(ReconciliationDecision {
                    from_memory_id: new.id.clone(),
                    to_memory_id: candidate.id.clone(),
                    outcome: ReconciliationOutcome::Corroborates,
                });
            }
        }
    }
    Ok(decisions)
}

fn pair<Id: Clone + Ord>(decision: &ReconciliationDecision<Id>) -> (Id, Id) {
    if decision.from_memory_id < decision.to_memory_id {
        (
            decision.from_memory_id.clone(),
            decision.to_memory_id.clone(),
        )
    } else {
        (
            decision.to_memory_id.clone(),
            decision.from_memory_id.clone(),
        )
    }
}

/// Rejects foreign IDs, duplicate pair decisions, self-relations and reversed supersession.
fn validate_decisions<Id: Clone + Ord, C>(
    group: &ReconciliationGroup<Id, C>,
    decisions: &[ReconciliationDecision<Id>],
) -> Result<(), String> {
    let new = group
        .new_claims
        .iter()
        .map(|claim| &claim.id)
        .collect::<BTreeSet<_>>();
    let old = group
        .candidates
        .iter()
        .map(|claim| &claim.id)
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    for decision in decisions {
        let forward =
            new.contains(&decision.from_memory_id) && old.contains(&decision.to_memory_id);
        let reverse =
            old.contains(&decision.from_memory_id) && new.contains(&decision.to_memory_id);
        if !forward
            && (!reverse || matches!(decision.outcome, ReconciliationOutcome::Supersedes { .. }))
            || !seen.insert(pair(decision))
        {
            return Err("invalid or duplicate reconciliation pair".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
