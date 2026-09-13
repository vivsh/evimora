use super::super::*;
use crate::{MemoryContent, MemoryKind, ReconciliationClaim, TemporalMetadata, TemporalState};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Serialize, Deserialize, schemars::JsonSchema)]
struct Payload {
    value: i64,
}
impl MemoryContent for Payload {
    const REVISION: &'static str = "1";
    fn text(&self) -> Cow<'_, str> {
        "identical rendered text".into()
    }
}

fn claim(id: i64, value: i64) -> ReconciliationClaim<i64, Payload> {
    ReconciliationClaim {
        id,
        content: Payload { value },
        kind: MemoryKind::Fact,
        temporal: TemporalMetadata::default(),
    }
}

/// Equal rendering is insufficient; payload, kind, and temporal qualifiers must all agree.
#[test]
fn exact_typed_identity() {
    let mut group = ReconciliationGroup {
        new_claims: vec![claim(1, 1)],
        candidates: vec![claim(2, 2)],
    };
    assert!(exact_relations(&group).unwrap().is_empty());
    group.candidates[0].content.value = 1;
    assert_eq!(exact_relations(&group).unwrap().len(), 1);
    group.candidates[0].temporal.state = TemporalState::Ongoing;
    assert!(exact_relations(&group).unwrap().is_empty());
    group.candidates[0].temporal = TemporalMetadata::default();
    group.candidates[0].kind = MemoryKind::Plan;
    assert!(exact_relations(&group).unwrap().is_empty());
}

/// String defaults have exact string-content identity, without implicit approximate matching.
#[test]
fn exact_string_identity() {
    let claim = |id, text: &str| ReconciliationClaim {
        id,
        content: text.to_owned(),
        kind: MemoryKind::Fact,
        temporal: TemporalMetadata::default(),
    };
    let group = ReconciliationGroup {
        new_claims: vec![claim(1, "Tea is good")],
        candidates: vec![
            claim(2, " Tea  is good "),
            claim(3, "tea is good"),
            claim(4, "Tea is good"),
        ],
    };
    let decisions = exact_relations(&group).unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].to_memory_id, 4);
}
