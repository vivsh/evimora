use super::super::*;

/// Native string claim IDs and integer correction IDs survive validated recall reporting.
#[test]
fn mixed_native_ids_are_preserved() {
    let receipt = RecallReceipt::new(
        "scope".to_owned(),
        vec![RecallCandidate {
            memory_id: "claim:alpha".to_owned(),
            rank: 1,
        }],
    )
    .expect("receipt");
    let batch = RecallBatch::corrected(&receipt, [("claim:alpha".to_owned(), -42_i64)])
        .expect("native correction");
    assert_eq!(batch.events()[0].memory_id, "claim:alpha");
    assert_eq!(batch.events()[0].correction_evidence_id, Some(-42));
}

fn receipt() -> RecallReceipt<String, uuid::Uuid> {
    RecallReceipt::new(
        "scope".to_owned(),
        vec![
            RecallCandidate {
                memory_id: uuid::Uuid::now_v7(),
                rank: 1,
            },
            RecallCandidate {
                memory_id: uuid::Uuid::now_v7(),
                rank: 2,
            },
        ],
    )
    .expect("valid receipt")
}

/// Verifies zero sampling disables durable retrieved events without rejecting the report.
#[test]
fn zero_retrieved_sampling_creates_empty_batch() {
    let batch = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::retrieved(&receipt(), 0.0)
        .expect("valid disabled sampling");

    assert!(batch.is_empty());
}

/// Verifies full sampling retains every candidate and its one-based rank.
#[test]
fn full_retrieved_sampling_keeps_every_candidate() {
    let receipt = receipt();
    let batch = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::retrieved(&receipt, 1.0)
        .expect("valid full sampling");

    assert_eq!(batch.len(), receipt.candidates.len());
    assert_eq!(batch.events()[0].rank, Some(1));
    assert_eq!(batch.events()[1].rank, Some(2));
}

/// Verifies deterministic sampling makes retrying one receipt produce the same identities.
#[test]
fn retrieved_sampling_is_deterministic_for_receipt() {
    let receipt = receipt();
    let first = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::retrieved(&receipt, 0.5)
        .expect("valid sampling");
    let second = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::retrieved(&receipt, 0.5)
        .expect("valid sampling");
    let first_ids = first
        .events()
        .iter()
        .map(|event| event.memory_id)
        .collect::<Vec<_>>();
    let second_ids = second
        .events()
        .iter()
        .map(|event| event.memory_id)
        .collect::<Vec<_>>();

    assert_eq!(first_ids, second_ids);
}

/// Verifies explicit outcomes reject identities outside the receipt.
#[test]
fn outcomes_reject_foreign_memories() {
    let receipt = receipt();
    let foreign = uuid::Uuid::now_v7();
    let result = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::used(&receipt, [foreign]);

    assert_eq!(result, Err(RecallError::ForeignMemory(foreign)));
}

/// Verifies explicit outcomes reject duplicate claim identities.
#[test]
fn outcomes_reject_duplicate_memories() {
    let receipt = receipt();
    let memory_id = receipt.candidates[0].memory_id;
    let result =
        RecallBatch::<String, uuid::Uuid, uuid::Uuid>::accepted(&receipt, [memory_id, memory_id]);

    assert_eq!(result, Err(RecallError::DuplicateMemory(memory_id)));
}

/// Verifies correction events retain the separately accepted evidence identity.
#[test]
fn corrected_reports_require_typed_evidence_identity() {
    let receipt = receipt();
    let memory_id = receipt.candidates[0].memory_id;
    let evidence_id = uuid::Uuid::now_v7();
    let batch = RecallBatch::<String, uuid::Uuid, uuid::Uuid>::corrected(
        &receipt,
        [(memory_id, evidence_id)],
    )
    .expect("valid correction");

    assert_eq!(batch.events()[0].correction_evidence_id, Some(evidence_id));
}

/// Verifies malformed receipt rank order is rejected before reports are constructed.
#[test]
fn receipt_rejects_duplicate_ranks() {
    let memory_ids = [uuid::Uuid::now_v7(), uuid::Uuid::now_v7()];
    let result = RecallReceipt::new(
        "scope".to_owned(),
        vec![
            RecallCandidate {
                memory_id: memory_ids[0],
                rank: 1,
            },
            RecallCandidate {
                memory_id: memory_ids[1],
                rank: 1,
            },
        ],
    );

    assert_eq!(result, Err(RecallError::InvalidRankOrder));
}
