use super::super::*;
use crate::postgres::MemoryId;

async fn pool() -> db::DbPool {
    let conf = db::DbConf {
        url: "postgres://localhost/evimora_recall_test".into(),
        ..db::DbConf::default()
    };
    db::DbPool::from_conf(&conf)
        .await
        .expect("valid lazy PostgreSQL URL")
}

fn receipt() -> RecallReceipt<(String, String), MemoryId> {
    RecallReceipt::new(
        ("user".to_owned(), "agent".to_owned()),
        vec![crate::RecallCandidate {
            memory_id: MemoryId::new(),
            rank: 1,
        }],
    )
    .expect("valid receipt")
}

/// Verifies the hot event write remains one typed idempotent PostgreSQL statement.
#[test]
fn event_insert_plan_uses_scoped_conflict_identity() {
    let table = RecallEventRow::table();
    let row = RecallEventRow {
        id: Uuid::now_v7(),
        user_key: "user".to_owned(),
        agent_key: "agent".to_owned(),
        recall_id: Uuid::now_v7(),
        memory_id: Uuid::now_v7(),
        kind: "used".to_owned(),
        rank: None,
        occurred_at: Utc::now(),
        correction_evidence_id: None,
        sample_probability: 1.0,
        aggregated_at: None,
    };
    let plan = db::from(&table)
        .insert_many(&[row])
        .single_statement()
        .ignore_conflicts_on((
            &table.user_key,
            &table.agent_key,
            &table.recall_id,
            &table.memory_id,
            &table.kind,
        ))
        .plan()
        .expect("valid typed event insert");

    assert!(plan.sql.contains("ON CONFLICT"));
    assert!(
        plan.sql
            .contains("user_key, agent_key, recall_id, memory_id, kind")
    );
    assert!(plan.sql.ends_with("DO NOTHING"));
}

/// Verifies builder errors accumulate until the asynchronous terminal method.
#[tokio::test]
async fn builder_accumulates_configuration_errors() {
    let result = RecallStore::builder(pool().await)
        .retention(Duration::zero())
        .use_decay_half_life(Duration::zero())
        .retrieved_sampling(f64::NAN)
        .max_record_batch(0)
        .build()
        .await;
    assert!(matches!(
        result,
        Err(RecallStoreError::InvalidConfiguration(errors)) if errors.len() == 4
    ));
}

/// Verifies the default recorder creates no durable retrieved rows.
#[tokio::test]
async fn default_recorder_disables_retrieved_events() {
    let store = RecallStore::builder(pool().await)
        .build()
        .await
        .expect("default store");
    let recorder = store.recorder("user", "agent").expect("valid scope");
    let batch = recorder.retrieved(&receipt()).expect("valid receipt");

    assert!(batch.is_empty());
}

/// Verifies a recorder rejects a valid batch from another application scope.
#[tokio::test]
async fn recorder_rejects_cross_scope_batches_before_database_access() {
    let store = RecallStore::builder(pool().await)
        .build()
        .await
        .expect("default store");
    let recorder = store.recorder("other", "agent").expect("valid scope");
    let receipt = receipt();
    let batch =
        RecallBatch::used(&receipt, [receipt.candidates[0].memory_id]).expect("valid outcome");
    let result = recorder.record_many(&[batch]).await;

    assert!(matches!(result, Err(RecallStoreError::ScopeMismatch)));
}

/// Verifies recorder event bounds are enforced before opening a transaction.
#[tokio::test]
async fn recorder_rejects_oversized_batches_before_database_access() {
    let store = RecallStore::builder(pool().await)
        .max_record_batch(1)
        .retrieved_sampling(1.0)
        .build()
        .await
        .expect("valid store");
    let receipt = RecallReceipt::new(
        ("user".to_owned(), "agent".to_owned()),
        vec![
            crate::RecallCandidate {
                memory_id: MemoryId::new(),
                rank: 1,
            },
            crate::RecallCandidate {
                memory_id: MemoryId::new(),
                rank: 2,
            },
        ],
    )
    .expect("valid receipt");
    let recorder = store.recorder("user", "agent").expect("valid scope");
    let batch = recorder.retrieved(&receipt).expect("valid batch");
    let result = recorder.record_many(&[batch]).await;

    assert!(matches!(
        result,
        Err(RecallStoreError::RecordBatchTooLarge {
            count: 2,
            maximum: 1
        })
    ));
}
