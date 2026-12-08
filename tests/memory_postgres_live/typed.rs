use super::*;
use evimora::postgres::PostgresStoreError;
use evimora::{ContentError, MemoryContent, MemoryStore, PreparedMemory, ReconciliationStore};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct Property {
    subject: String,
    value: i64,
}
impl MemoryContent for Property {
    const REVISION: &'static str = "property.1";
    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(format!("{} has a recorded property", self.subject))
    }
}
struct Extractor;
#[async_trait]
impl MemoryExtractor<Property> for Extractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction<Property>, ProviderError> {
        request
            .decode(request.evidences[0].content)
            .map_err(|e| ProviderError::new("fixture", e.to_string(), false))
    }
}
struct TypedReconciler;
#[async_trait]
impl MemoryReconciler<MemoryId, Property> for TypedReconciler {
    fn revision(&self) -> &str {
        "live-reconciler-v1"
    }
    async fn reconcile(
        &self,
        group: &ReconciliationGroup<MemoryId, Property>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        assert_eq!(group.new_claims[0].content.value, 2);
        assert_eq!(group.candidates[0].content.value, 1);
        Ok(vec![ReconciliationDecision {
            from_memory_id: group.new_claims[0].id,
            to_memory_id: group.candidates[0].id,
            outcome: ReconciliationOutcome::Conflicts,
        }])
    }
}

fn profile() -> MemoryProfile {
    MemoryProfile::new(
        "live-embedding",
        "v1",
        3,
        "claim-text-v1",
        "live-extractor-v1",
        "live-reconciler-v1",
    )
    .content::<Property>()
    .unwrap()
}
async fn manager(pool: &db::DbPool) -> MemoryManager<PostgresStore<Property>> {
    MemoryManager::builder(PostgresStore::new(pool.clone(), profile()))
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .reconciler(TypedReconciler)
        .build()
        .await
        .unwrap()
}
async fn source(
    manager: &MemoryManager<PostgresStore<Property>>,
    key: &str,
    value: i64,
) -> StoredEvidence {
    let json = serde_json::json!({"memories":[{"evidence_index":0,"content":{"subject":"water","value":value},"kind":"fact"}]}).to_string();
    manager
        .store()
        .accept(
            &("book".into(), "reader".into()),
            EvidenceSubmission::new(key, json).unwrap(),
        )
        .await
        .unwrap()
}

/// JSONB content and native provenance survive identical rendering, reconciliation, and complete conflict retrieval.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn typed_jsonb_reconciliation_and_deletion() {
    let (pool, schema) = test_database_with_profile(profile()).await;
    let manager = manager(&pool).await;
    let scope = ("book".into(), "reader".into());
    let first = source(&manager, "page:1", 1).await;
    let second = source(&manager, "page:2", 2).await;
    manager.ingest(&first).await.unwrap();
    let ids = manager.ingest(&second).await.unwrap().memory_ids;
    manager.reconcile(&scope, &ids).await.unwrap();
    let mut request = SearchRequest::new("water").unwrap();
    request.limit = 1;
    let results = manager.search_with(&scope, request).await.unwrap();
    let page = manager
        .list(&scope, evimora::ListRequest::new().limit(1))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].content.value, 1);
    assert_eq!(page.items[0].evidence_id, first.id);
    let next = manager
        .list(
            &scope,
            evimora::ListRequest::new()
                .limit(1)
                .after(page.next_cursor.unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(next.items[0].content.value, 2);
    assert_eq!(next.next_cursor, None);
    assert_eq!(results.len(), 2);
    assert!(
        results
            .iter()
            .all(|r| r.conflicts.len() == 1 && r.support_count == 1)
    );
    assert_eq!(
        results
            .iter()
            .map(|r| r.memory.content.value)
            .collect::<std::collections::BTreeSet<_>>(),
        [1, 2].into_iter().collect()
    );
    let rows = db::query("SELECT content, text FROM evimora_memories")
        .all::<(serde_json::Value, String)>(&mut pool.clone())
        .await
        .unwrap();
    assert!(
        rows.iter()
            .all(|(content, text)| content.is_object() && text == "water has a recorded property")
    );
    manager.store().delete(&scope, "page:1").await.unwrap();
    let remaining = manager.search(&scope, "water").await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].memory.evidence_id, second.id);
    assert!(remaining[0].conflicts.is_empty());
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// A failed multi-claim insert rolls back payloads, projections, and source completion together.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn typed_publication_rollback_and_retry() {
    let (pool, schema) = test_database_with_profile(profile()).await;
    let manager = manager(&pool).await;
    let evidence = source(&manager, "page:1", 1).await;
    let valid = prepared(vec![1.0, 0.0, 0.0]);
    let invalid = prepared(vec![1.0]);
    assert!(
        manager
            .store()
            .publish(std::slice::from_ref(&evidence), &[valid, invalid])
            .await
            .is_err()
    );
    assert_eq!(
        db::query("SELECT count(*) FROM evimora_memories")
            .scalar::<i64>(&mut pool.clone())
            .await
            .unwrap(),
        0
    );
    assert!(
        manager
            .store()
            .get(&("book".into(), "reader".into()), "page:1")
            .await
            .unwrap()
            .unwrap()
            .processed_at
            .is_none()
    );
    let ids = manager.ingest(&evidence).await.unwrap().memory_ids;
    assert_eq!(ids.len(), 1);
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Builds an operation-local payload with a caller-selected vector for rollback tests.
fn prepared(vector: Vec<f32>) -> PreparedMemory<Property> {
    let claim = ExtractedMemory {
        evidence_index: 0,
        content: Property {
            subject: "water".into(),
            value: 1,
        },
        kind: MemoryKind::Fact,
        entities: Some(vec![]),
        temporal: TemporalMetadata::default(),
        metadata: serde_json::json!({}),
    };
    PreparedMemory {
        text: claim.text().into_owned(),
        claim,
        embedding: Embedding::new(vector).unwrap(),
    }
}

/// Content identity/revision/fingerprint mismatches are rejected, and corrupt JSONB never falls back to text.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn typed_profile_and_corrupt_payload_rejection() {
    let (pool, schema) = test_database_with_profile(profile()).await;
    for field in 0..3 {
        let mut incompatible = profile();
        match field {
            0 => incompatible.content.schema_id.push('x'),
            1 => incompatible.content.revision.push('x'),
            _ => incompatible.content.schema_hash[0] ^= 1,
        }
        let store = PostgresStore::<Property>::new(pool.clone(), incompatible);
        assert!(matches!(
            store
                .validate(&Embedder.profile(), &profile().content)
                .await,
            Err(PostgresStoreError::Content(ContentError::ProfileMismatch))
        ));
    }
    let manager = manager(&pool).await;
    let evidence = source(&manager, "page:1", 1).await;
    manager.ingest(&evidence).await.unwrap();
    execute_sql(
        &pool,
        "UPDATE evimora_memories SET content = '\"invalid payload\"'::jsonb",
    )
    .await;
    assert!(matches!(
        manager
            .list(
                &("book".into(), "reader".into()),
                evimora::ListRequest::new()
            )
            .await,
        Err(evimora::MemoryManagerError::Store(
            PostgresStoreError::Content(ContentError::InvalidJson)
        ))
    ));
    assert!(matches!(
        manager
            .search(&("book".into(), "reader".into()), "water")
            .await,
        Err(evimora::MemoryManagerError::Store(
            PostgresStoreError::Content(ContentError::InvalidJson)
        ))
    ));
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Typed snapshots retain revision fencing when evidence becomes stale during classification.
#[tokio::test]
#[ignore = "requires isolated MEMORY_POSTGRES_DATABASE_URL"]
async fn typed_reconciliation_revision_fence() {
    let (pool, schema) = test_database_with_profile(profile()).await;
    let manager = manager(&pool).await;
    let scope = ("book".into(), "reader".into());
    let evidence = source(&manager, "page:1", 1).await;
    let ids = manager.ingest(&evidence).await.unwrap().memory_ids;
    let snapshot = manager
        .store()
        .load_reconciliation(&scope, &ids, &MemoryLimits::default())
        .await
        .unwrap();
    assert_eq!(snapshot.group.new_claims[0].content.value, 1);
    manager.store().mark_stale(&scope, "page:1").await.unwrap();
    assert!(matches!(
        manager
            .store()
            .publish_reconciliation(&scope, &snapshot, &[], "live-reconciler-v1")
            .await,
        Err(PostgresStoreError::ScopeRevisionChanged)
    ));
    assert!(manager.ingest(&evidence).await.is_err());
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}
