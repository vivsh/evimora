#![cfg(feature = "postgres")]

#[path = "memory_postgres_live/storage_traits.rs"]
mod storage_traits;

#[path = "memory_postgres_live/typed.rs"]
mod typed;

#[path = "memory_postgres_live/batch.rs"]
mod batch;

#[path = "memory_postgres_live/listing.rs"]
mod listing;
#[path = "memory_postgres_live/preview.rs"]
mod preview;
#[path = "memory_postgres_live/transactions.rs"]
mod transactions;

#[path = "support/postgres.rs"]
mod postgres;

use mool as db;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;

use async_trait::async_trait;
use evimora::MemoryManager;
use evimora::postgres::{EvidenceSubmission, MemoryId, PostgresStore, StoredEvidence};
use evimora::postgres::{MemoryProfile, memory_schema};
use evimora::{
    Embedding, EmbeddingProfile, EmbeddingProvider, ExtractedEntity, ExtractedMemory,
    ExtractionRequest, MemoryExtractor, MemoryKind, MemoryLimits, MemoryReconciler, ProviderError,
    ReconciliationDecision, ReconciliationGroup, ReconciliationOutcome, SearchRequest,
    SearchWeights, TemporalMetadata, TemporalPrecision, TemporalState,
};

struct FlakyExtractor {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl MemoryExtractor for FlakyExtractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(ProviderError::new(
                "transient_extraction",
                "intentional live-test failure",
                true,
            ));
        }
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(vec![ExtractedEntity {
                    entity_key: "seat:aisle".to_owned(),
                    kind: "preference".to_owned(),
                    canonical_name: "Aisle seat".to_owned(),
                    aliases: vec!["aisle".to_owned()],
                    metadata: serde_json::json!({}),
                }]),
                kind: MemoryKind::Fact,
                temporal: TemporalMetadata::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

struct Embedder;

#[async_trait]
impl EmbeddingProvider for Embedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "live-embedding".to_owned(),
            revision: "v1".to_owned(),
            dimensions: 3,
            document_format_revision: "claim-text-v1".to_owned(),
        }
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts
            .iter()
            .map(|_| {
                Embedding::new(vec![1.0, 0.0, 0.0]).map_err(|error| {
                    ProviderError::new("invalid_test_embedding", error.to_string(), false)
                })
            })
            .collect()
    }
}

struct Reconciler;

#[async_trait]
impl MemoryReconciler<MemoryId> for Reconciler {
    fn revision(&self) -> &str {
        "live-reconciler-v1"
    }

    async fn reconcile(
        &self,
        _group: &ReconciliationGroup<MemoryId>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        Ok(Vec::new())
    }
}

struct BlockingExtractor {
    calls: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct StaticExtractor;

#[async_trait]
impl MemoryExtractor for StaticExtractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(Vec::new()),
                kind: MemoryKind::Fact,
                temporal: TemporalMetadata::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

struct TemporalExtractor;

#[async_trait]
impl MemoryExtractor for TemporalExtractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        let valid_from = if request.evidences[0].content.to_owned().contains("Paris") {
            Some(timestamp("2020-01-01T00:00:00Z"))
        } else if request.evidences[0].content.to_owned().contains("Berlin") {
            Some(timestamp("2024-01-01T00:00:00Z"))
        } else {
            None
        };
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(Vec::new()),
                kind: MemoryKind::State,
                temporal: TemporalMetadata {
                    valid_from,
                    valid_until: None,
                    event_at: None,
                    precision: TemporalPrecision::Day,
                    state: TemporalState::Ongoing,
                },
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

struct TemporalReconciler;

#[async_trait]
impl MemoryReconciler<MemoryId> for TemporalReconciler {
    fn revision(&self) -> &str {
        "live-reconciler-v1"
    }

    async fn reconcile(
        &self,
        group: &ReconciliationGroup<MemoryId>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        let mut decisions = Vec::new();
        for new_claim in &group.new_claims {
            for candidate in &group.candidates {
                if new_claim.text().contains("Berlin") && candidate.text().contains("Paris") {
                    decisions.push(ReconciliationDecision {
                        from_memory_id: new_claim.id,
                        to_memory_id: candidate.id,
                        outcome: ReconciliationOutcome::Supersedes {
                            effective_at: Some(timestamp("2024-01-01T00:00:00Z")),
                        },
                    });
                }
            }
        }
        Ok(decisions)
    }
}

struct ConflictReconciler;

#[async_trait]
impl MemoryReconciler<MemoryId> for ConflictReconciler {
    fn revision(&self) -> &str {
        "live-reconciler-v1"
    }

    async fn reconcile(
        &self,
        group: &ReconciliationGroup<MemoryId>,
    ) -> Result<Vec<ReconciliationDecision<MemoryId>>, ProviderError> {
        let mut decisions = Vec::new();
        for new_claim in &group.new_claims {
            for candidate in &group.candidates {
                if new_claim.text().contains("tea") && candidate.text().contains("tea") {
                    decisions.push(ReconciliationDecision {
                        from_memory_id: new_claim.id,
                        to_memory_id: candidate.id,
                        outcome: ReconciliationOutcome::Conflicts,
                    });
                }
            }
        }
        Ok(decisions)
    }
}

#[async_trait]
impl MemoryExtractor for BlockingExtractor {
    fn revision(&self) -> &str {
        "live-extractor-v1"
    }

    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction, ProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.release.notified().await;
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: request.evidences[0].content.to_owned(),
                entities: Some(Vec::new()),
                kind: MemoryKind::Fact,
                temporal: TemporalMetadata::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

/// Verifies evidence durability before provider failure, retry idempotency, search, and staleness on PostgreSQL/pgvector.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn evidence_pipeline_executes_on_live_postgres() {
    let (pool, schema_name) = test_database().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let manager = test_manager(&pool, &calls).await;
    exercise_pipeline(&manager, &calls).await;
    drop(manager);
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Verifies effective supersession, historical resolution, and stale-superseder reactivation.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn temporal_supersession_resolves_current_and_as_of_views() {
    let (pool, schema_name) = test_database().await;
    let manager = temporal_manager(&pool).await;
    let scope = ("user-time".to_owned(), "agent".to_owned());
    let before_ingestion = chrono::Utc::now();
    publish(&manager, &scope, "home:v1", "The user lives in Paris.").await;
    publish(&manager, &scope, "home:v2", "The user lives in Berlin.").await;

    assert_temporal_retrieval(&manager, &scope, before_ingestion).await;
    drop(manager);
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Checks transaction time, valid time, and stale-superseder projection behavior.
async fn assert_temporal_retrieval(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
    before_ingestion: chrono::DateTime<chrono::Utc>,
) {
    assert!(
        manager
            .search_with(
                scope,
                SearchRequest::new("Where did the user live?")
                    .unwrap()
                    .history()
                    .known_at(before_ingestion),
            )
            .await
            .unwrap()
            .is_empty()
    );
    let current = manager
        .search(scope, "Where does the user live?")
        .await
        .unwrap();
    assert_eq!(current.len(), 1);
    assert!(current[0].memory.content.contains("Berlin"));
    let historical = manager
        .search_with(
            scope,
            SearchRequest::new("Where did the user live?")
                .unwrap()
                .as_of(timestamp("2022-01-01T00:00:00Z")),
        )
        .await
        .unwrap();
    assert_eq!(historical.len(), 1);
    assert!(historical[0].memory.content.contains("Paris"));
    manager.store().mark_stale(scope, "home:v2").await.unwrap();
    let reactivated = manager
        .search(scope, "Where does the user live?")
        .await
        .unwrap();
    assert_eq!(reactivated.len(), 1);
    assert!(reactivated[0].memory.content.contains("Paris"));
}

/// Verifies oversized foreground components use archive fallback until a bounded rebuild.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn deferred_projection_remains_searchable_and_rebuildable() {
    let (pool, schema_name) = test_database().await;
    let limits = MemoryLimits {
        max_foreground_projection_nodes: 1,
        ..MemoryLimits::default()
    };
    let manager = static_manager(&pool, limits).await;
    let scope = ("user-projection".to_owned(), "agent".to_owned());
    publish(&manager, &scope, "same:v1", "The user prefers quiet rooms.").await;
    publish(&manager, &scope, "same:v2", "The user prefers quiet rooms.").await;
    execute_sql(&pool, "UPDATE evimora_scopes SET projection_pending = TRUE").await;
    let results = manager
        .search(
            &("user-projection".to_owned(), "agent".to_owned()),
            "quiet rooms",
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].support_count, 2);
    assert_eq!(
        manager
            .store()
            .refresh_projection(&scope, 10)
            .await
            .unwrap(),
        2
    );
    drop(manager);
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Verifies recursive fallback collapses a three-claim chain whose middle claim was not ranked.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn recursive_relation_fallback_resolves_non_ranked_intermediate_claim() {
    let (pool, schema_name) = test_database().await;
    let manager = static_manager(&pool, MemoryLimits::default()).await;
    let scope = ("user-chain".to_owned(), "agent".to_owned());
    publish(&manager, &scope, "chain:v1", "anchor alpha").await;
    publish(&manager, &scope, "chain:v2", "unranked bridge statement").await;
    publish(&manager, &scope, "chain:v3", "anchor gamma").await;
    seed_corroboration_chain(&pool).await;
    let mut request = SearchRequest::new("anchor").unwrap();
    request.weights = SearchWeights {
        lexical: 1.0,
        vector: 0.0,
        entity: 0.0,
        temporal: 0.0,
    };
    let results = manager
        .search_with(&("user-chain".to_owned(), "agent".to_owned()), request)
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].support_count, 3);
    drop(manager);
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Verifies PostgreSQL can plan the partial GIN and HNSW indexes used by current retrieval.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with pgvector installed"]
async fn current_retrieval_specialized_indexes_are_plannable() {
    let (pool, schema_name) = test_database().await;
    let manager = static_manager(&pool, MemoryLimits::default()).await;
    publish(
        &manager,
        &("user-index".into(), "agent".into()),
        "claim:v1",
        "The user likes tea.",
    )
    .await;
    let database_url = std::env::var("MEMORY_POSTGRES_DATABASE_URL").unwrap();
    let planner = postgres::connect(
        &database_url,
        1,
        &[
            ("search_path", &format!("{schema_name},public")),
            ("enable_seqscan", "off"),
        ],
    )
    .await
    .unwrap();
    let vector_plan = explain(
        &planner,
        "SELECT id FROM evimora_memories WHERE stale = FALSE \
         AND current_for_retrieval = TRUE \
         ORDER BY embedding::vector(3) <=> '[1,0,0]'::vector(3) LIMIT 5",
    )
    .await;
    assert!(vector_plan.contains("evimora_memories_current_embedding_idx"));
    let text_plan = explain(
        &planner,
        "SELECT id FROM evimora_memories WHERE stale = FALSE \
         AND current_for_retrieval = TRUE \
         AND search_vector @@ plainto_tsquery('simple', 'tea')",
    )
    .await;
    assert!(text_plan.contains("evimora_memories_current_text_idx"));
    drop(planner);
    drop(manager);
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Creates an isolated migrated schema within the configured live test database.
async fn test_database() -> (db::DbPool, String) {
    test_database_with_profile(MemoryProfile::new(
        "live-embedding",
        "v1",
        3,
        "claim-text-v1",
        "live-extractor-v1",
        "live-reconciler-v1",
    ))
    .await
}

/// Creates a fresh isolated schema with the selected Rust content compatibility profile.
async fn test_database_with_profile(profile: MemoryProfile) -> (db::DbPool, String) {
    let database_url = std::env::var("MEMORY_POSTGRES_DATABASE_URL")
        .expect("MEMORY_POSTGRES_DATABASE_URL must select an isolated test database");
    let admin = postgres::connect(&database_url, 1, &[]).await.unwrap();
    let schema = format!("evimora_test_{}", uuid::Uuid::now_v7().simple());
    execute_sql(&admin, &format!("CREATE SCHEMA {schema}")).await;
    drop(admin);
    let pool = postgres::connect(
        &database_url,
        8,
        &[("search_path", &format!("{schema},public"))],
    )
    .await
    .unwrap();
    for statement in migration_sql(profile) {
        execute_sql(&pool, &statement).await;
    }
    (pool, schema)
}

/// Seeds a canonical two-edge chain and forces archive-index relation fallback.
async fn seed_corroboration_chain(pool: &db::DbPool) {
    let rows = db::query(
        "SELECT memory.id, memory.evidence_id FROM evimora_memories memory \
         JOIN evimora_evidence evidence ON evidence.id = memory.evidence_id \
         WHERE memory.user_key = 'user-chain' AND memory.agent_key = 'agent' \
         ORDER BY evidence.evidence_key",
    )
    .all::<(uuid::Uuid, uuid::Uuid)>(&mut pool.clone())
    .await
    .unwrap();
    assert_eq!(rows.len(), 3);
    insert_corroboration(pool, rows[0], rows[1]).await;
    insert_corroboration(pool, rows[1], rows[2]).await;
    execute_sql(
        pool,
        "UPDATE evimora_scopes SET projection_pending = TRUE \
         WHERE user_key = 'user-chain' AND agent_key = 'agent'",
    )
    .await;
}

/// Inserts one symmetric relation using canonical UUID ordering.
async fn insert_corroboration(
    pool: &db::DbPool,
    left: (uuid::Uuid, uuid::Uuid),
    right: (uuid::Uuid, uuid::Uuid),
) {
    let (from, to) = if left.0 < right.0 {
        (left.0, right.0)
    } else {
        (right.0, left.0)
    };
    db::query(
        "INSERT INTO evimora_relations \
         (from_memory_id, to_memory_id, user_key, agent_key, origin_evidence_id, \
          kind, effective_at, reconciler_revision, created_at) \
         VALUES (:from, :to, 'user-chain', 'agent', :evidence, 'corroborates', NULL, 'fixture', now())",
    )
    .bind("from", from)
    .bind("to", to)
    .bind("evidence", right.1)
    .execute(&mut pool.clone())
    .await
    .unwrap();
}

/// Builds deterministic temporal providers for relation-time acceptance tests.
async fn temporal_manager(pool: &db::DbPool) -> MemoryManager<PostgresStore> {
    MemoryManager::builder(store(pool))
        .memory_extractor(TemporalExtractor)
        .embedding_provider(Embedder)
        .reconciler(TemporalReconciler)
        .build()
        .await
        .unwrap()
}

/// Builds deterministic providers with caller-selected operational limits.
async fn static_manager(pool: &db::DbPool, limits: MemoryLimits) -> MemoryManager<PostgresStore> {
    MemoryManager::builder(store(pool))
        .memory_extractor(StaticExtractor)
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .limits(limits)
        .build()
        .await
        .unwrap()
}

fn timestamp(value: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(value)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

/// Returns a deterministic PostgreSQL plan with sequential scans disabled for index assertions.
async fn explain(pool: &db::DbPool, sql: &str) -> String {
    db::query(&format!("EXPLAIN (COSTS OFF) {sql}"))
        .all::<(String,)>(&mut pool.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|(line,)| line)
        .collect::<Vec<_>>()
        .join("\n")
}

/// Builds deterministic providers against the migrated live schema.
async fn test_manager(pool: &db::DbPool, calls: &Arc<AtomicUsize>) -> MemoryManager<PostgresStore> {
    MemoryManager::builder(store(pool))
        .memory_extractor(FlakyExtractor {
            calls: Arc::clone(calls),
        })
        .embedding_provider(Embedder)
        .reconciler(Reconciler)
        .build()
        .await
        .unwrap()
}

/// Exercises failure recovery, reconciliation, isolation, representative promotion, and cascades.
async fn exercise_pipeline(manager: &MemoryManager<PostgresStore>, calls: &Arc<AtomicUsize>) {
    let scope = ("user-1".to_owned(), "agent-1".to_owned());
    let evidence = manager
        .store()
        .accept(
            &scope,
            EvidenceSubmission::new("profile:v1", "The user prefers aisle seats.").unwrap(),
        )
        .await
        .unwrap();
    assert!(manager.ingest(&evidence).await.is_err());
    assert!(
        manager
            .store()
            .get(&scope, "profile:v1")
            .await
            .unwrap()
            .unwrap()
            .processed_at
            .is_none()
    );
    let ids = manager.ingest(&evidence).await.unwrap().memory_ids;
    assert_eq!(ids.len(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    manager.reconcile(&scope, &ids).await.unwrap();
    publish(
        manager,
        &scope,
        "profile:v2",
        "The user prefers aisle seats.",
    )
    .await;
    assert_retrieval_and_lifecycle(manager, &scope).await;
}

/// Verifies search isolation, representative promotion, staleness, and deletion cascades.
async fn assert_retrieval_and_lifecycle(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
) {
    assert_initial_retrieval(manager).await;
    assert_stale_lifecycle(manager, scope).await;
}

/// Checks corroboration collapse, aliases, and exact scope isolation.
async fn assert_initial_retrieval(manager: &MemoryManager<PostgresStore>) {
    let results = manager
        .search(&("user-1".to_owned(), "agent-1".to_owned()), "aisle seats")
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].support_count, 2);
    let mut alias_request = SearchRequest::new("seat preference").unwrap();
    alias_request.entity_keys = vec!["aisle".to_owned()];
    alias_request.weights = SearchWeights {
        lexical: 0.0,
        vector: 0.0,
        entity: 1.0,
        temporal: 0.0,
    };
    assert_eq!(
        manager
            .search_with(&("user-1".to_owned(), "agent-1".to_owned()), alias_request)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        manager
            .search(&("user-2".to_owned(), "agent-1".to_owned()), "aisle seats")
            .await
            .unwrap()
            .is_empty()
    );
}

/// Checks representative promotion, complete staleness exclusion, and cascades.
async fn assert_stale_lifecycle(manager: &MemoryManager<PostgresStore>, scope: &(String, String)) {
    manager
        .store()
        .mark_stale(scope, "profile:v1")
        .await
        .unwrap();
    let promoted = manager
        .search(&("user-1".to_owned(), "agent-1".to_owned()), "aisle seats")
        .await
        .unwrap();
    assert_eq!(promoted.len(), 1);
    assert_eq!(
        promoted[0].memory.evidence_id,
        manager
            .store()
            .get(scope, "profile:v2")
            .await
            .unwrap()
            .unwrap()
            .id
    );
    manager
        .store()
        .mark_stale(scope, "profile:v2")
        .await
        .unwrap();
    assert!(
        manager
            .search(&("user-1".to_owned(), "agent-1".to_owned()), "aisle seats")
            .await
            .unwrap()
            .is_empty()
    );
    manager.store().delete(scope, "profile:v1").await.unwrap();
    manager.store().delete(scope, "profile:v2").await.unwrap();
    assert!(
        manager
            .store()
            .get(scope, "profile:v1")
            .await
            .unwrap()
            .is_none()
    );
}

/// Lowers the fixed Mool schema into reviewed PostgreSQL migration statements.
fn migration_sql(profile: MemoryProfile) -> Vec<String> {
    let schema = mool::schema()
        .extend(memory_schema(profile))
        .build()
        .unwrap();
    let planner = mool::gaman::core::OfflinePlanner::new(mool::gaman::core::Dialect::Postgres);
    let pending = planner.make_migration(schema.clone(), &[]).unwrap_err();
    let mool::gaman::core::OfflineError::NeedsInput(clarifications) = pending else {
        panic!("opaque memory indexes must require review")
    };
    let decisions = clarifications
        .into_iter()
        .map(|clarification| mool::gaman::core::Decision {
            clarification_id: clarification.id,
            answer: mool::gaman::core::Answer::AcceptRisk,
        })
        .collect::<Vec<_>>();
    let migration = planner.make_migration(schema, &decisions).unwrap().unwrap();
    planner.sql_migrate(&[migration]).unwrap()
}

async fn execute_sql(pool: &db::DbPool, sql: &str) {
    db::query(sql).execute(&mut pool.clone()).await.unwrap();
}

/// Configures the same profile used by the isolated test migration.
fn store(pool: &db::DbPool) -> PostgresStore {
    PostgresStore::new(
        pool.clone(),
        MemoryProfile::new(
            "live-embedding",
            "v1",
            3,
            "claim-text-v1",
            "live-extractor-v1",
            "live-reconciler-v1",
        ),
    )
}

/// Publishes one source and explicitly classifies exactly its returned claim IDs.
async fn publish(
    manager: &MemoryManager<PostgresStore>,
    scope: &(String, String),
    key: &str,
    text: &str,
) -> Vec<MemoryId> {
    let evidence = manager
        .store()
        .accept(scope, EvidenceSubmission::new(key, text).unwrap())
        .await
        .unwrap();
    let ids = manager.ingest(&evidence).await.unwrap().memory_ids;
    manager.reconcile(scope, &ids).await.unwrap();
    ids
}
