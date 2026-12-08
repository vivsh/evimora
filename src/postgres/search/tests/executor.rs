#[path = "../../../../tests/support/postgres.rs"]
mod postgres;

use mool as db;
use serde_json::Value as JsonValue;

use super::super::*;

const FIXTURE_USER: &str = "relation-work-user";
const FIXTURE_AGENT: &str = "relation-work-agent";

/// The production vector candidate window ranks at most the scoped top-K in native ID order.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with PostgreSQL and pgvector"]
async fn vector_candidate_plan_ranks_only_the_scoped_top_k() {
    let (mut pool, schema) = relation_test_pool().await;
    seed_vector_candidates(&pool).await;
    let mut request = SearchRequest::new("fixture").unwrap();
    request.weights.lexical = 0.0;
    request.candidate_limit = 5;
    let embedding = Embedding::new(vec![1.0, 0.0, 0.0]).unwrap();
    let plan = CandidatePlan::new(&request, Some(&embedding), 3, true);
    let bind = |sql: &str| {
        let query = plan
            .bind(
                db::query(sql),
                FIXTURE_USER,
                FIXTURE_AGENT,
                &request,
                Some(&embedding),
                "simple",
            )
            .unwrap();
        bind_timeline(query, &request.timeline)
    };
    let sql = plan.sql();
    let rows = bind(&sql)
        .all::<(String, Uuid, i64)>(&mut pool)
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|row| row.1).collect::<Vec<_>>(),
        [2, 4, 6, 8, 10].map(Uuid::from_u128)
    );
    let explain = format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) {sql}");
    let json = bind(&explain).scalar::<JsonValue>(&mut pool).await.unwrap();
    let root = &json[0]["Plan"];
    let window = find_plan_node(root, "WindowAgg").unwrap();
    let limit = find_plan_node(window, "Limit").unwrap();
    assert_eq!(limit["Actual Rows"].as_f64(), Some(5.0));
    execute_sql(&pool, &format!("DROP SCHEMA {schema} CASCADE")).await;
}

/// Seeds equal-distance and out-of-scope candidates to exercise top-K tie ordering.
async fn seed_vector_candidates(pool: &db::DbPool) {
    execute_sql(
        pool,
        "CREATE TABLE evimora_memories (
            id UUID PRIMARY KEY, user_key TEXT NOT NULL, agent_key TEXT NOT NULL,
            stale BOOLEAN NOT NULL, current_for_retrieval BOOLEAN NOT NULL,
            event_at TIMESTAMPTZ, valid_from TIMESTAMPTZ, valid_until TIMESTAMPTZ,
            embedding vector(3) NOT NULL
        )",
    )
    .await;
    db::query(
        "INSERT INTO evimora_memories
         SELECT ('00000000-0000-0000-0000-' || lpad(to_hex(n), 12, '0'))::UUID,
                CASE WHEN n % 2 = 0 THEN :user_key ELSE 'elsewhere' END,
                :agent_key, FALSE, TRUE, NULL, NULL, NULL, '[1,0,0]'::vector(3)
           FROM generate_series(1, 1000) AS n",
    )
    .bind("user_key", FIXTURE_USER)
    .bind("agent_key", FIXTURE_AGENT)
    .execute(&mut pool.clone())
    .await
    .unwrap();
}

/// Verifies a reverse-ordered chain reaches the edge sentinel without closing the component.
#[tokio::test]
#[ignore = "requires MEMORY_POSTGRES_DATABASE_URL with PostgreSQL"]
async fn recursive_edge_sentinel_bounds_executor_work() {
    let (mut pool, schema_name) = relation_test_pool().await;
    create_relation_tables(&pool).await;
    seed_reverse_chain(&pool, 5_000).await;
    let edge_limit = relation_query_limit(1);
    let ids = vec![Uuid::from_u128(1)];
    let relations = bound_relation_query(RELATION_NEIGHBOURHOOD_SQL, ids.clone(), edge_limit)
        .all::<MemoryRelationRow>(&mut pool)
        .await
        .unwrap();
    assert_eq!(relations.len(), edge_limit as usize);

    let explain =
        format!("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) {RELATION_NEIGHBOURHOOD_SQL}");
    let plan = bound_relation_query(&explain, ids, edge_limit)
        .scalar::<JsonValue>(&mut pool)
        .await
        .unwrap();
    let recursive_rows = recursive_union_rows(&plan).unwrap();
    assert!(
        recursive_rows <= edge_limit as f64 * 2.0 + 1.0,
        "recursive union produced {recursive_rows} rows for edge sentinel {edge_limit}"
    );
    execute_sql(&pool, &format!("DROP SCHEMA {schema_name} CASCADE")).await;
}

/// Binds the production relation statement for behavior and plan inspection.
fn bound_relation_query(sql: &str, ids: Vec<Uuid>, edge_limit: i64) -> db::RawQuery {
    db::query(sql)
        .bind("memory_ids", ids)
        .bind("user_key", FIXTURE_USER.to_owned())
        .bind("agent_key", FIXTURE_AGENT.to_owned())
        .bind("known_at_bounded", false)
        .bind("known_at", chrono::Utc::now())
        .bind("include_supersedes", true)
        .bind("supersession_at", chrono::Utc::now())
        .bind("edge_limit", edge_limit)
}

/// Finds the recursive executor node and returns its emitted row count.
fn recursive_union_rows(plan: &JsonValue) -> Option<f64> {
    find_plan_node(plan.get(0)?.get("Plan")?, "Recursive Union")?
        .get("Actual Rows")?
        .as_f64()
}

/// Recursively locates one PostgreSQL plan node by its stable node type.
fn find_plan_node<'a>(plan: &'a JsonValue, node_type: &str) -> Option<&'a JsonValue> {
    if plan.get("Node Type")?.as_str()? == node_type {
        return Some(plan);
    }
    plan.get("Plans")?
        .as_array()?
        .iter()
        .find_map(|child| find_plan_node(child, node_type))
}

/// Creates an isolated schema so the executor fixture cannot affect application data.
async fn relation_test_pool() -> (db::DbPool, String) {
    let database_url = std::env::var("MEMORY_POSTGRES_DATABASE_URL")
        .expect("MEMORY_POSTGRES_DATABASE_URL must select an isolated test database");
    let admin = postgres::connect(&database_url, 1, &[]).await.unwrap();
    let schema = format!("evimora_relation_work_{}", Uuid::now_v7().simple());
    execute_sql(&admin, &format!("CREATE SCHEMA {schema}")).await;
    drop(admin);
    let pool = postgres::connect(
        &database_url,
        1,
        &[("search_path", &format!("{schema},public"))],
    )
    .await
    .unwrap();
    (pool, schema)
}

/// Creates only the columns and indexes used by recursive relation hydration.
async fn create_relation_tables(pool: &db::DbPool) {
    execute_sql(
        pool,
        "CREATE TABLE evimora_memories (\
         id UUID PRIMARY KEY, user_key TEXT NOT NULL, agent_key TEXT NOT NULL, \
         stale BOOLEAN NOT NULL)",
    )
    .await;
    execute_sql(
        pool,
        "CREATE TABLE evimora_relations (\
         from_memory_id UUID NOT NULL, to_memory_id UUID NOT NULL, \
         user_key TEXT NOT NULL, agent_key TEXT NOT NULL, origin_evidence_id UUID NOT NULL, \
         kind TEXT NOT NULL, effective_at TIMESTAMPTZ, reconciler_revision TEXT NOT NULL, \
         created_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (from_memory_id, to_memory_id))",
    )
    .await;
    execute_sql(
        pool,
        "CREATE INDEX relation_work_to_idx ON evimora_relations \
         (to_memory_id, kind, from_memory_id)",
    )
    .await;
}

/// Seeds a long chain with the farthest relations first in physical order.
async fn seed_reverse_chain(pool: &db::DbPool, edge_count: i32) {
    db::query(
        "INSERT INTO evimora_memories (id, user_key, agent_key, stale) \
         SELECT ('00000000-0000-0000-0000-' || lpad(node::TEXT, 12, '0'))::UUID, \
                :user_key, :agent_key, FALSE \
         FROM generate_series(1, :edge_count + 1) AS node",
    )
    .bind("edge_count", edge_count)
    .bind("user_key", FIXTURE_USER)
    .bind("agent_key", FIXTURE_AGENT)
    .execute(&mut pool.clone())
    .await
    .unwrap();
    db::query(
        "INSERT INTO evimora_relations \
         (from_memory_id, to_memory_id, user_key, agent_key, origin_evidence_id, \
          kind, effective_at, reconciler_revision, created_at) \
         SELECT ('00000000-0000-0000-0000-' || lpad(edge::TEXT, 12, '0'))::UUID, \
                ('00000000-0000-0000-0000-' || lpad((edge + 1)::TEXT, 12, '0'))::UUID, \
                :user_key, :agent_key, '00000000-0000-0000-0000-000000000001'::UUID, \
                'corroborates', NULL, 'fixture', now() \
         FROM generate_series(:edge_count, 1, -1) AS edge",
    )
    .bind("edge_count", edge_count)
    .bind("user_key", FIXTURE_USER)
    .bind("agent_key", FIXTURE_AGENT)
    .execute(&mut pool.clone())
    .await
    .unwrap();
}

/// Executes one fixture DDL statement.
async fn execute_sql(pool: &db::DbPool, sql: &str) {
    db::query(sql).execute(&mut pool.clone()).await.unwrap();
}
