use evimora_eval::{HnswComparator, HnswComparisonOptions, HnswQuery};
use mool as db;
use uuid::Uuid;

/// Verifies the comparator proves plan separation and reports high recall on a live pgvector index.
#[tokio::test]
async fn compares_forced_exact_and_hnsw_paths() {
    if std::env::var("EVIMORA_EVAL_DESTRUCTIVE_FIXTURE").as_deref() != Ok("1") {
        return;
    }
    let Some(database_url) = std::env::var("EVIMORA_EVAL_DATABASE_URL").ok() else {
        return;
    };
    let mut conf = db::DbConf::from_url(&database_url).expect("valid fixture URL");
    conf.min_connections = 0;
    conf.max_connections = 4;
    conf.lazy = false;
    let mut pool = db::DbPool::from_conf(&conf)
        .await
        .expect("disposable PostgreSQL must accept connections");
    create_fixture(&mut pool).await;
    let queries = fixture_queries();
    let comparison = HnswComparator::new(pool)
        .compare(
            &queries,
            HnswComparisonOptions {
                repetitions: 2,
                ..HnswComparisonOptions::default()
            },
        )
        .await
        .expect("forced exact and HNSW plans should be comparable");
    assert_eq!(comparison.cases.len(), queries.len());
    assert!(comparison.mean_recall_at_k >= 0.9);
    assert!(
        comparison
            .hnsw_plan
            .to_string()
            .contains("evimora_memories_current_embedding_idx")
    );
    write_comparison(&comparison).await;
}

async fn write_comparison(comparison: &evimora_eval::HnswComparison) {
    let Some(path) = std::env::var_os("EVIMORA_EVAL_OUTPUT") else {
        return;
    };
    let bytes = serde_json::to_vec_pretty(comparison).expect("comparison should serialize as JSON");
    tokio::fs::write(path, bytes)
        .await
        .expect("comparison output should be writable");
}

async fn create_fixture(pool: &mut db::DbPool) {
    for statement in fixture_schema() {
        db::query(statement)
            .execute(pool)
            .await
            .expect("fixture schema statement should succeed");
    }
    for index in 0..500_u32 {
        insert_memory(pool, index).await;
    }
    db::query(
        "CREATE INDEX evimora_memories_current_embedding_idx ON evimora_memories \
         USING HNSW ((embedding::vector(3)) vector_cosine_ops) \
         WHERE stale = FALSE AND current_for_retrieval = TRUE",
    )
    .execute(pool)
    .await
    .expect("HNSW fixture index should be created");
    db::query("ANALYZE evimora_memories")
        .execute(pool)
        .await
        .expect("fixture statistics should be refreshed");
}

fn fixture_schema() -> [&'static str; 4] {
    [
        "DROP TABLE IF EXISTS evimora_memories",
        "DROP TABLE IF EXISTS evimora_profile",
        "CREATE TABLE evimora_profile (id SMALLINT PRIMARY KEY, embedding_dimensions INTEGER NOT NULL)",
        "CREATE TABLE evimora_memories (id UUID PRIMARY KEY, user_key TEXT NOT NULL, agent_key TEXT NOT NULL, embedding vector(3) NOT NULL, stale BOOLEAN NOT NULL, current_for_retrieval BOOLEAN NOT NULL)",
    ]
}

async fn insert_memory(pool: &mut db::DbPool, index: u32) {
    if index == 0 {
        db::query("INSERT INTO evimora_profile (id, embedding_dimensions) VALUES (1, 3)")
            .execute(pool)
            .await
            .expect("profile fixture should be inserted");
    }
    let vector = format_vector(&fixture_vector(index));
    db::query(
        "INSERT INTO evimora_memories \
         (id, user_key, agent_key, embedding, stale, current_for_retrieval) \
         VALUES (:id, 'eval-user', 'eval-agent', CAST(:embedding AS vector(3)), FALSE, TRUE)",
    )
    .bind("id", Uuid::now_v7())
    .bind("embedding", vector)
    .execute(pool)
    .await
    .expect("memory fixture should be inserted");
}

fn fixture_queries() -> Vec<HnswQuery> {
    [7_u32, 101, 249, 413]
        .into_iter()
        .map(|index| HnswQuery {
            query_id: format!("q-{index}"),
            user_key: "eval-user".to_owned(),
            agent_key: "eval-agent".to_owned(),
            embedding: fixture_vector(index),
        })
        .collect()
}

fn fixture_vector(index: u32) -> Vec<f32> {
    let angle = index as f32 * 0.017_453_292;
    vec![angle.cos(), angle.sin(), (index % 17) as f32 / 17.0]
}

fn format_vector(values: &[f32]) -> String {
    let values = values
        .iter()
        .map(f32::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("[{values}]")
}
