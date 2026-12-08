use super::fixtures::{Embedder, Extractor, Message, TestError};
use crate::*;

struct Store {
    results: Vec<SearchResult<String, i64>>,
}

impl MemoryStore for Store {
    type Content = String;
    type Evidence = Message<i64>;
    type Scope = i64;
    type EvidenceId = i64;
    type MemoryId = String;
    type Cursor = String;
    type Error = TestError;
    async fn list(
        &self,
        _: &i64,
        _: &ListRequest<String>,
    ) -> Result<MemoryPage<Memory<String, i64>, String>, TestError> {
        Err(TestError)
    }
    async fn validate(
        &self,
        _: &EmbeddingProfile,
        _: &crate::ContentProfile,
    ) -> Result<(), TestError> {
        Ok(())
    }
    async fn load_ingestions(
        &self,
        _: &[Message<i64>],
    ) -> Result<Vec<Option<Vec<String>>>, TestError> {
        Err(TestError)
    }
    async fn publish(
        &self,
        _: &[Message<i64>],
        _: &[PreparedMemory],
    ) -> Result<Vec<Vec<String>>, TestError> {
        Err(TestError)
    }
    async fn search(
        &self,
        _: &i64,
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<String, i64>>, TestError> {
        Ok(self.results.clone())
    }
}

struct Ranker {
    id: String,
    score: f64,
}
#[async_trait::async_trait]
impl MemoryReranker<String> for Ranker {
    async fn rerank(
        &self,
        _: RerankRequest<String>,
    ) -> Result<Vec<RerankResult<String>>, ProviderError> {
        Ok(vec![RerankResult {
            memory_id: self.id.clone(),
            score: self.score,
        }])
    }
}

/// Creates a native-key search result with an optional transitive conflict edge.
fn result(id: &str, conflicts: &[&str]) -> SearchResult<String, i64> {
    SearchResult {
        memory: Memory {
            id: id.into(),
            evidence_id: -42,
            position: 0,
            content: id.into(),
            kind: MemoryKind::Fact,
            temporal: TemporalMetadata::default(),
            metadata: serde_json::json!({}),
            stale: false,
        },
        score: 1.0,
        rerank_score: None,
        support_count: 1,
        conflicts: conflicts.iter().map(|id| (*id).into()).collect(),
    }
}

async fn manager(results: Vec<SearchResult<String, i64>>, ranker: Ranker) -> MemoryManager<Store> {
    MemoryManager::builder(Store { results })
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .reranker(ranker)
        .build()
        .await
        .expect("configuration")
}

/// Reranking one native string ID keeps its entire conflict component in original order.
#[tokio::test]
async fn reranking_preserves_native_conflict_component() {
    let memory = manager(
        vec![result("a", &["b"]), result("b", &["c"]), result("c", &[])],
        Ranker {
            id: "a".into(),
            score: 0.9,
        },
    )
    .await;
    let mut query = SearchRequest::new("query").expect("query");
    query.limit = 1;
    let found = memory
        .search_with(&-42, query.rerank(3))
        .await
        .expect("reranking");
    assert_eq!(
        found
            .iter()
            .map(|r| r.memory.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(found[0].rerank_score, Some(0.9));
    assert!(found[1].rerank_score.is_none());
}

/// Foreign ranking IDs and non-finite model scores never become selected memories.
#[tokio::test]
async fn invalid_ranking_is_rejected() {
    for ranker in [
        Ranker {
            id: "foreign".into(),
            score: 1.0,
        },
        Ranker {
            id: "a".into(),
            score: f64::NAN,
        },
    ] {
        let memory = manager(vec![result("a", &[])], ranker).await;
        assert!(matches!(
            memory
                .search_with(&1, SearchRequest::new("query").expect("query").rerank(10))
                .await,
            Err(MemoryManagerError::InvalidInput(_))
        ));
    }
}

/// Incomplete conflict expansion from a store fails before the optional ranker runs.
#[tokio::test]
async fn missing_conflict_counterpart_is_rejected() {
    let memory = manager(
        vec![result("a", &["missing"])],
        Ranker {
            id: "a".into(),
            score: 1.0,
        },
    )
    .await;
    assert!(matches!(
        memory.search(&1, "query").await,
        Err(MemoryManagerError::InvalidInput(_))
    ));
}
