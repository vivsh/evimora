use super::fixtures::{Embedder, Extractor, Message, TestError};
use crate::*;

/// Deliberately untrusted page fixture for manager response-contract validation.
struct Store(MemoryPage<Memory<i64, String>, i64>);
impl MemoryStore for Store {
    type Content = String;
    type Evidence = Message<i64>;
    type Scope = ();
    type EvidenceId = String;
    type MemoryId = i64;
    type Cursor = i64;
    type Error = TestError;

    async fn validate(&self, _: &EmbeddingProfile, _: &ContentProfile) -> Result<(), TestError> {
        Ok(())
    }
    async fn list(
        &self,
        _: &(),
        _: &ListRequest<i64>,
    ) -> Result<MemoryPage<Memory<i64, String>, i64>, TestError> {
        Ok(self.0.clone())
    }
    async fn load_ingestions(
        &self,
        _: &[Message<i64>],
    ) -> Result<Vec<Option<Vec<i64>>>, TestError> {
        Err(TestError)
    }
    async fn publish(
        &self,
        _: &[Message<i64>],
        _: &[PreparedMemory],
    ) -> Result<Vec<Vec<i64>>, TestError> {
        Err(TestError)
    }
    async fn search(
        &self,
        _: &(),
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<i64, String>>, TestError> {
        Err(TestError)
    }
}

fn claim(id: i64, stale: bool) -> Memory<i64, String> {
    Memory {
        id,
        evidence_id: "source".into(),
        position: 0,
        content: "claim".into(),
        kind: MemoryKind::Fact,
        temporal: Default::default(),
        metadata: serde_json::json!({}),
        stale,
    }
}

/// Oversized, duplicate, excluded-stale and non-progressing short pages are rejected atomically.
#[tokio::test]
async fn malformed_pages_are_rejected() {
    for page in [
        MemoryPage {
            items: vec![claim(1, false), claim(2, false), claim(3, false)],
            next_cursor: None,
        },
        MemoryPage {
            items: vec![claim(1, false), claim(1, false)],
            next_cursor: None,
        },
        MemoryPage {
            items: vec![claim(1, true)],
            next_cursor: None,
        },
        MemoryPage {
            items: vec![claim(1, false)],
            next_cursor: Some(1),
        },
        MemoryPage {
            items: vec![],
            next_cursor: Some(1),
        },
    ] {
        let manager = MemoryManager::builder(Store(page))
            .memory_extractor(Extractor)
            .embedding_provider(Embedder)
            .build()
            .await
            .unwrap();
        assert!(matches!(
            manager.list(&(), ListRequest::new().limit(2)).await,
            Err(MemoryManagerError::InvalidInput(_))
        ));
    }
}

/// Explicit stale inclusion returns the original payload and native provenance without ranking.
#[tokio::test]
async fn stale_inventory_is_explicit() {
    let expected = claim(1, true);
    let manager = MemoryManager::builder(Store(MemoryPage {
        items: vec![expected.clone()],
        next_cursor: None,
    }))
    .memory_extractor(Extractor)
    .embedding_provider(Embedder)
    .build()
    .await
    .unwrap();
    assert_eq!(
        manager
            .list(&(), ListRequest::new().include_stale(true))
            .await
            .unwrap()
            .items,
        [expected]
    );
}
