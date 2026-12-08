use super::fixtures::{Embedder, Extractor, Message, TestError};
use crate::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

struct Store {
    revision: Arc<AtomicU64>,
    relations: Arc<Mutex<Vec<ReconciliationDecision<i64>>>>,
}

impl MemoryStore for Store {
    type Content = String;
    type Evidence = Message<i64>;
    type Scope = i64;
    type EvidenceId = i64;
    type MemoryId = i64;
    type Cursor = i64;
    type Error = TestError;
    async fn list(
        &self,
        _: &i64,
        _: &ListRequest<i64>,
    ) -> Result<MemoryPage<Memory<i64, i64>, i64>, TestError> {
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
        _: &i64,
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<i64, i64>>, TestError> {
        Err(TestError)
    }
}

impl ReconciliationStore for Store {
    type Revision = u64;
    async fn load_reconciliation(
        &self,
        scope: &i64,
        ids: &[i64],
        _: &MemoryLimits,
    ) -> Result<ReconciliationSnapshot<i64, u64>, TestError> {
        if *scope != 7 || ids != [10] {
            return Err(TestError);
        }
        Ok(ReconciliationSnapshot {
            revision: self.revision.load(Ordering::SeqCst),
            group: ReconciliationGroup {
                new_claims: vec![claim(10, "Vivek lives in Pune")],
                candidates: vec![claim(9, "Vivek lives in Mumbai")],
            },
        })
    }
    async fn publish_reconciliation(
        &self,
        _: &i64,
        snapshot: &ReconciliationSnapshot<i64, u64>,
        decisions: &[ReconciliationDecision<i64>],
        _: &str,
    ) -> Result<(), TestError> {
        let mut relations = self.relations.lock().map_err(|_| TestError)?;
        self.revision
            .compare_exchange(
                snapshot.revision,
                snapshot.revision + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .map_err(|_| TestError)?;
        *relations = decisions.to_vec();
        Ok(())
    }
}

fn claim(id: i64, text: &str) -> ReconciliationClaim<i64> {
    ReconciliationClaim {
        id,
        content: text.into(),
        kind: MemoryKind::State,
        temporal: TemporalMetadata::default(),
    }
}

struct Classifier {
    revision: Option<Arc<AtomicU64>>,
    target: i64,
    empty: bool,
}
#[async_trait::async_trait]
impl MemoryReconciler<i64> for Classifier {
    fn revision(&self) -> &str {
        "relations-v1"
    }
    async fn reconcile(
        &self,
        _: &ReconciliationGroup<i64>,
    ) -> Result<Vec<ReconciliationDecision<i64>>, ProviderError> {
        if let Some(revision) = &self.revision {
            revision.fetch_add(1, Ordering::SeqCst);
        }
        if self.empty {
            return Ok(Vec::new());
        }
        Ok(vec![ReconciliationDecision {
            from_memory_id: 10,
            to_memory_id: self.target,
            outcome: ReconciliationOutcome::Supersedes { effective_at: None },
        }])
    }
}

/// Verifies stale snapshots cannot overwrite relations and the core performs no hidden retry.
#[tokio::test]
async fn revision_conflict_preserves_relations() {
    let revision = Arc::new(AtomicU64::new(1));
    let relations = Arc::new(Mutex::new(Vec::new()));
    let memory = MemoryManager::builder(Store {
        revision: revision.clone(),
        relations: relations.clone(),
    })
    .memory_extractor(Extractor)
    .embedding_provider(Embedder)
    .reconciler(Classifier {
        revision: Some(revision.clone()),
        target: 9,
        empty: false,
    })
    .build()
    .await
    .expect("configuration");
    assert!(matches!(
        memory.reconcile(&7, &[10]).await,
        Err(MemoryManagerError::Store(_))
    ));
    assert!(relations.lock().expect("lock").is_empty());
    assert_eq!(revision.load(Ordering::SeqCst), 2);
}

/// Verifies an unrecognized provider identity cannot reach relation publication.
#[tokio::test]
async fn foreign_relation_id_is_rejected() {
    let relations = Arc::new(Mutex::new(Vec::new()));
    let memory = MemoryManager::builder(Store {
        revision: Arc::new(AtomicU64::new(1)),
        relations: relations.clone(),
    })
    .memory_extractor(Extractor)
    .embedding_provider(Embedder)
    .reconciler(Classifier {
        revision: None,
        target: 99,
        empty: false,
    })
    .build()
    .await
    .expect("configuration");
    assert!(matches!(
        memory.reconcile(&7, &[10]).await,
        Err(MemoryManagerError::InvalidInput(_))
    ));
    assert!(relations.lock().expect("lock").is_empty());
}

/// Verifies explicit reconciliation publishes native IDs and empty reruns clear prior classification.
#[tokio::test]
async fn complete_classification_can_be_cleared() {
    let revision = Arc::new(AtomicU64::new(1));
    let relations = Arc::new(Mutex::new(Vec::new()));
    for empty in [false, true] {
        let memory = MemoryManager::builder(Store {
            revision: revision.clone(),
            relations: relations.clone(),
        })
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .reconciler(Classifier {
            revision: None,
            target: 9,
            empty,
        })
        .build()
        .await
        .expect("configuration");
        memory.reconcile(&7, &[10]).await.expect("commit");
        assert_eq!(relations.lock().expect("lock").len(), usize::from(!empty));
    }
}
