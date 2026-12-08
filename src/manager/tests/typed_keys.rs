use super::fixtures::*;
use crate::{context::*, *};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    fmt::{Debug, Display},
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
struct Fact {
    label: String,
}
impl MemoryContent for Fact {
    const REVISION: &'static str = "fact.1";
    fn text(&self) -> Cow<'_, str> {
        self.label.as_str().into()
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", content = "value")]
enum Mixed {
    Text(String),
    Fact(Fact),
}
impl MemoryContent for Mixed {
    const REVISION: &'static str = "mixed.1";
    fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Text(text) => text.as_str().into(),
            Self::Fact(fact) => fact.text(),
        }
    }
}
struct TypedExtractor<C>(C);
#[async_trait::async_trait]
impl<C: MemoryContent> MemoryExtractor<C> for TypedExtractor<C> {
    fn revision(&self) -> &str {
        "fixture.1"
    }
    async fn extract(
        &self,
        _: ExtractionRequest<'_>,
    ) -> Result<crate::Extraction<C>, ProviderError> {
        Ok(crate::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: self.0.clone(),
                kind: MemoryKind::Fact,
                entities: Some(vec![]),
                temporal: Default::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

/// Verifies both durable claim and evidence IDs stay native through typed context assembly.
async fn check<Id, C>(id: Id, content: C)
where
    Id: Clone + Debug + Display + Ord + Send + Sync,
    C: MemoryContent + Debug + PartialEq,
{
    let manager = MemoryManager::builder(ChatStore::<Id, C> {
        rows: Arc::new(Mutex::new(Default::default())),
    })
    .memory_extractor(TypedExtractor(content.clone()))
    .embedding_provider(Embedder)
    .build()
    .await
    .unwrap();
    assert_eq!(
        manager
            .ingest(&Message {
                id: id.clone(),
                content: "source".into()
            })
            .await
            .unwrap()
            .memory_ids,
        vec![id.clone()]
    );
    let results = manager.search(&id, "claim").await.unwrap();
    let page = manager.list(&id, ListRequest::new()).await.unwrap();
    assert_eq!(page.items[0].content, content);
    assert_eq!(page.items[0].id, id);
    assert_eq!(page.items[0].evidence_id, id);
    let preview = manager
        .ingest(&Message {
            id: id.clone(),
            content: "source".into(),
        })
        .preview()
        .await
        .unwrap();
    assert_eq!(preview.memories[0].content, content);
    assert_eq!(results[0].memory.content, content);
    assert_eq!(results[0].memory.evidence_id, id);
    let context = ContextAssembler::default()
        .assemble(&results, ContextOptions::default())
        .unwrap();
    assert_eq!(context.selected_memory_ids, vec![id]);
    assert_eq!(context.groups[0].claims()[0].memory.content, content);
}

/// String, struct, and enum payloads each preserve string, integer, and UUID claim/evidence IDs.
#[tokio::test]
async fn native_ids_for_every_content_shape() {
    check(42_i64, "plain".to_string()).await;
    check("claim-key".to_string(), "plain".to_string()).await;
    check(uuid::Uuid::now_v7(), "plain".to_string()).await;
    let fact = Fact {
        label: "structured fact".into(),
    };
    check(42_i64, fact.clone()).await;
    check("claim-key".to_string(), fact.clone()).await;
    check(uuid::Uuid::now_v7(), fact.clone()).await;
    check(42_i64, Mixed::Fact(fact.clone())).await;
    check("claim-key".to_string(), Mixed::Fact(fact.clone())).await;
    check(uuid::Uuid::now_v7(), Mixed::Fact(fact)).await;
    check(42_i64, Mixed::Text("plain enum variant".into())).await;
}
