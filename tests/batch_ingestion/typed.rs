use super::*;
use evimora::*;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", content = "value")]
enum Content {
    Text(String),
    LivesIn { person: String, city: String },
}
impl MemoryContent for Content {
    const REVISION: &'static str = "batch.typed.1";
    fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Text(text) => text.into(),
            Self::LivesIn { person, city } => format!("{person} lives in {city}.").into(),
        }
    }
}

/// Structured claims retain native owners and exact payloads through batch publication and context.
#[tokio::test]
async fn mixed_content_with_cross_message_context() {
    let sources = [message(7, "My sister"), message(8, "lives in Pune.")];
    let store = Store::<Content>::new(&sources);
    let output = json!({"memories":[
        {"evidence_index":1,"content":{"type":"LivesIn","value":{"person":"The user's sister","city":"Pune"}},"kind":"fact"},
        {"evidence_index":0,"content":{"type":"Text","value":"The user has a sister."},"kind":"fact"}
    ],"summary":"The user's sister lives in Pune."});
    let extractor = Extractor::new(vec![output.clone(), output]);
    let memory = MemoryManager::builder(store)
        .memory_extractor(extractor.clone())
        .embedding_provider(Embedder::default())
        .build()
        .await
        .unwrap();
    let preview = memory
        .ingest_many(&sources)
        .summary(64)
        .preview()
        .await
        .unwrap();
    let result = memory.ingest_many(&sources).summary(64).await.unwrap();
    let page = memory.list(&1, ListRequest::new()).await.unwrap();
    assert_eq!(page.items[1].content, preview.memories[0].content);
    assert_eq!(
        page.items[1].evidence_id,
        sources[preview.memories[0].evidence_index].id
    );
    assert_eq!(result.memory_ids, ["7:0", "8:0"]);
    let found = memory.search(&1, "Pune").await.unwrap();
    let context = context::ContextAssembler::compact()
        .assemble(&found, context::ContextOptions::default())
        .unwrap();
    let typed = context
        .groups
        .iter()
        .flat_map(|g| g.claims())
        .find(|c| c.memory.evidence_id == 8)
        .unwrap();
    assert_eq!(
        typed.memory.content,
        Content::LivesIn {
            person: "The user's sister".into(),
            city: "Pune".into()
        }
    );
    assert!(
        context
            .rendered
            .contains("The user's sister lives in Pune.")
    );
    assert_eq!(
        result.summary.as_deref(),
        Some("The user's sister lives in Pune.")
    );
    let requests = extractor.requests.lock().unwrap();
    assert!(requests[0].2["$defs"]["Content"].is_object());
}
