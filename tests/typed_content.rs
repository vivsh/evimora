//! Backend-free typed publication, retrieval, and context acceptance tests.
use chrono::{DateTime, Utc};
use evimora::{context::*, *};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    fmt::{Debug, Display},
    sync::Mutex,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "value", deny_unknown_fields)]
enum BookMemory {
    Text(String),
    IsA {
        subject: String,
        class: String,
    },
    Causes {
        cause: String,
        effect: String,
        condition: Option<String>,
        tentative: bool,
    },
}
impl MemoryContent for BookMemory {
    const REVISION: &'static str = "book.1";
    fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Text(text) => Cow::Borrowed(text),
            Self::IsA { subject, class } => Cow::Owned(format!("{subject} is a {class}.")),
            Self::Causes {
                cause,
                effect,
                condition,
                tentative,
            } => Cow::Owned(format!(
                "{cause} {} {effect}{}.",
                if *tentative { "may cause" } else { "causes" },
                condition
                    .as_ref()
                    .map(|c| format!(" when {c}"))
                    .unwrap_or_default()
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Property {
    #[schemars(length(min = 1, max = 20))]
    subject: String,
    value: i64,
}
impl MemoryContent for Property {
    const REVISION: &'static str = "property.1";
    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(format!("{} has value {}", self.subject, self.value))
    }
}

struct Source<Id> {
    id: Id,
    json: String,
}
impl<Id: Sync> Evidence for Source<Id> {
    fn content(&self) -> &str {
        &self.json
    }
    fn observed_at(&self) -> DateTime<Utc> {
        Utc::now()
    }
}
struct Store<Id, C> {
    rows: Mutex<BTreeMap<Id, Vec<PreparedMemory<C>>>>,
    conflicts: bool,
}
#[derive(Debug, thiserror::Error)]
#[error("fixture storage failure")]
struct StoreError;
impl<Id: Clone + Debug + Ord + Send + Sync, C: MemoryContent> MemoryStore for Store<Id, C> {
    type Content = C;
    type Evidence = Source<Id>;
    type Scope = Id;
    type EvidenceId = Id;
    type MemoryId = usize;
    type Cursor = usize;
    type Error = StoreError;
    async fn list(
        &self,
        _: &Id,
        _: &ListRequest<usize>,
    ) -> Result<MemoryPage<Memory<usize, Id, C>, usize>, StoreError> {
        Err(StoreError)
    }
    async fn validate(
        &self,
        _: &EmbeddingProfile,
        content: &ContentProfile,
    ) -> Result<(), StoreError> {
        if content == &ContentProfile::of::<C>().map_err(|_| StoreError)? {
            Ok(())
        } else {
            Err(StoreError)
        }
    }
    async fn load_ingestions(
        &self,
        sources: &[Source<Id>],
    ) -> Result<Vec<Option<Vec<usize>>>, StoreError> {
        if sources.len() != 1 {
            return Err(StoreError);
        }
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        Ok(vec![
            rows.get(&sources[0].id)
                .map(|claims| (0..claims.len()).collect()),
        ])
    }
    async fn publish(
        &self,
        sources: &[Source<Id>],
        claims: &[PreparedMemory<C>],
    ) -> Result<Vec<Vec<usize>>, StoreError> {
        let [source] = sources else {
            return Err(StoreError);
        };
        if claims.iter().any(|c| c.claim.evidence_index != 0) {
            return Err(StoreError);
        }
        let mut rows = self.rows.lock().map_err(|_| StoreError)?;
        let committed = rows
            .entry(source.id.clone())
            .or_insert_with(|| claims.to_vec());
        Ok(vec![(0..committed.len()).collect()])
    }
    async fn search(
        &self,
        scope: &Id,
        _: &PreparedSearch,
    ) -> Result<Vec<SearchResult<usize, Id, C>>, StoreError> {
        let rows = self.rows.lock().map_err(|_| StoreError)?;
        let count = rows.get(scope).map_or(0, Vec::len);
        Ok(rows
            .get(scope)
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(id, prepared)| SearchResult {
                memory: Memory {
                    id,
                    evidence_id: scope.clone(),
                    position: id as u32,
                    content: prepared.claim.content.clone(),
                    kind: prepared.claim.kind,
                    temporal: prepared.claim.temporal.clone(),
                    metadata: prepared.claim.metadata.clone(),
                    stale: false,
                },
                score: 1.0,
                rerank_score: None,
                support_count: 1,
                conflicts: if self.conflicts {
                    (0..count).filter(|other| *other != id).collect()
                } else {
                    vec![]
                },
            })
            .collect())
    }
}
struct Extractor;
#[async_trait::async_trait]
impl<C: MemoryContent> MemoryExtractor<C> for Extractor {
    fn revision(&self) -> &str {
        "fixture.1"
    }
    async fn extract(
        &self,
        request: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction<C>, ProviderError> {
        request
            .decode(request.evidences[0].content)
            .map_err(|e| ProviderError::new("invalid_output", e.to_string(), false))
    }
}
struct Embedder;
#[async_trait::async_trait]
impl EmbeddingProvider for Embedder {
    fn profile(&self) -> EmbeddingProfile {
        EmbeddingProfile {
            model: "fixture".into(),
            revision: "1".into(),
            dimensions: 1,
            document_format_revision: "1".into(),
        }
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        texts
            .iter()
            .map(|_| {
                Embedding::new(vec![1.0])
                    .map_err(|e| ProviderError::new("vector", e.to_string(), false))
            })
            .collect()
    }
}

/// Exercises the same manager/store path for native provenance and arbitrary Rust content.
async fn round_trip<Id, C>(id: Id, values: Vec<C>)
where
    Id: Clone + Debug + Display + Ord + Send + Sync,
    C: MemoryContent + Debug + PartialEq,
{
    let claims = values
        .iter()
        .cloned()
        .map(|content| ExtractedMemory {
            evidence_index: 0,
            content,
            kind: MemoryKind::Fact,
            entities: Some(vec![]),
            temporal: TemporalMetadata::default(),
            metadata: serde_json::json!({}),
        })
        .collect::<Vec<_>>();
    let source = Source {
        id: id.clone(),
        json: serde_json::json!({"memories":claims}).to_string(),
    };
    let manager = MemoryManager::builder(Store::<Id, C> {
        rows: Mutex::new(BTreeMap::new()),
        conflicts: false,
    })
    .memory_extractor(Extractor)
    .embedding_provider(Embedder)
    .build()
    .await
    .expect("manager");
    let ids = manager.ingest(&source).await.expect("ingest").memory_ids;
    assert_eq!(ids.len(), values.len());
    let found = manager.search(&id, "book").await.expect("search");
    assert_eq!(
        found
            .iter()
            .map(|r| r.memory.content.clone())
            .collect::<Vec<_>>(),
        values
    );
    let assembled = ContextAssembler::default()
        .assemble(&found, ContextOptions::default())
        .expect("context");
    for value in values {
        assert!(assembled.rendered.contains(value.text().as_ref()));
    }
    let rows = manager.store().rows.lock().expect("rows");
    for prepared in rows.get(&id).expect("source") {
        assert_eq!(prepared.text, prepared.claim.text());
    }
}

/// String, struct, and mixed variants retain native integer/string/UUID provenance.
#[tokio::test]
async fn content_round_trips() {
    round_trip(42_i64, vec!["A book claim".to_string()]).await;
    round_trip(
        "page-7".to_string(),
        vec![Property {
            subject: "page".into(),
            value: 7,
        }],
    )
    .await;
    round_trip(
        uuid::Uuid::now_v7(),
        vec![
            BookMemory::Text("Water exists.".into()),
            BookMemory::IsA {
                subject: "Water".into(),
                class: "compound".into(),
            },
            BookMemory::Causes {
                cause: "Heating water".into(),
                effect: "evaporation".into(),
                condition: Some("energy is supplied".into()),
                tentative: false,
            },
        ],
    )
    .await;
}

/// Decoder checks schema constraints before serde and refuses a foreign content contract.
#[test]
fn schema_validation_and_profiles() {
    let contract = ExtractionContract::new::<Property>(&MemoryLimits::default()).expect("schema");
    assert_eq!(
        contract.schema()["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert!(
        contract
            .decode::<String>(r#"{"memories":[]}"#, &[0], None)
            .is_err()
    );
    assert!(
        contract
            .decode::<Property>(
                r#"{"memories":[{"evidence_index":0,"content":{"subject":"","value":1},"kind":"fact"}]}"#, &[0], None)
            .is_err()
    );
    assert!(contract.decode::<Property>("not json", &[0], None).is_err());
    assert!(
        contract
            .decode::<Property>(r#"{"memories":[]}"#, &[0], None)
            .expect("empty")
            .memories
            .is_empty()
    );
    let limits = MemoryLimits {
        max_memories_per_ingestion: 2,
        ..MemoryLimits::default()
    };
    assert_eq!(
        contract.profile(),
        ExtractionContract::new::<Property>(&limits)
            .expect("second")
            .profile()
    );
}

struct InvalidExtractor;
#[async_trait::async_trait]
impl MemoryExtractor<Property> for InvalidExtractor {
    fn revision(&self) -> &str {
        "invalid.fixture"
    }
    async fn extract(
        &self,
        _: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction<Property>, ProviderError> {
        let invalid = ExtractedMemory {
            evidence_index: 0,
            content: Property {
                subject: "".into(),
                value: 1,
            },
            kind: MemoryKind::Fact,
            entities: None,
            temporal: TemporalMetadata::default(),
            metadata: serde_json::json!({}),
        };
        let mut valid = invalid.clone();
        valid.content.subject = "water".into();
        Ok(evimora::Extraction {
            memories: vec![valid, invalid],
            summary: None,
        })
    }
}
struct CountingEmbedder(std::sync::Arc<std::sync::atomic::AtomicUsize>);
#[async_trait::async_trait]
impl EmbeddingProvider for CountingEmbedder {
    fn profile(&self) -> EmbeddingProfile {
        Embedder.profile()
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Embedder.embed(texts).await
    }
}

/// Typed providers cannot bypass schema validation by skipping the raw decoder.
#[tokio::test]
async fn invalid_typed_output_fails_before_embedding_and_publication() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store = Store::<i64, Property> {
        rows: Mutex::new(BTreeMap::new()),
        conflicts: false,
    };
    let manager = MemoryManager::builder(store)
        .memory_extractor(InvalidExtractor)
        .embedding_provider(CountingEmbedder(calls.clone()))
        .build()
        .await
        .unwrap();
    let error = manager
        .ingest(&Source {
            id: 1,
            json: "evidence".into(),
        })
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        MemoryManagerError::Content(ContentError::Validation { .. })
    ));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(manager.store().rows.lock().unwrap().is_empty());
}

/// JSON byte limits include quotes and UTF-8 bytes, independently of character-length schema limits.
#[test]
fn serialized_content_bytes_and_variants_are_checked() {
    let limits = MemoryLimits {
        max_memory_bytes: 8,
        ..Default::default()
    };
    let contract = ExtractionContract::new::<String>(&limits).unwrap();
    assert!(matches!(
        contract.decode::<String>(
            r#"{"memories":[{"evidence_index":0,"content":"éééé","kind":"fact"}]}"#,
            &[0],
            None
        ),
        Err(ContentError::SizeLimit)
    ));
    let book = ExtractionContract::new::<BookMemory>(&MemoryLimits::default()).unwrap();
    assert!(
        book.decode::<BookMemory>(
            r#"{"memories":[{"evidence_index":0,"content":{"type":"Unknown","value":{}},"kind":"fact"}]}"#, &[0], None)
        .is_err()
    );
    assert!(
        book.decode::<BookMemory>(
            r#"{"memories":[{"evidence_index":0,"content":{"type":"IsA","value":{"subject":"water"}},"kind":"fact"}]}"#, &[0], None)
        .is_err()
    );
}

struct Reranker;
#[async_trait::async_trait]
impl MemoryReranker<usize, BookMemory> for Reranker {
    async fn rerank(
        &self,
        request: RerankRequest<usize, BookMemory>,
    ) -> Result<Vec<RerankResult<usize>>, ProviderError> {
        assert!(matches!(
            request.candidates[0].content,
            BookMemory::IsA { .. }
        ));
        assert_eq!(request.candidates[0].text(), "Water is a compound.");
        Ok(vec![RerankResult {
            memory_id: 0,
            score: 1.0,
        }])
    }
}

/// Reranking restores the entire typed conflict component; context and recall preserve payload/provenance.
#[tokio::test]
async fn typed_conflicts_reranking_context_and_tracking() {
    let store = Store::<String, BookMemory> {
        rows: Mutex::new(BTreeMap::new()),
        conflicts: true,
    };
    let manager = MemoryManager::builder(store)
        .memory_extractor(Extractor)
        .embedding_provider(Embedder)
        .reranker(Reranker)
        .build()
        .await
        .unwrap();
    let scope = "page:7".to_string();
    let json = serde_json::json!({"memories":[
        {"evidence_index":0,"content":{"type":"IsA","value":{"subject":"Water","class":"compound"}},"kind":"fact"},
        {"evidence_index":0,"content":{"type":"Text","value":"The book calls water an element."},"kind":"fact"}
    ]})
    .to_string();
    manager
        .ingest(&Source {
            id: scope.clone(),
            json,
        })
        .await
        .unwrap();
    let mut request = SearchRequest::new("water").unwrap();
    request.limit = 1;
    request.rerank_candidate_limit = Some(2);
    let results = manager.search_with(&scope, request).await.unwrap();
    assert_eq!(results.len(), 2);
    assert_tracked_context(scope, results);
}

/// Verifies the tracking envelope and both default/custom context renderers retain typed claims.
fn assert_tracked_context(scope: String, results: Vec<SearchResult<usize, String, BookMemory>>) {
    let receipt = RecallReceipt::new(
        scope.clone(),
        results
            .iter()
            .enumerate()
            .map(|(rank, result)| RecallCandidate {
                memory_id: result.memory.id,
                rank: rank as u32 + 1,
            })
            .collect(),
    )
    .unwrap();
    let tracked = TrackedSearch { receipt, results };
    let wire = serde_json::to_string(&tracked).unwrap();
    let decoded: TrackedSearch<String, usize, String, BookMemory> =
        serde_json::from_str(&wire).unwrap();
    assert_eq!(decoded, tracked);
    let context = ContextAssembler::default()
        .assemble(&tracked.results, ContextOptions::default())
        .unwrap();
    assert_eq!(context.groups.len(), 1);
    assert!(context.groups[0].is_conflict());
    assert!(matches!(
        context.groups[0].claims()[0].memory.content,
        BookMemory::IsA { .. }
    ));
    assert_eq!(context.groups[0].claims()[0].memory.evidence_id, scope);
    let custom = ContextAssembler::default()
        .with_renderer(TypedRenderer)
        .assemble(&tracked.results, ContextOptions::default())
        .unwrap();
    assert!(custom.rendered.contains("compound"));
    assert!(custom.rendered.contains("page:7"));
}

struct TypedRenderer;
impl ContextRenderer<usize, String, BookMemory> for TypedRenderer {
    fn render_group(
        &self,
        group: &ContextGroup<usize, String, BookMemory>,
        _: &ContextOptions,
    ) -> Result<String, ContextError> {
        serde_json::to_string(group.claims())
            .map_err(|error| ContextError::Renderer(error.to_string()))
    }
    fn render_document(&self, groups: &[String]) -> Result<String, ContextError> {
        Ok(groups.join("\n"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
struct LargeRender(String);
impl MemoryContent for LargeRender {
    const REVISION: &'static str = "1";
    fn text(&self) -> Cow<'_, str> {
        self.0.repeat(100).into()
    }
}

/// A small schema-valid payload cannot bypass the independent rendered-document byte bound.
#[tokio::test]
async fn oversized_rendering_fails_before_embedding() {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store = Store::<i64, LargeRender> {
        rows: Mutex::new(BTreeMap::new()),
        conflicts: false,
    };
    let manager = MemoryManager::builder(store)
        .memory_extractor(Extractor)
        .embedding_provider(CountingEmbedder(calls.clone()))
        .limits(MemoryLimits {
            max_memory_bytes: 64,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let source = Source {
        id: 1,
        json: r#"{"memories":[{"evidence_index":0,"content":"abc","kind":"fact"}]}"#.into(),
    };
    assert!(matches!(
        manager.ingest(&source).await,
        Err(MemoryManagerError::Content(ContentError::SizeLimit))
    ));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(manager.store().rows.lock().unwrap().is_empty());
}

/// Batch/entity/alias limits live in the complete response schema, including local definitions.
#[test]
fn envelope_annotation_limits() {
    let limits = MemoryLimits {
        max_memories_per_ingestion: 1,
        max_entities_per_memory: 1,
        max_aliases_per_entity: 0,
        ..Default::default()
    };
    let contract = ExtractionContract::new::<BookMemory>(&limits).unwrap();
    let content = serde_json::json!({"type":"Text","value":"A claim"});
    let entity = serde_json::json!({"entity_key":"water","kind":"substance","canonical_name":"water","aliases":[]});
    let claim = serde_json::json!({"evidence_index":0,"content":content,"kind":"fact","entities":[entity.clone()]});
    assert!(
        contract
            .decode::<BookMemory>(
                &serde_json::json!({"memories":[claim.clone()]}).to_string(),
                &[0],
                None
            )
            .is_ok()
    );
    assert!(
        contract
            .decode::<BookMemory>(
                &serde_json::json!({"memories":[claim.clone(),claim.clone()]}).to_string(),
                &[0],
                None
            )
            .is_err()
    );
    let mut excessive = claim;
    excessive["entities"] = serde_json::json!([entity.clone(), entity]);
    assert!(
        contract
            .decode::<BookMemory>(
                &serde_json::json!({"memories":[excessive.clone()]}).to_string(),
                &[0],
                None
            )
            .is_err()
    );
    excessive["entities"] = serde_json::json!([{"entity_key":"water","kind":"substance","canonical_name":"water","aliases":["aqua"]}]);
    assert!(
        contract
            .decode::<BookMemory>(
                &serde_json::json!({"memories":[excessive]}).to_string(),
                &[0],
                None
            )
            .is_err()
    );
}

struct ChangingExtractor {
    calls: std::sync::atomic::AtomicUsize,
    empty_first: bool,
}
#[async_trait::async_trait]
impl MemoryExtractor<Property> for ChangingExtractor {
    fn revision(&self) -> &str {
        "changing.fixture"
    }
    async fn extract(
        &self,
        _: ExtractionRequest<'_>,
    ) -> Result<evimora::Extraction<Property>, ProviderError> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.empty_first && call == 0 {
            return Ok(evimora::Extraction {
                memories: vec![],
                summary: None,
            });
        }
        Ok(evimora::Extraction {
            memories: vec![ExtractedMemory {
                evidence_index: 0,
                content: Property {
                    subject: "water".into(),
                    value: call as i64,
                },
                kind: MemoryKind::Fact,
                entities: Some(vec![]),
                temporal: Default::default(),
                metadata: serde_json::json!({}),
            }],
            summary: None,
        })
    }
}

/// Typed publication preserves the first output, including empty completion, across changed provider retries.
#[tokio::test]
async fn typed_retry_and_empty_completion() {
    for empty_first in [false, true] {
        let store = Store::<i64, Property> {
            rows: Mutex::new(BTreeMap::new()),
            conflicts: false,
        };
        let extractor = ChangingExtractor {
            calls: std::sync::atomic::AtomicUsize::new(0),
            empty_first,
        };
        let manager = MemoryManager::builder(store)
            .memory_extractor(extractor)
            .embedding_provider(Embedder)
            .build()
            .await
            .unwrap();
        let source = Source {
            id: 42,
            json: "unchanged source".into(),
        };
        let first = manager.ingest(&source).await.unwrap().memory_ids;
        assert_eq!(manager.ingest(&source).await.unwrap().memory_ids, first);
        let results = manager.search(&42, "water").await.unwrap();
        assert_eq!(results.is_empty(), empty_first);
        if !empty_first {
            assert_eq!(results[0].memory.content.value, 0);
        }
        assert_eq!(manager.store().rows.lock().unwrap().len(), 1);
    }
}
