# Evimora API crash course

Evimora turns application-owned evidence into searchable, evidence-backed claims,
then assembles those claims into context for an LLM.

There is one manager API: `MemoryManager<S>`. Storage, native identifiers and
search partitions belong to your application. The optional PostgreSQL backend
is a store implementation, not a second manager.

The snippets show API usage with application-supplied stores, providers and
values. For a runnable, model-free example, see [the chat demo](../examples/chat.rs):

```sh
cargo run --example chat
```

That demo uses deterministic fixture providers, not an LLM or a semantic-quality
benchmark.

## 1. The main application API

```rust,ignore
use evimora::{MemoryLimits, MemoryManager};

let memory = MemoryManager::builder(store)
    .memory_extractor(extractor)      // required
    .embedding_provider(embedder)    // required
    .entity_extractor(entities)       // optional
    .reconciler(reconciler)           // optional
    .reranker(reranker)               // optional
    .limits(MemoryLimits::default())
    .build()
    .await?;

let result = memory.ingest(&evidence).await?;

memory.reconcile(&scope, &result.memory_ids).await?;

let results = memory.search(&scope, "What does Vivek prefer?").await?;
```

Building validates configuration and content/embedding compatibility and compiles
one reusable extraction validator. It does not run
migrations or start background workers.

## 2. The basic vocabulary

| Concept | Meaning |
| --- | --- |
| `Evidence` | Your source record, exposing content and observation time. |
| `ExtractedMemory` | A provider-produced claim, before persistence. |
| `Memory<Id, EvidenceId, Content = String>` | A persisted typed claim with native identity and provenance. |
| `Scope` | The application-defined partition to search or reconcile. |
| `SearchResult` | A memory plus relevance, support and conflict annotations. |

One evidence unit produces zero or more claims. Each claim belongs to one
evidence unit. Separate claims can corroborate the same logical fact.

Several evidence records can provide shared context:

> User: I'm moving next month.\
> Assistant: Which city?\
> User: Pune.

Together these support a moving plan with a destination. Supply the ordered
messages directly; the extracted claim names exactly one owning message:

```rust,ignore
let result = memory.ingest_many(&messages).summary(2048).await?;
// result.memory_ids: native committed IDs in source/position order.
// result.summary: optional caller-owned text describing the supplied evidence.
```

The owner can rely on essential context from other supplied messages. Its
`evidence_index` is a zero-based request index, mapped to a native evidence ID
by storage. It is not a universal ID and must not be persisted as provenance.
Deleting the owner removes its claims; deleting another contextual message
later does not. If every supporting message must be a deletion dependency,
the application can instead supply its own immutable aggregate evidence:

```rust,ignore
use chrono::{DateTime, Utc};
use evimora::Evidence;

impl Evidence for ChatSegment {
    fn content(&self) -> &str {
        &self.transcript
    }

    fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }
}
```

Preserve speaker identities and individual message timestamps in the transcript.
The application owns the segment identity, version and constituent-message
dependencies. Evimora does not create or track those segments automatically.

Claims carry authoritative `content`, kind, temporal information and metadata.
`claim.text()` derives retrieval text from content. `MemoryKind` includes
`Fact`, `Preference`, `Event`, `State`, `Plan` and `Relationship`.

Scope selects data; it is not a lease or an authorization grant. The caller and
store enforce access. Native identifiers can be strings, integers, UUIDs or
application-defined types satisfying the trait bounds; persistence does not
require converting them to a universal identifier format.

## 3. Providers: where intelligence comes from

| Trait | Responsibility |
| --- | --- |
| `MemoryExtractor<Content = String>` | Turn evidence into schema-validated claims. |
| `EmbeddingProvider` | Embed claim documents and search queries. |
| `EntityExtractor` | Fill omitted entity analysis and extract query entities. |
| `MemoryReconciler<Id, Content = String>` | Classify relationships between complete typed claims. |
| `MemoryReranker<Id, Content = String>` | Reorder complete typed candidates. |

An extractor receives an `ExtractionRequest`: a borrowed ordered `evidences`
slice (each with `content` and `observed_at`), eligible `extract_indices`,
`summary_max_bytes`, maximum claim count, and target claim size.
`request.schema()` projects these operation limits into the complete Draft
2020-12 response schema without recompiling the manager's immutable validator.
Send that schema and all context to the provider, then call
`request.decode::<Content>(&raw_json)` to validate before deserializing.
It returns `Extraction<Content> { memories, summary }`.
`ExtractedMemory<Content>` carries `evidence_index`, `content`, kind, temporal
metadata, entities and metadata. Only indices in `extract_indices` may own
new claims; other evidence remains context, with original indices unchanged.

Example wire output for a two-message exchange:

```json
{"memories":[{"evidence_index":1,"content":"The user's sister lives in Pune.","kind":"fact","entities":[]}],"summary":"The user said their sister lives in Pune."}
```

The optional summary is plain evidence-summary text, not a rendered list of
claims. With `.summary(max_bytes)`, it must be present, nonblank and within the
UTF-8 byte cap. Without that option it must be omitted or null. The caller owns
its persistence and use with Pravah's history preparer; Evimora has no Pravah
dependency and never embeds/indexes/stores this summary. No previous summary
is accepted or implicitly updated. The caller chooses its history window and
handles any rolling-summary policy itself.

Within an application's `HistoryPreparer::prepare`, after mapping a nonempty
completed prefix to the original evidence records:

```rust,ignore
let result = memory.ingest_many(&selected_messages).summary(2048).await?;
Ok(pravah::history::HistoryReplacement {
    evict_indices: (0..selected_entry_count).collect(),
    summary: result.summary,
})
```

History-entry indices and extraction evidence indices are separate coordinate
systems. The caller owns their mapping, preserves whole exchanges and leaves
Pravah's protected current exchange untouched. Evimora publication may commit
even if subsequent history replacement fails; retries reuse claim IDs but may
regenerate the summary. Both crates use `jsonschema = "0.49.9"` with default
features disabled; neither requires adding a runtime dependency on the other.

The manager independently validates typed output even if the provider skips
`decode`. Malformed JSON, schema violations, incompatible decoders, oversized
serialized payloads or oversized rendered documents fail the whole ingestion
before embedding/publication. There is no partial acceptance, text fallback,
silent normalization or implicit retry. HTTP/file schema resolution is disabled,
and external references are rejected before validator compilation.

Entity output has an explicit distinction:

- `entities: None`: entity analysis was omitted; fallback may run.
- `entities: Some(vec![])`: explicitly no entities; do not run fallback.

`EmbeddingProfile` identifies the model, revision, vector dimensions and document
format revision. The store validates compatibility with its existing embedding
space. The provider can distinguish document and query formatting through
`embed_documents()` and `embed_queries()`.

FastEmbed is available in the optional `evimora-fastembed` companion crate with
its `ort` feature. For API-based LLM access, implement `MemoryExtractor` with
your chosen client. Evimora does not bundle a local LLM runtime; embedding and
extraction providers remain independent.

Ordinary search does not run memory extraction or reconciliation. It may embed
the query and extract query entities; reranking runs only when requested.

## 4. Storage: your integration boundary

`MemoryStore` chooses six associated types. For example:

```rust,ignore
// Associated types inside an application's MemoryStore implementation:
type Content    = String; // Or an application-defined MemoryContent type.
type Evidence   = ChatSegment;
type Scope      = Uuid;
type EvidenceId = i64;
type MemoryId   = String;
type Error      = StoreError;
```

Its operations are:

| Method | Contract |
| --- | --- |
| `validate(embedding, content)` | Check both compatibility profiles without creating schema. |
| `load_ingestions(&evidences)` | Validate all source snapshots and scopes; return one `None` or `Some(ids)` per input. `Some([])` is completed. |
| `publish(&evidences, &prepared)` | Revalidate every source and atomically publish incomplete owners; return one ID vector per input, including existing claims. |
| `search()` | Execute scoped retrieval with the requested semantics. |

The manager passes operation-local values:

```rust,ignore
PreparedMemory { claim, text, embedding }
PreparedSearch { request, embedding }
```

`claim.content` is authoritative. `text` is the operation-local, derived document
that was actually embedded: persist it unchanged alongside the payload/vector.
Do not regenerate it at publication. The search embedding is absent when the
vector channel is disabled.

Your store owns indexes, provenance, source validity and publication idempotency.
It must reject obsolete or deleted source revisions, remember successful
zero-claim extraction, and return previously committed IDs on publication
retries even if repeated model output differs. Unsupported search semantics
must return an error rather than silently weaken a filter.

Single and batch entry points return the same lazy `Ingest<'_, S>` request.
Nothing happens until awaited. The resulting `Ingestion<Id>` contains
`memory_ids: Vec<Id>` and `summary: Option<String>`. All-complete requests
without a summary skip extraction and embeddings. With a summary requested,
all sources remain context but `extract_indices` is empty, so the provider
must return zero claims. Cached-only paths still validate source snapshots.

For mixed batches, only incomplete owners are eligible. Preserve the original
indices, filter extractor output per owner, then assign contiguous source-local
positions. Every source (including context-only) is revalidated in the same
atomic publication. First committed claims win per source even if later input
context or model output differs. This is deliberately not cross-context
re-extraction; source versioning/invalidation belongs to the application.
Two racing callers may still both pay provider costs; caller coordination can
avoid that. Claims are atomic within the store, but caller summary persistence
is a separate transaction and cannot be made atomic by Evimora.

The default ingestion limits are 64 evidence items, 128 KiB combined source
text and 64 total new claims. Empty, duplicate, mixed-scope, obsolete, deleted
or oversized inputs fail; no implicit splitting, fallback, truncation or retry.
PostgreSQL retains schema v4: this change adds no stored state or migrations.

See [the storage contracts](../src/storage/contracts.rs) for the exact bounds
and publication requirements.

## 5. Search controls

Simple search:

```rust,ignore
memory.search(&scope, "preferred seating").await?;
```

Controlled search:

```rust,ignore
use evimora::SearchRequest;

let request = SearchRequest::new("Where did Vivek live?")?
    .bitemporal(valid_at, known_at);

let results = memory.search_with(&scope, request).await?;
```

The main controls are:

| Method | Meaning |
| --- | --- |
| `current()` | Current knowledge view. |
| `as_of(time)` | Knowledge valid at a particular time. |
| `known_at(time)` | Exclude knowledge recorded after that time. |
| `bitemporal(valid_at, known_at)` | Combine valid time and recorded-knowledge time. |
| `between(start, end)` | Select a valid-time range. |
| `history()` | Expose immutable versions across valid time. |
| `rerank(candidate_limit)` | Explicitly invoke the configured reranker. |

Public request fields also control result limits, candidate limits,
lexical/vector/entity/temporal weights, stale inclusion, entity keys, reciprocal
rank fusion and minimum relevance. Stores must support or explicitly reject
the selected semantics.

Results retain the fusion score and, when reranked, a separate reranker score.
Conflict counterparts may make the returned result count exceed the ordinary
limit. The manager validates that returned conflict references are complete.

## 6. Reconciliation and deletion

```rust,ignore
memory.reconcile(&scope, &ids).await?;
```

This requires a configured reconciler and a `ReconciliationStore`. That trait
adds two operations:

1. `load_reconciliation()`: return the requested claims, bounded candidates and
   a consistent store-defined revision.
2. `publish_reconciliation()`: conditionally replace classifications against
   that revision and update derived retrieval visibility atomically.

The snapshot contains `group` and `revision`. Its `ReconciliationGroup` contains
`new_claims` and `candidates`, retaining native claim IDs. The provider borrows
the group and returns `ReconciliationDecision` values.

| Outcome | Meaning |
| --- | --- |
| `Independent` | No established relationship. |
| `Corroborates` | The claims support the same knowledge. |
| `Conflicts` | Preserve an unresolved disagreement. |
| `Supersedes { effective_at }` | The first claim replaces the second. |

Reconciliation changes relationships, not immutable content. The manager
validates group membership and decisions. Automatic corroboration requires equal
canonical serialized content, kind and temporal metadata. Equal rendering does
not establish equality; String comparisons preserve casing and whitespace.
Approximate equivalence belongs to the reconciler. An empty final decision set clears the
previous classifications owned by the selected claims. Revision conflicts
propagate to the caller without automatic retries.

Deletion is a separate lifecycle operation. The application/store invalidates
dependent claims, removes their influence, advances the relevant revision and
repairs retrieval visibility. It must not depend on an LLM call succeeding.
Surviving, independently supported claims remain eligible subject to their
other relationships and temporal constraints.

For a multi-message evidence segment, deletion or modification of a constituent
message invalidates that segment. Re-extraction from surviving messages may
produce a new evidence version. This deliberately trades simpler provenance
for coarser invalidation.

The generic storage trait has no source-deletion method. Integrate this into
your application's deletion path. In one database, source deletion and memory
cleanup should share a transaction. Across stores, use durable propagation and
ensure deleted-source memories cannot leak into retrieval while cleanup lags.

## 7. Context assembly

```rust,ignore
use evimora::context::{ContextAssembler, ContextOptions};

let context = ContextAssembler::compact()
    .assemble(&results, ContextOptions::default())?;

let prompt_text = context.rendered;
let selected_ids = context.selected_memory_ids;
```

Assembly is deterministic: no provider calls or database access. It retains
whole claims and treats each unresolved conflict group as an atomic unit.

`ContextOptions` controls:

- Character or token budget and maximum claims.
- Inclusion or omission of complete conflict groups.
- Provenance fields, metadata selection and temporal annotations.

Token budgets require a `TokenCounter` supplied through `with_token_counter()`.
Custom formatting uses `ContextRenderer` and `with_renderer()`.

`ContextAssembler<Id, EvidenceId, Content = String>` infers the content type from
results. `ContextRenderer<Id, EvidenceId, Content>` receives complete typed
claims through `group.claims()`; the compact renderer uses derived `text()`.

`AssembledContext` also exposes selected groups, omitted IDs, omission reasons
and size measurements. Native claim IDs remain native in the selected and
omitted ID lists.

## 8. Recall telemetry

Recall telemetry observes how retrieved memories were used:

| API | Purpose |
| --- | --- |
| `RecallReceipt` | Identify a retrieval and its ordered candidates. |
| `RecallBatch::retrieved()` | Create sampled retrieval observations. |
| `accepted()` | Report explicitly selected memories. |
| `used()` | Report memories actually consumed by the application. |
| `dismissed()` | Report explicitly rejected memories. |
| `corrected()` | Link an outcome to separately accepted correction evidence. |
| `events()` | Borrow events for an application-owned telemetry sink. |

Telemetry does not automatically change memory truth or ranking. A correction
report is not an evidence-ingestion or reconciliation operation.

The manager returns search results directly; receipt construction is separate.
Both scope and claim identity remain native:

```rust,ignore
use evimora::{RecallBatch, RecallCandidate, RecallReceipt};

let candidates = results.iter().enumerate().map(|(index, result)| {
    RecallCandidate { memory_id: result.memory.id.clone(), rank: (index + 1) as u32 }
}).collect();
let receipt = RecallReceipt::new(scope.clone(), candidates)?;
let used: RecallBatch<Scope, MemoryId, EvidenceId> =
    RecallBatch::used(&receipt, context.selected_memory_ids)?;
your_sink.record(used.events()).await?;
```

The three batch type parameters are your application's actual types, not UUID
defaults. `scope()` and `recall_id()` expose the batch's native partition and
retrieval identity for a custom sink.

`TrackedSearch<Scope, Id, EvidenceId, Content = String>` carries typed results
and an ordinary ID-only receipt. Content does not add type parameters to recall
receipts, batches or events.

## 9. Optional PostgreSQL backend

The default core does not depend on PostgreSQL, SQLx, Mool or Tokio at runtime.

With the `postgres` feature:

- `PostgresStore::new(pool, profile)` configures the ready-made storage adapter.
- `accept()` accepts immutable evidence into this backend's evidence table.
- `get()` loads a previously accepted source by scoped application key.
- `mark_stale()` invalidates evidence and its derived claims.
- `delete()` removes evidence and repairs its effects on surviving memories.
- `refresh_projection()` explicitly rebuilds pending retrieval state within a bound.
- `memory_schema(profile)` contributes schema through Mool's
  `schema().extend(...)`; migration execution belongs to the application.

Custom stores do not inherit these tables or this backend's UUID choices.

With `recall-postgres`, `RecallStore` and `RecallRecorder` provide explicit event
recording, aggregation, pruning and statistics rebuilding. Register their
optional tables through `memory_recall_schema()`.

PostgreSQL uses a native `(String, String)` scope and backend UUID identifiers.
`StoredEvidence`, `EvidenceSubmission`, `MemoryId`, `EvidenceId` and
`EntityId` live under `evimora::postgres`. Borrow the configured store via
`memory.store()` for its explicit source and maintenance operations.

Publication uses short transactions, source validation and a durable
`processed_at` completion marker, including zero-claim extraction. There are
no provider-time leases, attempt counters or pending-extraction jobs. The caller
owns coordination and retries. Reconciliation retains its optimistic scope
revision check and atomic visibility repair.

The PostgreSQL schema contract is version 4. `MemoryProfile::new(...)` selects
String content; `.content::<T>()?` selects a structured profile. Pair it with
`PostgresStore::<T>::new(pool, profile)`. One content contract applies to the
backend schema; use an enum for multiple variants. The singleton profile stores
schema identity, content revision and schema fingerprint. Reads deserialize
authoritative JSONB, never fall back to indexed text.

Existing v3 schemas need an [application-reviewed conversion](postgres-v4.md)
or recreation. Building a manager never upgrades them automatically.

## 10. Errors and evaluation

`MemoryManagerError<StoreError>` distinguishes invalid configuration, invalid
input/output contracts, content/schema failures (`ContentError`), value-validation errors, provider failures and native
store failures. It also reports explicitly requested but unconfigured
reconciliation or reranking. `ProviderError` carries a sanitized code, message
and retryability hint; the caller decides whether to retry.

The `evaluation` module aggregates supplied measurements:

- `MemoryEvaluationReport::from_observations()` summarizes extraction,
  relationships, retrieval, temporal correctness, cost and latency.
- `ContextEvaluationReport::from_observations()` summarizes context selection,
  conflict/provenance preservation, budgets and recall telemetry measurements.

The separate [evaluation package](../evaluations/memory/Cargo.toml) provides
dataset adapters and LoCoMo, LongMemEval, BEAM and HNSW tooling. It is not part
of ordinary application execution. A fixture run or deterministic provider
does not establish semantic extraction quality.

## 11. Structured and graph-shaped memories

Implement `MemoryContent` for a Rust type deriving `Clone`, `Serialize`,
`Deserialize` and Schemars 1.2 `JsonSchema`:

```rust,ignore
impl MemoryContent for BookMemory {
    const REVISION: &'static str = "book-memory.v1";
    fn text(&self) -> Cow<'_, str> { /* deterministic, independently clear text */ }
}
```

The [complete book vocabulary](../examples/book/vocabulary.rs) demonstrates a
tagged enum containing `Text(String)`, `IsA`, `PartOf` and qualified `Causes`.
These are application types, not built-in ontology variants. `ExtractedEntity`
annotations remain separate. For a struct-only application, no enum is needed.

`ContentProfile { schema_id, revision, schema_hash }` derives from the Rust
type's Schemars identity, declared revision and canonical content schema. It
excludes per-operation limits. Bump the revision when semantics or rendering
changes and explicitly rebuild affected projections before accepting the new
profile. Never silently stamp a new identity over old payloads.

Knowledge predicates live inside content. `corroborates`, `conflicts` and
`supersedes` still connect claims, not domain entities. The book demo exports
domain edges with claim/page provenance and preserves causal qualifiers.
Mention labels are unresolved strings, not canonical entity IDs. This phase
does not add graph storage, traversal, automatic entity resolution, runtime
schemas, or typed-field query filters.

```sh
cargo run --example book
cargo bench --bench typed_content
```

The example uses canned schema-valid output and constant vectors. The benchmark
separates schema construction, validation, decoding, rendering and fresh-store
ingestion. Neither measures LLM quality or production database throughput.

## The API to remember

```rust,ignore
let ingestion = memory.ingest(&evidence).await?;
// Or: memory.ingest_many(&messages).summary(2048).await?;
memory.reconcile(&scope, &ingestion.memory_ids).await?;
let results = memory.search(&scope, query).await?;
assembler.assemble(&results, options)?;
```

Applications own source records, scope authorization, scheduling and retention.
Stores own persistence and atomic correctness. Evimora coordinates providers,
validates their outputs and assembles retrieved memory into usable context.
