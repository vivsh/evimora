# Evimora

Evidence-backed, temporal memory for Rust applications. Evimora extracts claims
from application-owned evidence, coordinates embeddings and reconciliation,
and assembles retrieved claims into bounded model context.

Read the [API crash course](docs/api-crash-course.md) for the complete tour.
Run the [chat example](examples/chat.rs) for an in-memory integration with mixed
native keys and no PostgreSQL dependency:

```sh
cargo run --example chat
```

Its deterministic providers demonstrate integration, not semantic model quality.

## Installation

```toml
[dependencies]
evimora = { path = "../evimora" }
```

The default feature set is empty. Enable `postgres` for the bundled pgvector
store, or `recall-postgres` for that store plus optional recall telemetry.
Custom stores require no PostgreSQL, SQLx, Mool or Tokio runtime dependency.

## One application API

```rust,ignore
use evimora::MemoryManager;

let memory = MemoryManager::builder(store)
    .memory_extractor(extractor)
    .embedding_provider(embedder)
    .reconciler(reconciler) // optional; required only for reconcile()
    .build()
    .await?;

let ids = memory.ingest(&evidence).await?;
memory.reconcile(&scope, &ids).await?;
let results = memory.search(&scope, "preferred seating").await?;
```

The builder also accepts optional entity extraction, reranking and operation
limits. It compiles a reusable content-schema validator and checks content and embedding compatibility; it never creates
tables, starts workers or acquires processing leases.

## Application-owned storage

Implement `Evidence` on your original source record: borrow content through
`content()` and supply `observed_at()`. Implement `MemoryStore` with your own
`Content`, `Evidence`, `Scope`, `EvidenceId`, `MemoryId` and `Error` associated types.
Use `type Content = String` for ordinary text memories. The store validates both profiles, publishes complete claim batches
and searches with the requested semantics.

Strings, integers, UUIDs and custom identifiers remain native. No UUID defaults,
universal string-key conversion or evidence-table requirement is imposed.
`Memory<Id, EvidenceId, Content = String>` contains claim identity, provenance, position, authoritative content,
kind, temporal metadata, application metadata and staleness. Search results add
scores, support counts and conflict IDs, not backend scope or index fields.

Stores own atomic publication, source validity, idempotency and completion,
including empty extraction. Calling `ingest()` again may repeat provider work;
publication retries return the previously committed IDs. The application owns
job scheduling, authorization, leases, retention and retries. A scope is a data
selection partition, not a lease or an authorization grant.

Each claim has one evidence unit. That unit can be an immutable conversation
segment containing multiple messages. The caller tracks its constituent
messages and invalidates the segment when any required source changes.

## First-class typed content

`String` remains the default. Structured applications implement `MemoryContent`
on their own Rust structs or enums (`serde` derives and Schemars 1.2 `JsonSchema`):

```rust
use std::borrow::Cow;
use evimora::MemoryContent;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
struct Preference { subject: String, choice: String }

impl MemoryContent for Preference {
    const REVISION: &'static str = "preference.v1";
    fn text(&self) -> Cow<'_, str> {
        Cow::Owned(format!("{} prefers {}.", self.subject, self.choice))
    }
}
```

Set `MemoryStore::Content = Preference`; the same `MemoryManager<S>` infers
typed extraction, reconciliation, results, reranking and context. The payload
is authoritative. `memory.text()` derives its default searchable representation.
Bump `REVISION` whenever content semantics or rendering changes.

Extractors receive a borrowed `request.contract`, including the complete Draft
2020-12 response schema, and use `request.decode::<Preference>(&raw_json)?`.
The manager independently validates typed provider output before embedding or
publication. Invalid batches fail completely, without fallback or implicit retry.
Schemas originate from Rust types; external schema references are rejected.

For mixed prose and graph-shaped claims, use a tagged Rust enum. Run the
[book example](examples/book.rs) to see payloads, provenance and application-side
edge export:

```sh
cargo run --example book
cargo bench --bench typed_content
```

Both use deterministic fixtures and constant vectors, not LLM extraction or
semantic embeddings. Graph mention labels remain unresolved: Evimora adds no
entity resolution, traversal, universal ontology or graph database.

## Explicit reconciliation and retrieval

`ReconciliationStore` loads an operation-local snapshot of the selected new
claims, bounded candidates and a native revision. Reconciliation classifies
corroboration, conflict, supersession or independence, then conditionally
replaces the selected claims' classifications atomically. Revision conflicts
are returned to the caller without automatic retry.

Automatic corroboration requires identical canonical serialized content, kind
and temporal metadata. Identical rendered text is insufficient. String content
uses exact equality, including casing and whitespace; approximate matching
belongs to the configured reconciler.

`search_with(&scope, request)` controls current/history, valid time, recorded
knowledge time, entity filters, channel weights and explicit reranking.
Stores must reject unsupported semantics. Complete unresolved conflict groups
can exceed the ordinary result limit.

Deletion belongs in the application's source lifecycle. Invalidate dependent
claims and repair their relationships and visibility atomically where possible;
do not depend on an LLM call to remove deleted evidence from retrieval.

## Context and recall

```rust,ignore
use evimora::context::{ContextAssembler, ContextOptions};

let context = ContextAssembler::compact()
    .assemble(&results, ContextOptions::default())?;
```

Context assembly preserves whole claims and conflict groups within a character
or tokenizer-backed budget. It renders native evidence IDs for provenance.
Custom renderers and token counters are optional.

Recall is separate from search: create `RecallReceipt<Scope, Id>` from ranked
candidates, then `RecallBatch<Scope, Id, EvidenceId>` for retrieved, accepted,
used, dismissed or corrected outcomes. Send its borrowed events to your sink.
Telemetry does not itself modify claims or ranking.

## Optional PostgreSQL store

```rust,ignore
use evimora::postgres::{EvidenceSubmission, PostgresStore, memory_schema};

let schema = mool::schema().extend(memory_schema(profile.clone())).build()?;
// Apply schema through your application's reviewed migration workflow.
let store = PostgresStore::new(pool, profile);
let evidence = store.accept(
    &("user-42".to_owned(), "companion".to_owned()),
    EvidenceSubmission::new("profile:42:v1", "The user prefers aisle seats.")?,
).await?;
// Supply this store to MemoryManager::builder(store), then ingest(&evidence).
```

`memory_schema` declares tables, the vector extension, constraints, the profile
and specialized indexes. PostgreSQL uses a `(String, String)` scope and
backend-specific UUIDs. Its records and IDs live under `evimora::postgres`.

Use `memory.store()` to borrow its explicit `accept`, `get`, `mark_stale`,
`delete` and bounded `refresh_projection` operations. Publication uses short
atomic transactions, not provider-time locks. The completion marker and scope
revision protect idempotency and reconciliation correctness.

The schema contract is version 4. `content JSONB` is authoritative; indexed
`text` and vectors are derived projections. One content profile applies to each
backend schema. For structured configurations use `profile.content::<T>()?`
and `PostgresStore::<T>::new(pool, profile)`.
Existing schemas require an [application-reviewed conversion](docs/postgres-v4.md)
or recreation. No compatibility workflow or automatic upgrade exists.
The only manager is `evimora::MemoryManager<S>`.

With `recall-postgres`, add `memory_recall_schema()` and use `RecallStore`
for explicit event recording, aggregation, pruning and statistics rebuilding.
See the [PostgreSQL example](examples/postgres.rs).

## Optional local embeddings

The unpublished `evimora-fastembed` companion crate keeps ONNX runtime
dependencies out of Evimora's empty default feature set. Its opt-in `ort`
feature supplies quantized BGE-small-en-v1.5 document and query embeddings.

For LLM access, applications implement `MemoryExtractor` using their chosen API
client. Evimora does not bundle a local LLM runtime or model downloader.

```text
cargo run --release -p evimora-fastembed --features ort --example embedding_throughput
```

## Evaluate

The unpublished `evaluations/memory` package provides checksum-pinned LoCoMo,
LongMemEval, and BEAM adapters plus deterministic retrieval, HNSW, and recall
telemetry runners. Downloaded data and generated reports are ignored by Git.

```text
evaluations/memory/scripts/fetch-datasets.sh evaluations/memory/data
evaluations/memory/scripts/run-all.sh evaluations/memory/results 17
scripts/test-postgres-matrix.sh
```

The built-in dataset baseline uses deterministic local chunking and feature
hashing. It is an integration and evidence-retrieval measurement, not official
answer-model accuracy.
