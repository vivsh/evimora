# Evimora memory evaluations

This isolated package normalizes official LoCoMo and cleaned LongMemEval v1 data, runs the histories through an application-configured `MemoryManager`, scores evidence retrieval, and compares scoped pgvector HNSW results with a forced exact scan. It does not choose an LLM, prompt, embedding model, or answer judge for you.

## Fetch and normalize

Dataset files are downloaded from pinned upstream revisions, verified by SHA-256, and kept under the ignored `data/` directory.

```bash
cd evaluations/memory
scripts/fetch-datasets.sh data

cargo run -- normalize \
  --dataset locomo \
  --granularity session \
  --input data/locomo10.json \
  --output results/locomo-session.json

cargo run -- normalize \
  --dataset longmemeval \
  --granularity session \
  --input data/longmemeval_s_cleaned.json \
  --output results/longmemeval-session.json
```

Use `--granularity turn` to measure the impact of application chunking separately. Dataset timestamps do not include timezones, so normalization interprets them as UTC and records that decision in the typed contract.

## Run Evimora retrieval

Construct providers and `MemoryManager` exactly as in the application, then pass the normalized dataset to the library runner:

```rust,no_run
# async fn run(
#     manager: evimora::MemoryManager<evimora::postgres::PostgresStore>,
#     dataset: evimora_eval::EvaluationDataset,
# ) -> Result<(), evimora_eval::EvaluationError> {
use evimora_eval::EvaluationRunner;

let runner = EvaluationRunner::builder(manager)
    .system_label("extractor=x; embedder=y; prompts=git-sha")
    .search_limits(10, 50)
    .group_concurrency(4)
    .build()?;

let run = runner.run(&dataset).await?;
let score = evimora_eval::score_retrieval(&run.observations);
# let _ = score;
# Ok(())
# }
```

The runner creates a unique `(user_key, agent_key)` scope per benchmark history and run. Evidence inside a history is submitted in source order. Call `.reconcile(true)` to measure reconciliation explicitly.

`score_retrieval` reports evidence recall, hit rate, and MRR overall and by upstream category. LongMemEval abstention items are reported but excluded from retrieval recall because they have no ground-truth evidence location. Full benchmark answer accuracy still requires a separately documented answer model and the benchmark's official judge.

## Replay evidence changes

Use a disposable PostgreSQL database with pgvector installed and a role that can create schemas. Run these commands from `evaluations/memory`:

```sh
cargo run --release --locked -- replay \
  --database-url "$DATABASE_URL" --output results/replay.json
```

Replay searches at each question's position in the evidence sequence, including after stale transitions and deletions. The built-in cases compare default retrieval with an explicit current-time reference for ordinary queries. The report captures ranked and rendered evidence keys, recall, first relevant rank, forbidden context, and answerless cases. Use `--fixture` for a JSON array of `ReplayStep` values. Set an explicit timeline in fixture requests for date-sensitive comparisons.

For a local semantic embedding run, add `--features fastembed` to Cargo and pass `--fastembed-cache /path/to/cache` to the evaluator. The fixture extractor and reconciler remain deterministic so embedding comparisons use the same claims and relations.

## Measure concurrent retrieval

Use `load` to seed isolated scopes and offer traffic at fixed rates through the public manager, store, and context assembler. Fixture setup happens before measuring. For example, save this in `fixture.json`:

```json
{
  "seed": 420,
  "scope_bands": [
    {"scopes": 18, "claims_per_scope": 384},
    {"scopes": 2, "claims_per_scope": 2048}
  ],
  "hot_scope_percent": 50
}
```

Save the schedule in `load.json`:

```json
{
  "request_deadline_ms": 500,
  "max_in_flight": 256,
  "pool_connections": 16,
  "phases": [
    {"name": "warmup", "seconds": 3, "searches_per_second": 100},
    {"name": "mixed", "seconds": 8, "searches_per_second": 500,
     "ingestion_batches_per_second": 5, "reconciliations_per_second": 2,
     "invalidations_per_second": 1},
    {"name": "headroom", "seconds": 8, "searches_per_second": 1000}
  ]
}
```

```sh
cargo run --release --locked -- load \
  --database-url "$DATABASE_URL" --fixture fixture.json --run load.json \
  --output results/load.json
```

Compare offered and completed work, errors, revision conflicts, generator rejections, and deadlines. The report includes schedule-to-completion latency, admission delay, manager search and assembly times, and per-second in-flight peaks. Latency percentiles round up to their histogram bucket. Read reports group current, historical and relation-heavy traffic by query class and give additional breakdowns for hot scopes and scope sizes. Set `hot_scope_percent` to zero for uniform traffic. The same `--fastembed-cache` option can be used for load runs.

Each invocation uses one worker process and one configured pool. Record hardware and process limits with results, and use a disposable database for scale runs. Treat in-flight rejections and missed deadlines as capacity failures when comparing offered rates.

The [reference fixture](fixtures/reference-load.json) and [reference schedule](fixtures/reference-run.json) exercise 10,000 scopes, 9.1 million claims, sustained and burst traffic, recovery, and a mixed soak. The schedule takes about three hours after seeding the database. Use a dedicated benchmark machine and record the topology. A phase can override the request deadline with its own `deadline_ms`.

## Compare exact and HNSW recall

Create a JSON array of `HnswQuery` values using the same embedding provider as the database profile:

```json
[
  {
    "query_id": "question-1",
    "user_key": "eval-user",
    "agent_key": "eval-agent",
    "embedding": [0.1, 0.2, 0.3]
  }
]
```

Then run:

```bash
cargo run -- hnsw \
  --database-url "$DATABASE_URL" \
  --queries results/hnsw-queries.json \
  --output results/hnsw-ef40.json \
  --k 10 \
  --ef-search 40 \
  --max-scan-tuples 20000 \
  --warmups 1 \
  --repetitions 3
```

The comparator uses identical scoped/current filters. Exact search breaks distance ties by ID before the cutoff. ANN admits its K candidates in distance order, then breaks ties within that set by ID. Equal-distance candidates at the cutoff can differ. The comparator disables index scans for exact search, disables sequential scans for ANN, enables strict iterative HNSW scans, and requires the ANN plan to select `evimora_memories_current_embedding_idx`. Run several `ef_search` values and preserve each JSON artifact. Report statement latency and end-to-end retrieval latency separately.

Run the live comparator contract on the supported PostgreSQL images through the shared database harness:

```bash
cd evaluations/memory
scripts/test-postgres-matrix.sh
```

Pass explicit versions, for example `scripts/test-postgres-matrix.sh 16 17`, to run a subset. The live test requires the script's destructive-fixture opt-in and is otherwise skipped, preventing accidental table replacement on an arbitrary database.

## Reproducibility rules

- Never edit or commit downloaded datasets.
- Keep provider, prompt, model, dimension, and code revisions in `system_label` and experiment notes.
- Compare session and turn evidence as separate runs.
- Use a fresh evaluation scope or database for every run.
- Report dataset variant, checksum, top-K, candidate bounds, reconciliation mode, HNSW settings, hardware, PostgreSQL/pgvector versions, and error bars.
- Do not claim official LoCoMo or LongMemEval answer quality from retrieval-only scores.
