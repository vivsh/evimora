# PostgreSQL v4: application-reviewed conversion

Evimora does not run this conversion. Back up the database, stop writers, review
the generated v4 Mool schema plan, and test the complete procedure on a restored
copy. Existing v3 data is text-only; it cannot be relabelled as an arbitrary Rust
struct or enum without explicit application conversion or re-extraction.

## Text-only v3 data

Keep existing claim/evidence IDs, positions and source completion. The basic
payload conversion is a JSON **string**, not an object or a parse of the text:

```sql
ALTER TABLE evimora_memories ADD COLUMN content JSONB;
UPDATE evimora_memories SET content = to_jsonb(text);
ALTER TABLE evimora_memories ALTER COLUMN content SET NOT NULL;
```

These statements are only the payload portion, not a complete migration.
Also review and apply:

1. Add `content_schema_id TEXT NOT NULL`, `content_revision TEXT NOT NULL`, and
   `content_schema_hash TEXT NOT NULL` to `evimora_profile`. Populate the exact
   values from `ContentProfile::of::<String>()?`, encoding its 32 hash bytes as
   64 lowercase hexadecimal characters, not a hand-invented fingerprint.
2. Recompute each claim's `content_hash` as SHA-256 of canonical serialized JSON
   content. Object keys are recursively sorted; array order, casing and
   whitespace remain significant. For String, hash its serialized JSON string
   bytes, including quoting/escaping—not its old normalized prose hash.
3. Verify `text` still equals the String payload and vectors still correspond
   to that exact text and the existing embedding profile. No vector/index shape
   changes are required merely to add JSONB. Rendering or embedding changes do
   require explicit re-embedding and projection rebuilds.
4. Review old corroboration relations: earlier exact matching folded whitespace.
   Reclassify/rebuild affected relations and visibility under the new canonical
   payload rule. Do not assume all old automatic relations remain valid.
5. Apply the v4 singleton profile and appropriate extractor/reconciler revisions
   only after data and projections are ready. Keep the migration and profile
   switch atomic, or keep all consumers offline until the reviewed steps finish.
6. Verify JSONB round trips, completion/idempotency, stale/deleted sources,
   cascades, reconciliation revision fencing, and HNSW/GIN index plans before
   restarting consumers. Backups—not a text fallback—provide rollback.

`memory_schema(profile)` declares the desired schema and managed profile through
`mool::schema().extend(...)`. It does not encode this data transformation or
authorize accepting migration risks automatically.

## Structured content

```rust,ignore
let profile = MemoryProfile::new(
    model, embedding_revision, dimensions, document_revision,
    extractor_revision, reconciler_revision,
).content::<BookMemory>()?;
let store = PostgresStore::<BookMemory>::new(pool, profile);
```

One backend schema has one content profile. A tagged enum can represent several
claim variants. Switching from String to an enum requires a reviewed conversion
(for example, wrapping old strings in its `Text` variant), regenerated content
hashes, and revalidation. Re-embedding is necessary whenever derived documents
change. Merely changing the profile never converts stored data.
