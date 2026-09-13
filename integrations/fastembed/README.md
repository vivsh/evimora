# Evimora FastEmbed

This unpublished companion crate provides an opt-in, local implementation of
Evimora's `EmbeddingProvider`. It does not change the core crate's empty default
feature set.

```toml
evimora-fastembed = { path = "integrations/fastembed", features = ["ort"] }
```

```rust,no_run
# #[cfg(feature = "ort")]
# mod enabled {
use evimora_fastembed::FastEmbedProvider;

# async fn example() -> Result<(), evimora_fastembed::FastEmbedError> {
let embeddings = FastEmbedProvider::builder().build().await?;
// evimora::MemoryManager::builder(store).embedding_provider(embeddings)
# Ok(())
# }
# }
# fn main() {}
```

After opt-in, the default is quantized `BAAI/bge-small-en-v1.5`: 384 dimensions,
`passage: ` document formatting, and `query: ` query formatting. Model download
occurs during `build`. Synchronous ONNX execution is moved onto a blocking worker
and one session serializes callers to bound memory use.

Run the release-mode local throughput fixture with:

```text
cargo run --release -p evimora-fastembed --features ort --example embedding_throughput
```
