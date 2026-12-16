# Vector stores

`VectorStore` is the interface to a vector database: `upsert`,
`delete_document` and `search`. It is always available. Each implementation is
behind a feature of its own, so you only compile the one you use:

| Store | Feature |
|---|---|
| `QdrantStore` | `qdrant` |
| Postgres with pgvector | planned |

## Storing from a pipeline

`upsert_into` turns a store into the last stage of a pipeline. It is a
`try_map_ref` stage named `"store"`, so it takes
[retries, rate limits](pipelines.md#try_map--retry) and `concurrency_stage`:

```rust,ignore
let pipeline = embedded_batches // Vec<EmbeddedChunk>
    .pipe(upsert_into(store.clone()).with_retry(retry));
```

Storing the same chunk again replaces it, so retries and repeated runs do not
create duplicates.

## Replacing documents

A chunk whose text changed gets a new id, and nothing removes the old one. Delete
what is stored for a document before ingesting its new version, for example
right after loading it:

```rust,ignore
let load = TryMapPipe::new("load", move |path: PathBuf| {
    let store = store.clone();
    async move {
        let document = Document::from_file(path).await?;
        store.delete_document(&document.id).await?;
        Ok(document)
    }
});
```

Until its new chunks are stored, searches do not find the document. If the
pipeline stops in between, ingest it again. Incremental ingestion, planned for
v0.5, will remove this gap.

## Qdrant

```toml
ragpipe = { git = "https://github.com/mfcastellani/ragpipe", features = ["qdrant"] }
```

```rust,no_run
use ragpipe::pipeline::retry::RetryPolicy;
use ragpipe::store::qdrant::{self, QdrantStore};
use ragpipe::store::{VectorStore, upsert_into};

async fn example(query: Vec<f32>) -> ragpipe::error::Result<()> {
    // The gRPC port, 6334, and not the REST one.
    let store = QdrantStore::connect("http://localhost:6334", "docs")?;
    // Creates the collection if needed, with cosine similarity.
    store.ensure_collection(1536).await?;

    let _sink = upsert_into(store.clone()).with_retry(
        RetryPolicy::new(5)
            .retry_if(qdrant::is_transient)
            .retry_after(qdrant::retry_after),
    );

    for hit in store.search(&query, 5).await? {
        println!("{:.3} {}", hit.score, hit.chunk.text);
    }
    Ok(())
}
```

- **Options:** for an API key or a timeout, build the client and pass it to
  `QdrantStore::new(client, "docs")`.
- **Filters:** `search_filtered` takes a Qdrant `Filter`. Document metadata is
  under `metadata`, as in `metadata.lang`.
- **Everything else:** `store.client()` is the official client, re-exported as
  `store::qdrant::qdrant_client`. Turn its results into chunks with
  `store::qdrant::scored_chunk`.
- **Batch size:** each batch is one request and must finish within the client's
  timeout, 5 seconds by default. Use a `Batcher` to keep batches moderate.

[`examples/qdrant.rs`](../examples/qdrant.rs) ingests Markdown files and searches
them.

## Other databases

Implement `VectorStore` in your crate:

```rust
use async_trait::async_trait;
use ragpipe::document::EmbeddedChunk;
use ragpipe::error::Result;
use ragpipe::store::{ScoredChunk, VectorStore};

struct MyStore;

#[async_trait]
impl VectorStore for MyStore {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        todo!("insert, or replace by chunk.id")
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        todo!()
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        todo!("best first")
    }
}
```

Wrap your driver's errors with `Error::external`, so that `retry_if` can inspect
them.
