# Vector stores

`VectorStore` is the interface to a vector database: it stores, updates, deletes,
lists and searches chunks. It is always available. Each implementation is
behind a feature of its own, so you only compile the one you use:

| Store | Feature |
|---|---|
| `QdrantStore` | `qdrant` |
| `PgVectorStore` | `pgvector` |

## Storing from a pipeline

`upsert_into` turns a store into the last stage of a pipeline. It is
named `"store"` and, like a `try_map_ref` stage, takes
[retries, rate limits](pipelines.md#try_map--retry) and `concurrency_stage`:

```rust,ignore
let pipeline = embedded_batches // Vec<EmbeddedChunk>
    .pipe(upsert_into(store.clone()).with_retry(retry));
```

Storing the same chunk again replaces it, so retries and repeated runs do not
create duplicates.

## Replacing documents

A chunk whose text changed gets a new id, so `upsert_into` leaves the old one next
to it. To replace documents, and to skip those that did not change, use
[`Incremental`](incremental.md) instead.

## Qdrant

```toml
ragpipe = { version = "0.5", features = ["qdrant"] }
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

## Postgres with pgvector

```toml
ragpipe = { version = "0.5", features = ["pgvector"] }
```

The server needs the [pgvector](https://github.com/pgvector/pgvector) extension,
version 0.8 or newer.

```rust,no_run
use ragpipe::pipeline::retry::RetryPolicy;
use ragpipe::store::pgvector::{self, PgVectorStore};
use ragpipe::store::{VectorStore, upsert_into};

async fn example(query: Vec<f32>) -> ragpipe::error::Result<()> {
    let store = PgVectorStore::connect("postgres://user:password@localhost/app", "chunks")?;
    // Creates the extension, the table and its indexes if needed.
    store.ensure_table(1536).await?;

    let _sink = upsert_into(store.clone())
        .with_retry(RetryPolicy::new(5).retry_if(pgvector::is_transient));

    for hit in store.search(&query, 5).await? {
        println!("{:.3} {}", hit.score, hit.chunk.text);
    }
    Ok(())
}
```

- **Your own pool:** `PgVectorStore::new(pool, "chunks")` takes an `sqlx`
  `PgPool`, such as the one your application already has. The client is
  re-exported as `store::pgvector::sqlx`.
- **Your own migrations:** the columns and indexes are in the documentation of
  `ensure_table`. Create them yourself and skip that call. Creating the
  extension may need privileges that your application does not have.
- **Filters:** `search_filtered(&query, 5, &json!({"lang": "pt"}))` keeps chunks
  whose metadata contains those values. For anything else, query the table.
- **Approximate results:** the HNSW index may miss a few of the nearest chunks.
- **Large vectors:** above 2,000 dimensions the index uses half precision. Above
  4,000 pgvector has no index, and each search reads the whole table.
- **NUL characters:** Postgres does not accept `\0` in text. Remove it when
  loading, as some PDF extractors produce it.

[`examples/pgvector.rs`](../examples/pgvector.rs) ingests Markdown files, searches
them and queries the table with SQL.

## Other databases

Implement `VectorStore` in your crate:

```rust
use async_trait::async_trait;
use ragpipe::document::{Chunk, ChunkId, EmbeddedChunk};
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

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        todo!()
    }

    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        todo!("replace all but the embedding, and ignore missing chunks")
    }

    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        todo!()
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        todo!("best first")
    }
}
```

[`examples/common/memory_store.rs`](../examples/common/memory_store.rs) is a
complete one. Wrap your driver's errors with `Error::external`, so that `retry_if`
can inspect them.
