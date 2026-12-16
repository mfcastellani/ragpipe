# ragpipe

Streaming-first RAG ingestion pipelines in Rust.

[![crates.io](https://img.shields.io/crates/v/ragpipe.svg)](https://crates.io/crates/ragpipe)
[![docs.rs](https://img.shields.io/docsrs/ragpipe)](https://docs.rs/ragpipe)
[![CI](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml)

`ragpipe` takes documents, splits them into chunks, embeds them and stores them
in a vector database. Everything flows through bounded channels, so memory use
stays limited however much data there is.

- **Chunkers** for text, Markdown and exact token windows, with overlap
- **Stable chunk ids**, so ingesting again does not create duplicates
- **Embeddings** from OpenAI or any compatible server, such as Ollama
- **Vector stores**: Qdrant, and Postgres with pgvector
- **Batching, rate limits, retries and concurrent calls** for slow, paid APIs
- **Incremental ingestion**: only new and edited text is embedded again
- **Dead letters and metrics**, to run it in production
- **Backpressure and reliable cancellation** across parallel stages

> No "load everything into a Vec and pray".

## Installation

```toml
[dependencies]
ragpipe = { version = "0.5", features = ["markdown", "tiktoken", "openai", "qdrant"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Requires Rust 1.100 or newer. Until 1.0, a new minor version may break the API:
the [changelog](CHANGELOG.md) says how.

Only `tracing` is on by default. Enable what you use:

| Feature | Adds |
|---|---|
| `markdown` | `MarkdownChunker` |
| `tiktoken` | `Tiktoken`, the OpenAI tokenizers (vocabularies are embedded) |
| `openai` | `OpenAiEmbedder`, for OpenAI and compatible servers |
| `qdrant` | `QdrantStore` |
| `pgvector` | `PgVectorStore` |
| `ndjson` | `NdjsonSource` and `NdjsonDecoder` |
| `tracing` (default) | tracing spans and events |

## Example

Markdown files in, answers to a question out:

```rust,no_run
use std::path::PathBuf;
use std::time::Duration;

use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::embed::openai::{self, OpenAiEmbedder};
use ragpipe::prelude::*;
use ragpipe::store::qdrant::{self, QdrantStore};

#[tokio::main]
async fn main() -> ragpipe::error::Result<()> {
    let key = std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY is not set");
    let embedder = OpenAiEmbedder::new("text-embedding-3-small").api_key(key);
    let store = QdrantStore::connect("http://localhost:6334", "docs")?;
    store.ensure_collection(1536).await?;

    // Run it again, and only new or edited chunks are embedded.
    let incremental = Incremental::new(store.clone(), &embedder);
    let store_retry = RetryPolicy::new(5).retry_if(qdrant::is_transient);
    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .pipe(incremental.changes(MarkdownChunker::new(Tiktoken::cl100k_base(), 512)))
        .with_retry(store_retry.clone())
        .flatten()
        .pipe(Batcher::new(64).max_weight(8_000, |chunk: &Chunk| chunk.size))
        .pipe(
            embed_with(embedder.clone())
                .with_retry(RetryPolicy::new(5).retry_if(openai::is_transient))
                .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60))),
        )
        .pipe(incremental.store())
        .with_retry(store_retry);

    let rt = Runtime::new().concurrency_stage("embed", 8);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
    for path in ["guide.md", "faq.md"] {
        if tx.send(path.into()).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx); // no more input
    handle.await??;

    let question = embedder.embed_query("how do I reset my password?").await?;
    for hit in store.search(&question, 5).await? {
        println!("{:.3} {}", hit.score, hit.chunk.text);
    }
    Ok(())
}
```

To use Postgres instead, swap `QdrantStore` for `PgVectorStore`: the pipeline
stays the same.

Runnable programs are in [`examples`](examples/README.md).

## Documentation

The API reference is on [docs.rs](https://docs.rs/ragpipe). Guides:

- [Chunking](docs/chunking.md): documents, chunkers, tokenizers, batching
- [Incremental ingestion](docs/incremental.md): skipping what did not change,
  resuming
- [Pipelines](docs/pipelines.md): adapters, retries, rate limits, dead letters,
  concurrency, cancellation, guarantees, metrics, tracing
- [Embeddings](docs/embeddings.md): OpenAI, local servers, other models
- [Vector stores](docs/stores.md): Qdrant, Postgres, replacing documents, other
  databases
- [Sources](docs/sources.md): NDJSON and raw bytes
- [Benchmarks](docs/benchmarks.md)
- [Roadmap](docs/roadmap.md) and [changelog](CHANGELOG.md)

## Contributing

Issues and pull requests are welcome. CI runs `cargo fmt`, `cargo clippy`, the
tests, with and without features, and the examples. `tests/doc_snippets.rs`
compiles the code in `docs`, so change both together. The tests that need a database are ignored
by default:

```bash
docker run -d -p 6334:6334 qdrant/qdrant
cargo test --features qdrant --test qdrant -- --ignored

docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg18
cargo test --features pgvector --test pgvector -- --ignored
```

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option.

Created by Marcelo Castellani.
