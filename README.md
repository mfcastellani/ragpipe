# ragpipe

Streaming-first RAG ingestion pipelines in Rust.

[![CI](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml)

`ragpipe` takes documents, splits them into chunks, embeds them and stores them
in a vector database. Everything flows through bounded channels, so memory use
stays limited however much data there is.

- **Chunkers** for text, Markdown and exact token windows, with overlap
- **Stable chunk ids**, so ingesting again does not create duplicates
- **Vector stores** behind one trait, starting with Qdrant
- **Batching, rate limits, retries and concurrent calls** for slow, paid APIs
- **Backpressure and reliable cancellation** across parallel stages

> No "load everything into a Vec and pray".

## Installation

`ragpipe` is not on crates.io yet. Use it from git:

```toml
[dependencies]
ragpipe = { git = "https://github.com/mfcastellani/ragpipe", features = ["markdown", "tiktoken", "qdrant"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Requires Rust 1.100 or newer. Features:

| Feature | Adds |
|---|---|
| `markdown` | `MarkdownChunker` |
| `tiktoken` | `Tiktoken`, the OpenAI tokenizers (vocabularies are embedded) |
| `qdrant` | `QdrantStore` |
| `ndjson` | `NdjsonSource` and `NdjsonDecoder` |
| `tracing` (default) | tracing spans and events |

## Example

Markdown files in, searchable chunks out. `embed` is yours for now: an
embedding provider is [next on the roadmap](docs/roadmap.md).

```rust,no_run
use std::path::PathBuf;
use std::time::Duration;

use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::document::Chunk;
use ragpipe::error::Result;
use ragpipe::pipeline::adapters_try::TryMapPipe;
use ragpipe::prelude::*;
use ragpipe::store::qdrant::{self, QdrantStore};
use ragpipe::store::upsert_into;

/// Call your embedding model with `chunk.embedding_text()` of each chunk.
async fn embed(batch: &[Chunk]) -> Result<Vec<EmbeddedChunk>> {
    todo!()
}

#[tokio::main]
async fn main() -> Result<()> {
    let store = QdrantStore::connect("http://localhost:6334", "docs")?;
    store.ensure_collection(1536).await?;

    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .pipe(MarkdownChunker::new(Tiktoken::cl100k_base(), 512).overlap(64))
        .pipe(Batcher::new(64).max_weight(8_000, |chunk: &Chunk| chunk.size))
        .try_map_ref("embed", |batch| async move { embed(&batch).await })
        .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60)))
        .pipe(
            upsert_into(store.clone())
                .with_retry(RetryPolicy::new(5).retry_if(qdrant::is_transient)),
        );

    let rt = Runtime::new().concurrency_stage("embed", 8);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

    for path in ["guide.md", "faq.md"] {
        if tx.send(path.into()).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx); // no more input
    handle.await?
}
```

Runnable programs are in [`examples`](examples/README.md).

## Documentation

- [Chunking](docs/chunking.md): documents, chunkers, tokenizers, batching
- [Pipelines](docs/pipelines.md): adapters, retries, rate limits, concurrency,
  cancellation, guarantees, tracing
- [Vector stores](docs/stores.md): Qdrant, replacing documents, other databases
- [Sources](docs/sources.md): NDJSON and raw bytes
- [Roadmap](docs/roadmap.md) and [changelog](CHANGELOG.md)

## Contributing

Issues and pull requests are welcome. CI runs `cargo fmt`, `cargo clippy` and
the tests, with and without features. The tests that need a Qdrant server are
ignored by default:

```bash
docker run -p 6334:6334 qdrant/qdrant
cargo test --features qdrant --test qdrant -- --ignored
```

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option.

Created by Marcelo Castellani.
