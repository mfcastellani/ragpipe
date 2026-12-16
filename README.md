# ragpipe

Streaming-first RAG pipelines in Rust.

[![CI](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml/badge.svg)](https://github.com/mfcastellani/ragpipe/actions/workflows/ci.yml)


`ragpipe` is a Rust crate for building memory-efficient, backpressure-aware, and cancellable pipelines for real-world Retrieval-Augmented Generation (RAG) ingestion.

It is designed for production constraints:

- large datasets
- bounded memory
- slow networks
- async execution
- graceful shutdown
- composable stages

> No “load everything into a Vec and pray”.
>
> ragpipe streams everything.

## Why ragpipe?

Most RAG tooling assumes:

- small inputs
- unlimited RAM
- synchronous workflows
- Python-style batch processing

But real ingestion pipelines look like this:

- JSON feeds with millions of records
- PDFs stored in S3
- embeddings computed slowly
- vector stores with rate limits
- memory budgets that actually matter

ragpipe exists to make streaming RAG ingestion feel natural in Rust.

## Features

- Streaming by default
- Bounded channels with backpressure
- Composable pipeline stages
- Async end-to-end (tokio)
- Cancellation support
- Optional NDJSON streaming decoder (`ndjson` feature)
- Adapters like map, filter, inspect, try_map, try_map_ref
- Stages run in parallel, each on its own task
- Per-item retry policies (backoff, max delay, optional random jitter, retry predicate, `Retry-After` hints)
- Production-oriented design (no hidden buffering)

## Installation

`ragpipe` is not on crates.io yet. Use it from git:

```toml
[dependencies]
ragpipe = { git = "https://github.com/mfcastellani/ragpipe" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Requires Rust 1.85 or newer.

## Quick Example

```rust
use ragpipe::chunk::bytes::ByteChunker;
use ragpipe::pipeline::chain::PipeExt;
use ragpipe::pipeline::runtime::Runtime;
use ragpipe::source::fs::FsSource;
use ragpipe::store::debug::DebugSink;

#[tokio::main]
async fn main() -> ragpipe::error::Result<()> {
    let pipeline = FsSource::new("big.txt")
        .pipe(ByteChunker::new(512))
        .pipe(DebugSink);

    let rt = Runtime::new().buffer(128);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

    // Start the source. Without this trigger, nothing is read.
    tx.send(()).await.unwrap();
    drop(tx);

    // Wait for completion
    handle.await??;

    Ok(())
}
```

`FsSource` reads the file in pieces (64 KiB by default, see
`read_chunk_bytes`), so file size does not affect memory use.

`ByteChunker` sizes are **bytes, not model tokens**. It never splits a UTF-8
character, and it treats its input as one continuous stream. If each message is
a separate document, use `ByteChunker::new(512).per_message()`.

## NDJSON

Enable feature `ndjson` to decode line-delimited JSON from `Bytes` chunks without loading full files in memory:

```toml
ragpipe = { git = "https://github.com/mfcastellani/ragpipe", features = ["ndjson"] }
```

Then use the `NdjsonDecoder` to decode chunks of JSON into `serde_json::Value`s:

```rust
use ragpipe::ndjson::NdjsonDecoder;

let decode = NdjsonDecoder::<serde_json::Value>::new()
    .max_line_bytes(1024 * 1024)
    .allow_empty_lines(true);
```

For file ingestion, use `NdjsonSource` directly:

```rust
use ragpipe::source::ndjson::NdjsonSource;

let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
    .allow_empty_lines(true);
```

By default, the first malformed or oversized line fails the pipeline. To keep
going, decide per line with `on_invalid_line`:

```rust
use ragpipe::ndjson::LineAction;

let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
    .on_invalid_line(|bad| {
        eprintln!("line {}: {}", bad.line_number, bad.error);
        LineAction::Skip
    });
```

## Pipeline Model

A pipeline is a chain of stages:

```
Source → Decode → Chunk → Embed → Store
```

Each stage is a Pipe:

```
#[async_trait]
pub trait Pipe<I, O>: Send + Sync {
    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        buffer: usize,
        cancel: CancelToken,
    ) -> Result<()>;
}
```

Stages communicate through bounded Tokio channels, providing:

- streaming semantics
- natural backpressure
- predictable memory usage

## Built-in Adapters

ragpipe provides functional-style adapters:

### map

```rust
source.map(|x| x * 10)
```

### filter

```rust
source.filter(|x| x.is_valid())
```

### inspect

```rust
source.inspect(|chunk| println!("chunk size = {}", chunk.len()))
```

### try_map + retry

```rust
use std::time::Duration;

use ragpipe::error::Error;
use ragpipe::pipeline::retry::RetryPolicy;

let retry = RetryPolicy::new(4)
    .base_delay(Duration::from_millis(25))
    .max_delay(Duration::from_secs(1))
    .with_jitter(Duration::from_millis(20))
    // Retries are opt-in; configure retryability explicitly:
    .retry_if(|err| matches!(err, Error::Pipeline { .. }));

let pipeline = source
    .try_map("embed", |chunk| async move { embed(chunk).await })
    .with_retry(retry);
```

`RetryPolicy::new(max_attempts)` retries nothing by default until `.retry_if(...)` is set.

Jitter is random, so concurrent workers that fail together do not retry together.

### Retrying on errors from other crates

Wrap errors with `Error::external` to keep their type. `retry_if` can then tell
them apart, and `retry_after` can honour a delay requested by the server. Here
`ApiError` stands for your client's error type:

```rust
let retry = RetryPolicy::new(5)
    .with_jitter(Duration::from_millis(250))
    .retry_if(|err| {
        err.downcast_ref::<ApiError>().is_some_and(|e| e.status == 429)
    })
    .retry_after(|err| err.downcast_ref::<ApiError>()?.retry_after);

let pipeline = source
    .try_map("embed", |chunk| async move {
        client_embed(chunk).await.map_err(Error::external)
    })
    .with_retry(retry);
```

A `retry_after` delay replaces the backoff and is not capped by `max_delay`.

### try_map_ref

`try_map` takes each item by value, so the item must be `Clone` (it is only
cloned when another attempt may follow). For large or non-`Clone` items use
`try_map_ref`, which passes an `Arc` shared by all attempts:

```rust
let pipeline = source
    .try_map_ref("embed", |chunk| async move { embed_ref(&chunk).await })
    .with_retry(retry);
```

### on_error semantics

`on_error` can decide per-item behavior:

- `ErrorAction::Retry`: retry the same item (still bounded by `max_attempts`)
- `ErrorAction::Skip`: drop current item and continue stream processing
- `ErrorAction::Fail(err)`: fail stage immediately with `err`

If an error handler is registered, its action overrides the policy's default retry/fail decision.
`max_attempts` remains enforced.

```rust
use ragpipe::pipeline::retry::ErrorAction;

let pipeline = source
    .try_map("embed", |chunk| async move { embed(chunk).await })
    .on_error(|ctx| {
        eprintln!("stage={} attempt={} err={}", ctx.stage, ctx.attempt, ctx.error);
        ErrorAction::Skip
    });
```

## Runtime Ergonomics

### spawn_sink

When the last stage of a pipeline outputs `()`, use `spawn_sink` to avoid
manually draining a `Receiver<()>`:

```rust
let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

tx.send(()).await.unwrap();
drop(tx);
handle.await??;
```

### buffer_stage

Override the intermediate channel buffer for a specific named stage:

```rust
let rt = Runtime::new()
    .buffer(128)              // global default
    .buffer_stage("embed", 8); // narrow buffer into a slow stage
```

### concurrency_stage

Run multiple async workers in parallel for `try_map` or `try_map_ref` stages:

```rust
let rt = Runtime::new()
    .concurrency_stage("embed", 4); // 4 parallel embed workers
```

Output ordering is **not** preserved when `workers > 1`. This setting only
applies to `try_map` / `try_map_ref` stages — `map`, `filter`, `inspect`,
and custom `Pipe` implementations are unaffected.

All three options compose:

```rust
let rt = Runtime::new()
    .buffer(64)
    .buffer_stage("embed", 8)
    .concurrency_stage("embed", 4);

let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
```

## Cancellation

Every pipeline receives a CancelToken:

```rust
use ragpipe::error::Error;

let (tx, cancel, handle) = rt.spawn_sink(pipeline);
cancel.cancel(); // stops the entire pipeline

match handle.await? {
    Ok(()) => println!("finished"),
    Err(Error::Cancelled) => println!("stopped early"),
    Err(err) => return Err(err),
}
```

Built-in stages stop even while waiting on a full channel, a retry delay or a
`try_map` call. A call in flight is dropped at its current `.await`, so the
remote side may or may not have processed it.

In custom stages, wrap anything that can wait for long, including `send`:

```rust
match cancel.run_until_cancelled(output.send(item)).await {
    Some(Ok(())) => {}
    _ => break, // cancelled, or downstream closed
}
```

## API Contracts

- **Backpressure:** stages communicate via bounded Tokio channels.
- **Parallelism:** each stage runs on its own task. Very heavy CPU work should
  still go through `tokio::task::spawn_blocking`.
- **Outcome:** the handle resolves to `Ok(())` when the pipeline ran to the end,
  `Err(Error::Cancelled)` when it was cancelled, and the stage's error when it
  failed.
- **Stage failure:** stages *before* the failed one are stopped at once. Stages
  *after* it finish the items they already received, then the error is reported.
  With concurrent workers, the first error or panic stops the other workers.
- **Retries:** `RetryPolicy::new(max_attempts)` retries nothing unless
  `.retry_if(...)` is configured.
- **Downstream closed:** treated as graceful shutdown, not as an error.
- **Triggers:** sources start on their `()` input. If `tx` is dropped without
  sending it, they finish without reading anything.
- **Minimum sizes:** buffer, worker and chunk sizes of 0 are treated as 1.

## Observability

Tracing instrumentation is on by default. To leave it out, set
`default-features = false`.

Minimal setup with `tracing-subscriber`:

```rust
use tracing_subscriber::fmt;

fn main() {
    fmt()
        .with_target(false)
        .with_env_filter("ragpipe=info")
        .init();
}
```

With this enabled, ragpipe emits structured spans/events like:
- `ragpipe.stage`
- `ragpipe.retry.attempt_failed`
- `ragpipe.retry.sleep`
- `ragpipe.retry.exhausted`
- `ragpipe.error_handler.action`
- `ragpipe.downstream.closed`
- `ragpipe.cancelled`

## Roadmap

### v0.1

- ✅ core streaming pipeline engine 
- ✅ chaining
- ✅ cancellation
- ✅ adapters (map/filter/inspect)
- ✅ basic sources and sinks

### v0.2 (current): reliability

- ✅ NDJSON ingestion
- ✅ `spawn_sink`, `buffer_stage`, `concurrency_stage`
- ✅ file streaming in bounded memory
- ✅ reliable cancellation with a distinct outcome
- ✅ stages running in parallel
- ✅ typed external errors, random jitter and `Retry-After`

### v0.3: RAG building blocks

- `Document`, `Chunk` and `EmbeddedChunk` types with metadata and stable ids
- token-aware, recursive and Markdown chunkers, with overlap
- batching stage (by count, tokens or time)
- ordered concurrency and rate limiting

### v0.4: end to end

- `Embedder` and `VectorStore` traits
- one OpenAI-compatible embedding provider
- one vector store (Qdrant or pgvector)

### v0.5: production

- incremental ingestion, checkpoints and resume
- dead-letter output
- metrics and benchmarks

### Later

- S3 streaming source, more providers and stores
- v1.0: stable public API

## Philosophy

ragpipe is built around a few principles:

- Streaming is not optional
- Memory is a budget
- Backpressure is a feature
- RAG ingestion is systems programming
- Rust deserves production-grade AI infrastructure

## Contributing

Contributions are very welcome. If you're interested in:

- streaming ingestion
- async pipelines
- RAG infrastructure
- embedding/vector store integration

…this project is for you.

Open an issue or PR and let's build something useful.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option.

## Author

Created by Marcelo Castellani (Rust community contributor, systems engineer, and writer).
