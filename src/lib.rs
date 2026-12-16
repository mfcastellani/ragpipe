//! # ragpipe
//!
//! **Streaming-first RAG pipelines in Rust.**
//!
//! `ragpipe` is a Rust crate for building **memory-efficient**, **backpressure-aware**
//! and **cancellable** pipelines for Retrieval-Augmented Generation (RAG) ingestion.
//!
//! It is designed for production constraints:
//!
//! - large datasets (GBs, not MBs)
//! - bounded memory
//! - async execution
//! - graceful shutdown
//! - composable pipeline stages
//!
//! > No “load everything into a Vec and pray”.
//! > `ragpipe` streams everything.
//!
//! ---
//!
//! ## Core Model
//!
//! A pipeline is a chain of stages:
//!
//! ```text
//! Source → Decode → Chunk → Embed → Store
//! ```
//!
//! Each stage implements the [`Pipe`] trait and communicates through bounded Tokio channels.
//!
//! ---
//!
//! ## Getting Started
//!
//! Enable the [features](#feature-flags) you use:
//!
//! ```toml
//! [dependencies]
//! ragpipe = { version = "0.5", features = ["markdown", "tiktoken", "openai", "qdrant"] }
//! tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
//! ```
//!
//! The [guides](https://github.com/mfcastellani/ragpipe/blob/main/README.md#documentation) explain
//! each part in more depth, and there are [runnable examples](https://github.com/mfcastellani/ragpipe/blob/main/examples/README.md).
//!
//! Files in, embedded chunks out:
//!
//! ```no_run
//! use std::path::PathBuf;
//! use std::time::Duration;
//!
//! use ragpipe::chunk::Chars;
//! use ragpipe::prelude::*;
//!
//! async fn ingest(
//!     embedder: impl Embedder + 'static, // such as OpenAiEmbedder
//!     store: impl VectorStore + 'static, // such as QdrantStore or PgVectorStore
//! ) -> ragpipe::error::Result<()> {
//!     let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
//!         .pipe(TextChunker::new(Chars, 2_000).overlap(200))
//!         .pipe(Batcher::new(64).max_weight(30_000, |chunk: &Chunk| chunk.size))
//!         .pipe(
//!             embed_with(embedder)
//!                 .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60))),
//!         )
//!         .pipe(upsert_into(store));
//!
//!     let rt = Runtime::new().concurrency_stage("embed", 8);
//!     let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
//!
//!     for path in ["guide.md", "faq.md"] {
//!         tx.send(path.into()).await.unwrap();
//!     }
//!     drop(tx);
//!
//!     handle.await?
//! }
//! ```
//!
//! See [`document`] for the data types, [`chunk`] for the chunkers, [`embed`] for
//! embedding models and [`store`] for vector stores. [`incremental`] embeds
//! only what changed, and [`Metrics`](pipeline::metrics::Metrics) shows what each
//! stage does.
//!
//! The same model works on raw bytes:
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::runtime::Runtime;
//!
//! use ragpipe::source::fs::FsSource;
//! use ragpipe::chunk::bytes::ByteChunker;
//! use ragpipe::store::debug::DebugSink;
//!
//! #[tokio::main]
//! async fn main() -> ragpipe::error::Result<()> {
//!     let pipe = FsSource::new("big.txt")
//!         .pipe(ByteChunker::new(512))
//!         .pipe(DebugSink);
//!
//!     let rt = Runtime::new().buffer(128);
//!
//!     let (tx, _rx, _cancel, handle) = rt.spawn(pipe);
//!
//!     // Start the source
//!     tx.send(()).await.unwrap();
//!     drop(tx);
//!
//!     // Wait for completion
//!     handle.await??;
//!
//!     Ok(())
//! }
//! ```
//!
//! ---
//!
//! ## Common Patterns
//!
//! ### Retry Transient Errors
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::retry::RetryPolicy;
//!
//! # fn example<S>(source: S)
//! # where
//! #   S: ragpipe::pipeline::pipe::Pipe<(), u32> + Send + Sync + 'static,
//! # {
//! let retry = RetryPolicy::new(4)
//!     .base_delay(std::time::Duration::from_millis(25))
//!     .max_delay(std::time::Duration::from_secs(1))
//!     .retry_if(|err| matches!(err, ragpipe::error::Error::Pipeline { .. }));
//!
//! let pipeline = source
//!     .try_map("enrich", |x| async move {
//!         if x % 2 == 0 {
//!             Err(ragpipe::error::Error::pipeline("transient"))
//!         } else {
//!             Ok::<u32, ragpipe::error::Error>(x + 1)
//!         }
//!     })
//!     .with_retry(retry);
//! # let _ = pipeline;
//! # }
//! ```
//!
//! ### Skip Bad Items And Continue
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::retry::{ErrorAction, RetryPolicy};
//!
//! # fn example<S>(source: S)
//! # where
//! #   S: ragpipe::pipeline::pipe::Pipe<(), u32> + Send + Sync + 'static,
//! # {
//! let pipeline = source
//!     .try_map("parse", |x| async move {
//!         if x == 0 {
//!             Err(ragpipe::error::Error::pipeline("bad-item"))
//!         } else {
//!             Ok::<u32, ragpipe::error::Error>(x)
//!         }
//!     })
//!     .with_retry(RetryPolicy::new(3))
//!     .on_error(|ctx| {
//!         if matches!(ctx.error, ragpipe::error::Error::Pipeline { context: "bad-item" }) {
//!             ErrorAction::Skip
//!         } else {
//!             ErrorAction::Fail(ragpipe::error::Error::stage(ctx.stage, "unexpected"))
//!         }
//!     });
//! # let _ = pipeline;
//! # }
//! ```
//!
//! ### Fail Fast On Specific Errors
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::retry::{ErrorAction, RetryPolicy};
//!
//! # fn example<S>(source: S)
//! # where
//! #   S: ragpipe::pipeline::pipe::Pipe<(), u32> + Send + Sync + 'static,
//! # {
//! let pipeline = source
//!     .try_map("critical", |x| async move {
//!         Err::<u32, ragpipe::error::Error>(ragpipe::error::Error::pipeline("fatal"))
//!     })
//!     .with_retry(RetryPolicy::new(5).retry_if(|_| true))
//!     .on_error(|ctx| {
//!         if matches!(ctx.error, ragpipe::error::Error::Pipeline { context: "fatal" }) {
//!             ErrorAction::Fail(ragpipe::error::Error::stage(ctx.stage, "fail-fast"))
//!         } else {
//!             ErrorAction::Default
//!         }
//!     });
//! # let _ = pipeline;
//! # }
//! ```
//!
//! ---
//!
//! ## Built-in Adapters
//!
//! `ragpipe` includes functional-style adapters:
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::retry::RetryPolicy;
//!
//! # fn example<S>(source: S)
//! # where
//! #   S: ragpipe::pipeline::pipe::Pipe<(), u32> + Send + Sync + 'static,
//! # {
//! let retry = RetryPolicy::new(3)
//!     .base_delay(std::time::Duration::from_millis(10))
//!     .max_delay(std::time::Duration::from_millis(200))
//!     .retry_if(|err| matches!(err, ragpipe::error::Error::Pipeline { .. }));
//!
//! let pipeline = source
//!     .map(|x| x * 10)
//!     .filter(|x| *x > 20)
//!     .try_map("enrich", |x| async move { Ok::<u32, ragpipe::error::Error>(x + 1) })
//!     .with_retry(retry)
//!     .inspect(|x| println!("value = {x}"));
//! # }
//! ```
//!
//! `RetryPolicy::new(max_attempts)` retries nothing by default.
//! Configure retryability explicitly via `.retry_if(...)`.
//!
//! `try_map` takes each item by value, which requires `Clone`. For large or
//! non-`Clone` items, `try_map_ref` passes an `Arc` shared by all attempts:
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! # fn example<S>(source: S)
//! # where
//! #   S: ragpipe::pipeline::pipe::Pipe<(), Vec<u8>> + Send + Sync + 'static,
//! # {
//! let pipeline = source
//!     .try_map_ref("embed", |bytes| async move { embed(&bytes).await });
//! # let _ = pipeline;
//! # }
//! # async fn embed(bytes: &[u8]) -> ragpipe::error::Result<usize> { Ok(bytes.len()) }
//! ```
//!
//! ---
//!
//! ## Error Handling Contract
//!
//! `try_map` and `try_map_ref` support `.on_error(...)` for per-item behavior:
//!
//! - `ErrorAction::Default`: let the retry policy decide, as without a handler
//! - `ErrorAction::Retry`: retry the current item (bounded by `max_attempts`),
//!   even if `retry_if` would not
//! - `ErrorAction::Skip`: drop the current item and continue
//! - `ErrorAction::Fail(err)`: fail the stage immediately with `err`
//!
//! If a handler is set, its action replaces the policy's decision. `max_attempts`
//! is still enforced.
//!
//! Wrap errors from other crates with [`Error::external`](error::Error::external)
//! and inspect them with [`Error::downcast_ref`](error::Error::downcast_ref), for
//! example in `RetryPolicy::retry_if`.
//!
//! When a stage fails, the stages before it are stopped at once. The stages after
//! it finish the items they already received, then the error is reported.
//!
//! ---
//!
//! ## Backpressure Explained
//!
//! `ragpipe` uses bounded Tokio channels between stages.
//!
//! - If downstream is slower, upstream `send()` naturally waits.
//! - This keeps memory bounded to channel capacity plus in-flight work.
//! - You can tune pressure with [`Runtime::buffer`](pipeline::runtime::Runtime::buffer).
//! - If downstream is closed, stages exit gracefully instead of failing.
//!
//! ---
//!
//! ## Sink Pipelines
//!
//! When the last stage of a pipeline outputs `()`, use [`Runtime::spawn_sink`](pipeline::runtime::Runtime::spawn_sink)
//! instead of [`Runtime::spawn`](pipeline::runtime::Runtime::spawn) to avoid manually draining the terminal channel:
//!
//! ```no_run
//! use ragpipe::pipeline::chain::PipeExt;
//! use ragpipe::pipeline::runtime::Runtime;
//! use ragpipe::source::fs::FsSource;
//! use ragpipe::store::debug::DebugSink;
//!
//! #[tokio::main]
//! async fn main() -> ragpipe::error::Result<()> {
//!     let pipe = FsSource::new("big.txt").pipe(DebugSink);
//!
//!     let rt = Runtime::new();
//!     let (tx, _cancel, handle) = rt.spawn_sink(pipe);
//!
//!     tx.send(()).await.unwrap();
//!     drop(tx);
//!     handle.await??;
//!     Ok(())
//! }
//! ```
//!
//! ---
//!
//! ## Per-Stage Tuning
//!
//! ### Buffer overrides
//!
//! Control the intermediate channel buffer for a single named stage without
//! changing the global default:
//!
//! ```no_run
//! use ragpipe::pipeline::runtime::Runtime;
//! # fn example<P>(pipe: P)
//! # where P: ragpipe::pipeline::pipe::Pipe<(), ()> + Send + Sync + 'static
//! # {
//! let rt = Runtime::new()
//!     .buffer(128)              // global default
//!     .buffer_stage("embed", 8); // narrow buffer into the slow stage
//! # let _ = rt.spawn_sink(pipe);
//! # }
//! ```
//!
//! ### Concurrent workers
//!
//! Run multiple async workers in parallel for `try_map` or `try_map_ref` stages:
//!
//! ```no_run
//! use ragpipe::pipeline::runtime::Runtime;
//! # fn example<P>(pipe: P)
//! # where P: ragpipe::pipeline::pipe::Pipe<(), ()> + Send + Sync + 'static
//! # {
//! let rt = Runtime::new()
//!     .concurrency_stage("embed", 4); // 4 parallel embed workers
//! # let _ = rt.spawn_sink(pipe);
//! # }
//! ```
//!
//! **Note**: output ordering is **not** preserved when `workers > 1`, unless the
//! stage is marked with `.ordered()`.
//! Other stages always have one worker. Settings that apply to no stage are
//! ignored, with a `ragpipe.setting.unused` warning in the traces. To chunk
//! documents in parallel, see [`chunk::chunk_with`].
//!
//! ---
//!
//! ## Cancellation Semantics
//!
//! Pipelines support graceful cancellation via [`CancelToken`].
//!
//! ```no_run
//! use ragpipe::pipeline::runtime::Runtime;
//!
//! # async fn demo<P>(pipe: P) -> ragpipe::error::Result<()>
//! # where
//! #   P: ragpipe::pipeline::pipe::Pipe<(), ()> + Send + Sync + 'static,
//! # {
//! let rt = Runtime::new();
//! let (tx, _rx, cancel, handle) = rt.spawn(pipe);
//!
//! tx.send(()).await.unwrap();
//!
//! // Stop everything
//! cancel.cancel();
//!
//! let result = handle.await?;
//! assert!(matches!(result, Err(ragpipe::error::Error::Cancelled)));
//! # Ok(())
//! # }
//! ```
//!
//! Cancellation rules:
//!
//! - Stages should check/await cancellation and exit quickly.
//! - Retries stop when cancelled, including during backoff sleep.
//! - `try_map` calls in flight are dropped at their current `.await`.
//! - Stages return `Ok(())` when cancelled; the handle then resolves to
//!   [`Error::Cancelled`](error::Error::Cancelled).
//!
//! ---
//!
//! ## Writing Your Own Pipe
//!
//! Implement [`Pipe`] when you need a custom stage:
//!
//! ```no_run
//! use async_trait::async_trait;
//! use ragpipe::error::Result;
//! use ragpipe::pipeline::cancel::CancelToken;
//! use ragpipe::pipeline::pipe::Pipe;
//! use tokio::sync::mpsc::{Receiver, Sender};
//!
//! struct Uppercase;
//!
//! #[async_trait]
//! impl Pipe<String, String> for Uppercase {
//!     fn stage_name(&self) -> &'static str {
//!         "uppercase"
//!     }
//!
//!     async fn process(
//!         &self,
//!         mut input: Receiver<String>,
//!         output: Sender<String>,
//!         _buffer: usize,
//!         cancel: CancelToken,
//!     ) -> Result<()> {
//!         loop {
//!             tokio::select! {
//!                 _ = cancel.cancelled() => break,
//!                 msg = input.recv() => {
//!                     let Some(v) = msg else { break; };
//!                     // Cancelled, or downstream closed: stop.
//!                     let send = output.send(v.to_uppercase());
//!                     let Some(Ok(())) = cancel.run_until_cancelled(send).await else {
//!                         break;
//!                     };
//!                 }
//!             }
//!         }
//!         Ok(())
//!     }
//! }
//! ```
//!
//! Guidelines:
//!
//! - Treat `output.send(...).await.is_err()` as graceful downstream shutdown.
//! - Respect cancellation in receive loops, sends and long operations.
//! - Finish when the input closes, which is also how upstream failures arrive.
//! - Avoid unbounded buffering inside stages.
//!
//! ---
//!
//! ## API Contracts
//!
//! - Bounded memory/backpressure: stages communicate over bounded Tokio channels.
//! - Parallelism: each stage runs on its own task.
//! - Cancellation: stages stop promptly when cancelled; no further retries run.
//! - Retry defaults: `RetryPolicy::new(max_attempts)` retries nothing unless
//!   `retry_if(...)` is configured.
//! - Downstream closed: if a stage cannot send because downstream is closed, it
//!   exits gracefully without error.
//!
//! ---
//!
//! ## Observability
//!
//! Tracing instrumentation is on by default (feature `tracing`).
//!
//! Minimal subscriber setup:
//!
//! ```ignore
//! use tracing_subscriber::fmt;
//!
//! fn main() {
//!     fmt()
//!         .with_target(false)
//!         .with_env_filter("ragpipe=info")
//!         .init();
//! }
//! ```
//!
//! `ragpipe` emits structured spans/events such as `ragpipe.stage`,
//! `ragpipe.retry.attempt_failed`, `ragpipe.retry.sleep`,
//! `ragpipe.retry.exhausted`, `ragpipe.error_handler.action`,
//! `ragpipe.downstream.closed`, `ragpipe.setting.unused` and `ragpipe.cancelled`.
//!
//! ---
//!
//! ## Feature Flags
//!
//! - `tracing` *(default)*: enables tracing spans and events.
//! - `markdown`: enables `chunk::MarkdownChunker`.
//! - `tiktoken`: enables `chunk::Tiktoken`, the OpenAI tokenizers.
//! - `openai`: enables `embed::openai::OpenAiEmbedder`.
//! - `qdrant`: enables `store::qdrant::QdrantStore`.
//! - `pgvector`: enables `store::pgvector::PgVectorStore`.
//! - `ndjson`: enables `source::ndjson::NdjsonSource` and `ndjson::NdjsonDecoder`.
//!
//! ---
//!
//! ## Philosophy
//!
//! `ragpipe` is built around a few principles:
//!
//! - Streaming is not optional
//! - Memory is a budget
//! - Backpressure is a feature
//! - RAG ingestion is systems programming
//!
//! Enjoy building production-grade AI pipelines in Rust 🦀🌊
//!
//! ---
//!
//! [`Pipe`]: pipeline::pipe::Pipe
//! [`CancelToken`]: pipeline::cancel::CancelToken

#![warn(missing_docs)]
// Shows on docs.rs which feature each item needs.
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod chunk;
pub mod document;
pub mod embed;
/// The error type.
pub mod error;
pub mod incremental;
#[cfg(feature = "ndjson")]
pub mod ndjson;
pub mod pipeline;
pub mod source;
pub mod store;

/// Compiles the examples in the Markdown files.
#[cfg(all(
    doctest,
    feature = "markdown",
    feature = "tiktoken",
    feature = "openai",
    feature = "qdrant",
    feature = "pgvector"
))]
mod markdown_docs {
    #[doc = include_str!("../README.md")]
    struct Readme;
    #[doc = include_str!("../docs/embeddings.md")]
    struct Embeddings;
    #[doc = include_str!("../docs/incremental.md")]
    struct IncrementalIngestion;
    #[doc = include_str!("../docs/stores.md")]
    struct Stores;
}

pub mod prelude {
    //! Convenient imports for most `ragpipe` users.

    pub use crate::chunk::{Chunker, TextChunker, TokenChunker};
    pub use crate::document::{Chunk, Document, EmbeddedChunk};
    pub use crate::embed::{Embedder, embed_with};
    pub use crate::incremental::Incremental;
    pub use crate::pipeline::adapters_try::TryMapPipe;
    pub use crate::pipeline::batch::Batcher;
    pub use crate::pipeline::cancel::CancelToken;
    pub use crate::pipeline::chain::PipeExt;
    pub use crate::pipeline::metrics::Metrics;
    pub use crate::pipeline::rate_limit::RateLimiter;
    pub use crate::pipeline::retry::{ErrorAction, RetryPolicy};
    pub use crate::pipeline::runtime::Runtime;
    pub use crate::store::{VectorStore, upsert_into};
}
