# Changelog

## 0.5.0 (2026-12-16)

The first version on crates.io. Changes are relative to the earlier ones, which
were only available from git.

### Added

- `Incremental`: embeds only new chunks, deletes the ones a document no longer has, and resumes interrupted runs.
- `dead_letters`, to send failed items to a channel instead of stopping the pipeline.
- `Metrics` and `Runtime::metrics`, with counts and busy time for each stage.
- Benchmarks (`cargo bench --all-features`).
- `Embedder::model`. `Incremental` stores it with each chunk and embeds again those of another model.
- `TryMapPipe::by_batch`, used by `embed_with`, `upsert_into` and `Incremental::store`: with dead letters or `Skip`, one bad item no longer takes its whole batch along.
- `ErrorAction::Default`, for handlers that leave some errors to the retry policy.
- `chunk_with`, to chunk documents in parallel.
- A `ragpipe.setting.unused` warning for `Runtime` settings that apply to no stage.
- `TryMapPipe`, `ErrorAction`, `embed_with` and `upsert_into` in the prelude.

### Fixed

- `buffer_stage` had no effect on the first stage.
- A byte order mark hid the first Markdown heading, and made NDJSON fail on its first line.
- `FsSource` and `NdjsonSource` errors now say which file they are about.

### Changed (breaking)

- `VectorStore` has three more required methods: `document_chunks`, `update` and `delete`.
- `Embedder` has one more required method: `model`.
- `ErrorAction` has one more variant: `Default`.

## 0.4.0 (not published on crates.io)

### Added

- `Embedder` trait, and `embed_with` to use one as a pipeline stage.
- `OpenAiEmbedder` behind the `openai` feature, for OpenAI and compatible servers.
- `PgVectorStore` behind the `pgvector` feature, for Postgres.
- `ChunkId::from_bytes`.
- `VectorStore` trait, and `upsert_into` to end a pipeline in a store.
- `QdrantStore` behind the `qdrant` feature, with `is_transient` and `retry_after` for retry policies.

### Changed

- The README is now an overview. The details moved to `docs/`.

## 0.3.0 (not published on crates.io)

### Added

- `Document`, `Chunk` and `EmbeddedChunk`, with JSON metadata, byte ranges and deterministic `ChunkId`s.
- `TextChunker` and `TokenChunker`, sized in tokens and with overlap. `MarkdownChunker` behind the `markdown` feature.
- `Chunker` and `Tokenizer` traits. `Chars` tokenizer, and `Tiktoken` behind the `tiktoken` feature.
- `Batcher` (by count, weight and time) and `flatten`.
- `RateLimiter` and `with_rate_limit`.
- `.ordered()`, to keep input order in stages with several workers.

### Changed (breaking)

- `TryMapRefPipe::new` is now `TryMapPipe::by_ref`. `try_map_ref` itself did not change.
- `serde` and `serde_json` are no longer optional.
- Minimum supported Rust version is 1.100, and the crate uses edition 2024.

## 0.2.0 (not published on crates.io)

### Changed (breaking)

- A cancelled pipeline now resolves to `Err(Error::Cancelled)` instead of `Ok(())`.
- `chunk::tokens::TokenChunker` is now `chunk::bytes::ByteChunker`, since it counts bytes. It never splits a UTF-8 character and treats inputs as one continuous stream; `per_message()` restores per-input chunking.
- `FsSource` streams the file in pieces instead of emitting it as a single message. Empty files produce no messages.
- `try_map_ref` closures receive `Arc<T>` instead of `&T`, so the item can be used across `.await`.
- When a stage fails, stages after it finish the items they already received instead of being cancelled. The user's `CancelToken` is no longer triggered by failures.
- Each stage runs on its own Tokio task, so the left side of a `Chain` must be `'static`.
- Sources no longer run when `tx` is dropped without sending the `()` trigger.
- `RetryPolicy::new(max_attempts)` retries nothing unless `retry_if(...)` is configured.
- Minimum supported Rust version is 1.85.
- `tokio` is no longer pulled in with the `full` and `test-util` features.

### Added

- `Runtime::spawn_sink()`, `Runtime::buffer_stage()` and `Runtime::concurrency_stage()`.
- `Error::external`, `Error::downcast_ref`, `Error::is_cancelled`.
- `RetryPolicy::retry_after` for server-provided delays; `RetryPolicy::none()` and `retry_none()`.
- `on_invalid_line` for `NdjsonDecoder` and `NdjsonSource`, to skip malformed or oversized lines.
- `CancelToken::run_until_cancelled` and `CancelToken::child_token`.
- `FsSource::read_chunk_bytes`.
- Feature-gated `tracing` spans/events for stage execution, retries, cancellation and downstream close.

### Fixed

- Cancellation could be lost, hanging the pipeline, if it raced with a stage starting to wait for it.
- Cancellation hung when the pipeline output was not being drained, and waited for `try_map` calls in flight.
- Stages shared one task, so CPU-bound stages never ran in parallel.
- Retry jitter was identical for every item, so workers retried in lockstep.
- A panic in one concurrent worker did not stop the others.
- Buffer and chunk sizes of 0 caused panics.
- `on_error(ErrorAction::Skip)` drops only the current item and continues the stream.

## 0.1.0-alpha2
- Added support for custom error handling and retry mechanisms.

## 0.1.0-alpha1
- Initial release: streaming pipeline core, chaining, cancellation, adapters (map/filter/inspect), basic sources/sinks and tests.
