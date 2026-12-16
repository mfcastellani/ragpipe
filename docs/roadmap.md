# Roadmap

## v0.1

- ✅ core streaming pipeline engine 
- ✅ chaining
- ✅ cancellation
- ✅ adapters (map/filter/inspect)
- ✅ basic sources and sinks

## v0.2: reliability

- ✅ NDJSON ingestion
- ✅ `spawn_sink`, `buffer_stage`, `concurrency_stage`
- ✅ file streaming in bounded memory
- ✅ reliable cancellation with a distinct outcome
- ✅ stages running in parallel
- ✅ typed external errors, random jitter and `Retry-After`

## v0.3: RAG building blocks

- ✅ `Document`, `Chunk` and `EmbeddedChunk` with metadata and stable ids
- ✅ token, text and Markdown chunkers, with overlap
- ✅ batching by count, weight or time
- ✅ ordered concurrency and rate limiting

## v0.4 (in progress): end to end

- ✅ `VectorStore` trait
- ✅ Qdrant (`qdrant` feature)
- `Embedder` trait
- OpenAI-compatible embedding provider (`openai` feature)
- Postgres with pgvector (`pgvector` feature)

## v0.5: production

- incremental ingestion, checkpoints and resume
- dead-letter output
- metrics and benchmarks

## Later

- S3 streaming source, more providers and stores
- v1.0: stable public API
