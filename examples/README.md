# Examples folder

## ndjson

in memory ndjson parser

```bash
$ cargo run --example ndjson --features ndjson
```

## ndjson_source

from file ndjson parser

```bash
$ cargo run --example ndjson_source --features ndjson
```

## full_rag_pipeline

Markdown files to stored chunks, with batching, rate limiting and retries. Needs
no services: the embedder and the store are simulated, and show how to implement
`Embedder` and `VectorStore`.

```bash
$ cargo run --example full_rag_pipeline --features markdown,tiktoken -- README.md
```

## incremental

Three runs over the same documents, embedding only what changed. Needs no
services.

```bash
$ cargo run --example incremental
```

## dead_letters

Failed items go to a file, and the others go on.

```bash
$ cargo run --example dead_letters
```

## metrics

What each stage did, and which one is the bottleneck.

```bash
$ cargo run --example metrics
```

## error_recovery

Retrying, skipping and failing in one pipeline, with `retry_if` and `on_error`.

```bash
$ cargo run --example error_recovery
```

## runtime_config

Buffer sizes and workers for one stage.

```bash
$ cargo run --example runtime_config
```

## backpressure_demo

How the buffer size affects a fast source and a slow sink.

```bash
$ cargo run --example backpressure_demo
```

## openai

Markdown files embedded with OpenAI or a compatible server, then a search in
memory.

```bash
$ export OPENAI_API_KEY=...
$ cargo run --example openai --features markdown,tiktoken,openai -- "how do retries work?"
```

With a local server, such as Ollama:

```bash
$ ollama pull all-minilm
$ export OPENAI_BASE_URL=http://localhost:11434/v1 EMBEDDING_MODEL=all-minilm
$ cargo run --example openai --features markdown,tiktoken,openai
```

## qdrant

Markdown files into Qdrant, then a search. The embeddings are simulated.

```bash
$ docker run -p 6334:6334 qdrant/qdrant
$ cargo run --example qdrant --features markdown,tiktoken,qdrant -- "how do retries work?"
```

## pgvector

Markdown files into Postgres, then a search and an SQL query. The embeddings are
simulated.

```bash
$ docker run -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg18
$ cargo run --example pgvector --features markdown,tiktoken,pgvector -- "how do retries work?"
```
