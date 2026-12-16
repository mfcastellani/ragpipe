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

Markdown files to embedded chunks, with batching, rate limiting and retries.
The embedding API and the store are simulated.

```bash
$ cargo run --example full_rag_pipeline --features markdown,tiktoken -- README.md
```
