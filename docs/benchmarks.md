# Benchmarks

```bash
cargo bench --all-features
```

Measured on an Intel i7-13620H under WSL2, with Rust 1.100. Take them as orders of
magnitude: run them on your machine before comparing.

## Chunking 1 MB of Markdown, on one thread

| Chunker | Time | Throughput |
|---|---|---|
| `TextChunker`, `Chars` | 2.2 ms | 430 MiB/s |
| `TextChunker`, `Tiktoken` | 104 ms | 9.2 MiB/s |
| `TokenChunker`, `Tiktoken` | 106 ms | 9.0 MiB/s |
| `MarkdownChunker`, `Tiktoken` | 119 ms | 8.0 MiB/s |
| only counting tokens, for comparison | 45 ms | 21 MiB/s |

With real tokens, tokenizing dominates. 1 MB is about 250,000 tokens, which
embedding APIs take seconds to process, so chunking is rarely the bottleneck.

## Moving items between stages that do nothing

| Pipeline | Time per item |
|---|---|
| 1 `map` | 1.0 µs |
| 5 `map`s | 2.0 µs |
| 5 `map`s, with metrics | 3.0 µs |
| `map` and `try_map` | 1.9 µs |
| `map` and `try_map` with 8 workers | 3.5 µs |

More workers make a stage that does nothing slower, because they compete for its
input. They pay off when each item takes longer than that, such as a request.

## Decoding NDJSON

138 MiB/s, for lines of about 450 bytes.
