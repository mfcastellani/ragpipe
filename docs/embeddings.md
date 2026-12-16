# Embeddings

`Embedder` is the interface to an embedding model. It is always available;
implementations are behind features:

| Embedder | Feature | Works with |
|---|---|---|
| `OpenAiEmbedder` | `openai` | OpenAI, and servers with a compatible API: Ollama, llama.cpp, vLLM, LM Studio, Text Embeddings Inference |

`embed` takes a batch of texts to store, `embed_query` takes a question, and
`model` identifies the model and its settings. Use the same model and settings for both, or the vectors cannot be
compared.

## In a pipeline

`embed_with` turns an embedder into a stage. It takes batches of chunks and
makes one call for each batch:

```rust,ignore
let pipeline = chunks
    .pipe(Batcher::new(64).max_weight(8_000, |chunk: &Chunk| chunk.size))
    .pipe(embed_with(embedder.clone()).with_retry(retry));
```

The stage is named `"embed"`. Like a `try_map_ref` stage, it takes
[retries, rate limits](pipelines.md#try_map--retry) and `concurrency_stage`. It
embeds `chunk.embedding_text()`, which includes the Markdown headings.

If the model rejects one chunk, because it is too long for example, the others in
its batch can go on: see [dead letters](pipelines.md#dead-letters).

## OpenAI

```toml
ragpipe = { version = "0.5", features = ["openai"] }
```

```rust,no_run
use std::time::Duration;

use ragpipe::embed::openai::{self, OpenAiEmbedder};
use ragpipe::embed::{Embedder, embed_with};
use ragpipe::pipeline::rate_limit::RateLimiter;
use ragpipe::pipeline::retry::RetryPolicy;

async fn example() -> ragpipe::error::Result<()> {
    let key = std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY is not set");
    let embedder = OpenAiEmbedder::new("text-embedding-3-small").api_key(key);

    let _stage = embed_with(embedder.clone())
        .with_retry(
            RetryPolicy::new(5)
                .base_delay(Duration::from_millis(500))
                .with_jitter(Duration::from_millis(500))
                .retry_if(openai::is_transient)
                .retry_after(openai::retry_after),
        )
        .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60)));

    let _query = embedder.embed_query("how do I reset my password?").await?;
    Ok(())
}
```

- **Request limits:** OpenAI takes up to 2,048 texts and 300,000 tokens per
  request, and 8,192 tokens per text. Keep the `Batcher` and the chunk size
  within them. Compatible servers have their own limits.
- **Errors:** `is_transient` accepts rate limits, server errors, timeouts and
  connection failures. It rejects an exhausted quota, which waiting does not
  fix. Read the details with `error.downcast_ref::<openai::ApiError>()`.
- **Queries:** retries and rate limits belong to pipeline stages. A direct call
  such as `embed_query` makes one attempt.
- **Shorter vectors:** `.dimensions(512)`, for models that support it.
- **HTTP options:** pass your own client to `.client(...)`. The default one gives
  up after 60 seconds.

### Compatible servers

Set `base_url`, up to and including `/v1`. Most local servers need no key:

```rust,no_run
use ragpipe::embed::openai::OpenAiEmbedder;

let embedder = OpenAiEmbedder::new("nomic-embed-text")
    .base_url("http://localhost:11434/v1") // Ollama
    .document_prefix("search_document: ")
    .query_prefix("search_query: ");
```

Some open models, such as Nomic and E5, expect those prefixes and retrieve worse
without them. Check the model's documentation.

Size chunks with the model's own tokenizer, or leave a margin: `Tiktoken` counts
tokens of OpenAI's models only.

[`examples/openai.rs`](../examples/openai.rs) works with both.

## Other models

Implement `Embedder` in your crate:

```rust
use async_trait::async_trait;
use ragpipe::embed::Embedder;
use ragpipe::error::Result;

struct MyModel;

#[async_trait]
impl Embedder for MyModel {
    fn model(&self) -> String {
        "my-model v1".into() // another value embeds everything again
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        todo!("one vector for each text, in the same order")
    }
}
```

Override `embed_query` if the model treats queries differently. Run CPU-bound
models in `tokio::task::spawn_blocking`. Wrap errors from other crates with
`Error::external`, so that `retry_if` can inspect them.
