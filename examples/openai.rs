//! Embed Markdown files with an OpenAI-compatible API, then search them
//!
//! With OpenAI:
//!   export OPENAI_API_KEY=...
//!   cargo run --example openai --features markdown,tiktoken,openai -- "how do retries work?"
//!
//! With a local server, such as Ollama (`ollama pull all-minilm`):
//!   export OPENAI_BASE_URL=http://localhost:11434/v1 EMBEDDING_MODEL=all-minilm
//!
//! Vectors are kept in memory: see the `qdrant` and `pgvector` examples for
//! real stores. This sends this project's README, changelog and one guide to the
//! API.

use std::path::PathBuf;
use std::time::Duration;

use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::embed::openai::{self, OpenAiEmbedder};
use ragpipe::error::{Error, Result};
use ragpipe::prelude::*;

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f32>();
    dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()
}

#[tokio::main]
async fn main() -> Result<()> {
    let question = std::env::args()
        .nth(1)
        .unwrap_or("how do retries work?".into());
    let model = std::env::var("EMBEDDING_MODEL").unwrap_or("text-embedding-3-small".into());

    let mut embedder = OpenAiEmbedder::new(model);
    let base_url = std::env::var("OPENAI_BASE_URL").ok();
    match std::env::var("OPENAI_API_KEY") {
        Ok(key) => embedder = embedder.api_key(key),
        Err(_) if base_url.is_some() => {} // local servers need none
        Err(_) => {
            let help = "set OPENAI_API_KEY, or OPENAI_BASE_URL for a local server";
            return Err(Error::Message(help.into()));
        }
    }
    if let Some(url) = base_url {
        embedder = embedder.base_url(url);
    }

    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .pipe(MarkdownChunker::new(Tiktoken::cl100k_base(), 200).overlap(20))
        .pipe(Batcher::new(64).max_weight(8_000, |chunk: &Chunk| chunk.size))
        .pipe(
            embed_with(embedder.clone())
                .with_retry(
                    RetryPolicy::new(5)
                        .base_delay(Duration::from_millis(500))
                        .with_jitter(Duration::from_millis(500))
                        .retry_if(openai::is_transient)
                        .retry_after(openai::retry_after),
                )
                .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60))),
        )
        .flatten();

    let rt = Runtime::new().concurrency_stage("embed", 4);
    let (tx, mut rx, _cancel, handle) = rt.spawn(pipeline);
    let feed = tokio::spawn(async move {
        for path in ["README.md", "CHANGELOG.md", "docs/pipelines.md"] {
            if tx.send(path.into()).await.is_err() {
                break; // the pipeline stopped: the handle says why
            }
        }
    });
    let mut index: Vec<EmbeddedChunk> = Vec::new();
    while let Some(item) = rx.recv().await {
        index.push(item);
    }
    handle.await??;
    feed.await?;

    println!("{} chunks. {question}", index.len());
    let query = embedder.embed_query(&question).await?;
    let mut hits: Vec<_> = index
        .iter()
        .map(|item| (cosine(&query, &item.embedding), &item.chunk))
        .collect();
    hits.sort_by(|a, b| b.0.total_cmp(&a.0));
    for (score, chunk) in hits.iter().take(5) {
        println!(
            "{score:.3}  {}[{:?}]  {}",
            chunk.document_id,
            chunk.range,
            chunk.headings.join(" > ")
        );
    }
    Ok(())
}
