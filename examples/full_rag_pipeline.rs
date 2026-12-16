//! Full RAG ingestion example
//!
//! Run with:
//!   cargo run --example full_rag_pipeline --features markdown,tiktoken -- README.md
//!
//! Markdown files → chunks → batches → embeddings → store
//!
//! It needs no services: the embedder and the store are simulated, and show how
//! to implement both traits. The store is in `common/memory_store.rs`. See the
//! `openai`, `qdrant` and `pgvector` examples for real ones.

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::memory_store::MemoryStore;
use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::error::{Error, Result};
use ragpipe::prelude::*;

/// Stands in for an embedding API: slow, and sometimes unavailable.
#[derive(Default)]
struct FlakyEmbedder {
    calls: AtomicUsize,
}

#[async_trait]
impl Embedder for FlakyEmbedder {
    fn model(&self) -> String {
        "text lengths".into()
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if self.calls.fetch_add(1, Ordering::SeqCst) % 4 == 1 {
            return Err(Error::pipeline("service unavailable"));
        }
        Ok(texts.iter().map(|t| vec![t.len() as f32; 8]).collect())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut paths: Vec<PathBuf> = std::env::args_os().skip(1).map(Into::into).collect();
    if paths.is_empty() {
        paths = vec![
            "README.md".into(),
            "CHANGELOG.md".into(),
            "missing.md".into(),
        ];
    }

    let store = Arc::new(MemoryStore::default());

    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .on_error(|ctx| {
            eprintln!("skipping: {}", ctx.error);
            ErrorAction::Skip
        })
        .pipe(MarkdownChunker::new(Tiktoken::cl100k_base(), 256).overlap(32))
        .pipe(
            Batcher::new(16)
                .max_weight(2_000, |chunk: &Chunk| chunk.size)
                .max_wait(Duration::from_millis(500)),
        )
        .pipe(
            embed_with(FlakyEmbedder::default())
                .with_retry(
                    RetryPolicy::new(5)
                        .base_delay(Duration::from_millis(50))
                        .with_jitter(Duration::from_millis(50))
                        .retry_if(|err| matches!(err, Error::Pipeline { .. })),
                )
                .with_rate_limit(RateLimiter::new(600, Duration::from_secs(60))),
        )
        .pipe(upsert_into(store.clone()));

    let rt = Runtime::new()
        .buffer(64)
        .buffer_stage("embed", 2) // batches are large, queue few of them
        .concurrency_stage("embed", 4);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

    for path in paths {
        if tx.send(path).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    for hit in store.search(&[1.0; 8], 8).await? {
        let chunk = hit.chunk;
        println!(
            "{} {}[{:?}] {} tokens, {}",
            chunk.id,
            chunk.document_id,
            chunk.range,
            chunk.size,
            chunk.headings.join(" > ")
        );
    }
    Ok(())
}
