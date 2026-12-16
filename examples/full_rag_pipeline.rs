//! Full RAG ingestion example
//!
//! Run with:
//!   cargo run --example full_rag_pipeline --features markdown,tiktoken -- README.md
//!
//! Markdown files → chunks → batches → embeddings → store
//!
//! The embedding API and the vector store are simulated. Everything else is
//! what a real pipeline would use: token-sized chunks, batching, concurrent
//! calls within a rate limit, and retries.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::document::{Chunk, ChunkId};
use ragpipe::error::{Error, Result};
use ragpipe::pipeline::adapters_try::TryMapPipe;
use ragpipe::pipeline::retry::ErrorAction;
use ragpipe::prelude::*;

/// Stands in for an embedding API: slow, and sometimes unavailable.
async fn embed(texts: &[String]) -> Result<Vec<Vec<f32>>> {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    if CALLS.fetch_add(1, Ordering::SeqCst) % 4 == 1 {
        return Err(Error::pipeline("service unavailable"));
    }
    Ok(texts.iter().map(|t| vec![t.len() as f32; 8]).collect())
}

async fn embed_batch(batch: &[Chunk]) -> Result<Vec<EmbeddedChunk>> {
    let texts: Vec<_> = batch.iter().map(Chunk::embedding_text).collect();
    let vectors = embed(&texts).await?;
    Ok(batch
        .iter()
        .cloned()
        .zip(vectors)
        .map(|(chunk, vector)| chunk.with_embedding(vector))
        .collect())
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

    let store = Arc::new(Mutex::new(BTreeMap::<ChunkId, EmbeddedChunk>::new()));
    let upsert = store.clone();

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
        .try_map_ref("embed", |batch| async move { embed_batch(&batch).await })
        .with_retry(
            RetryPolicy::new(5)
                .base_delay(Duration::from_millis(50))
                .with_jitter(Duration::from_millis(50))
                .retry_if(|err| matches!(err, Error::Pipeline { .. })),
        )
        .with_rate_limit(RateLimiter::new(600, Duration::from_secs(60)))
        .flatten()
        .map(move |item: EmbeddedChunk| {
            upsert.lock().unwrap().insert(item.chunk.id, item);
        });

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

    let store = store.lock().unwrap();
    println!("stored {} chunks", store.len());
    let mut items: Vec<_> = store.values().map(|item| &item.chunk).collect();
    items.sort_by_key(|chunk| (&chunk.document_id, chunk.index));
    for chunk in items.iter().take(8) {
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
