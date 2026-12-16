//! Find out which stage holds up the others
//!
//!   cargo run --example metrics
//!
//! Runs the same pipeline with one and with four workers in its slow stage, and
//! prints what every stage did.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use common::HashEmbedder;
use ragpipe::chunk::Chars;
use ragpipe::document::Chunk;
use ragpipe::error::{Error, Result};
use ragpipe::prelude::*;

async fn run(workers: usize) -> Result<()> {
    let calls = Arc::new(AtomicU32::new(0));
    let pipeline = TextChunker::new(Chars, 40)
        .pipe(Batcher::new(8))
        // Stands in for an embedding API: 20 ms per call, and some fail.
        .try_map("embed", move |batch: Vec<Chunk>| {
            let call = calls.fetch_add(1, Ordering::Relaxed);
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if call % 10 == 3 {
                    return Err(Error::pipeline("overloaded"));
                }
                let texts: Vec<_> = batch.iter().map(Chunk::embedding_text).collect();
                HashEmbedder.embed(&texts).await
            }
        })
        .with_retry(RetryPolicy::new(3).retry_if(|_| true))
        .map(|_| ());

    let metrics = Metrics::new();
    let rt = Runtime::new()
        .metrics(&metrics)
        .concurrency_stage("embed", workers);
    let started = Instant::now();
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
    for i in 0..20 {
        let text = "A sentence to be embedded by the model. ".repeat(10);
        if tx
            .send(Document::new(format!("doc-{i}"), text))
            .await
            .is_err()
        {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    let elapsed = started.elapsed();
    println!("\n{workers} worker(s) in \"embed\", {elapsed:.0?}");
    println!("stage       in    out  errors  retries      busy");
    for s in metrics.snapshot() {
        // Near 100% per worker, the stage is the bottleneck.
        let load = s.busy.as_secs_f64() / elapsed.as_secs_f64() * 100.0;
        println!(
            "{:8} {:5}  {:5}  {:6}  {:7}  {:7.0}%",
            s.stage, s.received, s.sent, s.errors, s.retries, load
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    run(1).await?;
    run(4).await
}
