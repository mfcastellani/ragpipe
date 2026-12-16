//! Batching, ordered concurrency and rate limiting.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ragpipe::document::{Chunk, Document};
use ragpipe::error::{Error, Result};
use ragpipe::pipeline::adapters_try::TryMapPipe;
use ragpipe::pipeline::retry::{ErrorAction, RetryPolicy};
use ragpipe::prelude::*;
use tokio::time::{Instant, sleep, timeout};

mod common;
use common::VecSource;

fn source(n: u32) -> VecSource<u32> {
    VecSource::new((0..n).collect())
}

async fn collect<I: Send + 'static, T: Send + 'static>(
    rt: Runtime,
    pipe: impl ragpipe::pipeline::pipe::Pipe<I, T> + 'static,
    input: I,
) -> Result<Vec<T>> {
    let (tx, mut rx, _cancel, handle) = rt.spawn(pipe);
    assert!(tx.send(input).await.is_ok());
    drop(tx);
    let mut out = Vec::new();
    while let Some(item) = rx.recv().await {
        out.push(item);
    }
    handle.await?.map(|()| out)
}

// ── Batching ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn batches_by_count_and_flushes_the_rest() -> Result<()> {
    let batches = collect(Runtime::new(), source(7).pipe(Batcher::new(3)), ()).await?;
    assert_eq!(batches, [vec![0, 1, 2], vec![3, 4, 5], vec![6]]);
    Ok(())
}

#[tokio::test]
async fn batches_by_weight() -> Result<()> {
    let items = VecSource::new(vec![4u32, 5, 3, 20, 1, 9, 2]);
    let batcher = Batcher::new(100).max_weight(10, |n: &u32| *n as usize);
    let batches = collect(Runtime::new(), items.pipe(batcher), ()).await?;
    assert_eq!(
        batches,
        [vec![4, 5], vec![3], vec![20], vec![1, 9], vec![2]]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn batches_by_time_since_the_first_item() {
    let batcher = Batcher::new(100).max_wait(Duration::from_millis(100));
    let (tx, mut rx, _cancel, _handle) = Runtime::new().spawn(batcher);
    let start = Instant::now();
    for n in 0..3 {
        tx.send(n).await.unwrap();
        sleep(Duration::from_millis(40)).await;
    }
    assert_eq!(rx.recv().await.unwrap(), [0, 1, 2]);
    assert_eq!(start.elapsed().as_millis() / 10, 12); // sent at 100, read at 120

    // An idle batcher sends nothing.
    assert!(timeout(Duration::from_secs(60), rx.recv()).await.is_err());
}

#[tokio::test]
async fn flatten_undoes_batching() -> Result<()> {
    let pipe = source(7).pipe(Batcher::new(3)).flatten();
    let items = collect(Runtime::new(), pipe, ()).await?;
    assert_eq!(items, (0..7).collect::<Vec<_>>());
    Ok(())
}

// ── Ordered concurrency ─────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn ordered_stage_is_concurrent_and_keeps_order() -> Result<()> {
    let busy = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (b, p) = (busy.clone(), peak.clone());
    let pipe = source(40)
        .try_map("work", move |n| {
            let (busy, peak) = (b.clone(), p.clone());
            async move {
                peak.fetch_max(busy.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                // Earlier items take longer, so completion order is scrambled.
                sleep(Duration::from_millis(u64::from(40 - n) * 7 % 50 + 1)).await;
                busy.fetch_sub(1, Ordering::SeqCst);
                if n % 10 == 3 {
                    Err(Error::pipeline("skip"))
                } else {
                    Ok(n)
                }
            }
        })
        .on_error(|_| ErrorAction::Skip)
        .ordered();
    let rt = Runtime::new().concurrency_stage("work", 8);
    let out = collect(rt, pipe, ()).await?;
    assert_eq!(out, (0..40).filter(|n| n % 10 != 3).collect::<Vec<_>>());
    assert_eq!(peak.load(Ordering::SeqCst), 8);
    Ok(())
}

#[tokio::test]
async fn ordered_stage_stops_on_failure_and_cancel() {
    let failing = source(100)
        .try_map("work", |n| async move {
            if n == 5 {
                return Err(Error::pipeline("boom"));
            }
            sleep(Duration::from_millis(1)).await;
            Ok(n)
        })
        .ordered();
    let rt = Runtime::new().concurrency_stage("work", 4);
    let result = timeout(Duration::from_secs(5), collect(rt, failing, ())).await;
    assert!(matches!(result.unwrap(), Err(Error::Stage { .. })));

    let stuck = source(100)
        .try_map("work", |n| async move {
            if n == 0 {
                std::future::pending::<()>().await;
            }
            Ok(n)
        })
        .ordered();
    let rt = Runtime::new().concurrency_stage("work", 4);
    let (tx, _rx, cancel, handle) = rt.spawn(stuck);
    tx.send(()).await.unwrap();
    sleep(Duration::from_millis(20)).await;
    cancel.cancel();
    let result = timeout(Duration::from_secs(5), handle)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::Cancelled)));
}

// ── Rate limiting ───────────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn limiter_allows_a_burst_then_a_steady_rate() {
    let limiter = RateLimiter::new(10, Duration::from_secs(1));
    let start = Instant::now();
    let mut times = Vec::new();
    for _ in 0..13 {
        limiter.acquire(1).await;
        times.push(start.elapsed().as_millis());
    }
    assert!(times[..10].iter().all(|&t| t == 0));
    assert_eq!(times[10..], [100, 200, 300]);

    // After a quiet period the burst is available again, but no more than that.
    sleep(Duration::from_secs(60)).await;
    let start = Instant::now();
    limiter.acquire(10).await;
    assert_eq!(start.elapsed().as_millis(), 0);
    limiter.acquire(5).await;
    assert_eq!(start.elapsed().as_millis(), 500);
}

#[tokio::test(start_paused = true)]
async fn limiter_accepts_more_than_the_burst() {
    let limiter = RateLimiter::new(10, Duration::from_secs(1)).burst(1);
    let start = Instant::now();
    limiter.acquire(21).await;
    assert_eq!(start.elapsed().as_millis(), 2000);
}

#[tokio::test(start_paused = true)]
async fn rate_limit_is_shared_by_workers_and_counts_retries() -> Result<()> {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let start = Instant::now();
    let pipe = source(5)
        .try_map("embed", move |n| {
            let mut calls = log.lock().unwrap();
            calls.push(start.elapsed().as_millis());
            let first = calls.len() == 1;
            async move {
                if first {
                    Err(Error::pipeline("flaky"))
                } else {
                    Ok(n)
                }
            }
        })
        .with_retry(
            RetryPolicy::new(2)
                .base_delay(Duration::ZERO)
                .retry_if(|_| true),
        )
        .with_rate_limit(RateLimiter::new(1, Duration::from_millis(100)));
    let rt = Runtime::new().concurrency_stage("embed", 4);
    assert_eq!(collect(rt, pipe, ()).await?.len(), 5);
    assert_eq!(*calls.lock().unwrap(), [0, 100, 200, 300, 400, 500]);
    Ok(())
}

// ── Together ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn files_become_ordered_embedded_chunks() -> Result<()> {
    let path = std::env::temp_dir().join(format!("ragpipe_e2e_{}.txt", std::process::id()));
    std::fs::write(&path, "One sentence here. ".repeat(100))?;

    let pipe = TryMapPipe::new("load", Document::from_file::<std::path::PathBuf>)
        .pipe(TextChunker::new(ragpipe::chunk::Chars, 60).overlap(20))
        .pipe(Batcher::new(4).max_weight(200, |c: &Chunk| c.size))
        .try_map_ref("embed", |batch: Arc<Vec<Chunk>>| async move {
            tokio::task::yield_now().await;
            let embed = |c: &Chunk| c.clone().with_embedding(vec![c.size as f32]);
            Ok(batch.iter().map(embed).collect::<Vec<_>>())
        })
        .ordered()
        .flatten();
    let rt = Runtime::new().concurrency_stage("embed", 3);
    let out = collect(rt, pipe, path.clone()).await?;
    std::fs::remove_file(&path)?;

    assert!(out.len() > 30);
    for (i, embedded) in out.iter().enumerate() {
        assert_eq!(embedded.chunk.index, i);
        assert_eq!(embedded.chunk.document_id, path.to_string_lossy());
        assert_eq!(embedded.embedding, [embedded.chunk.size as f32]);
    }
    Ok(())
}
