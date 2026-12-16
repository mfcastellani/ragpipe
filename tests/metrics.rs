use std::time::Duration;

use ragpipe::error::Error;
use ragpipe::pipeline::adapters_try::TryMapPipe;
use ragpipe::pipeline::metrics::StageMetrics;
use ragpipe::pipeline::retry::ErrorAction;
use ragpipe::prelude::*;
use tokio::sync::mpsc;

fn find(metrics: &Metrics, stage: &str) -> StageMetrics {
    let stages = metrics.snapshot();
    stages.into_iter().find(|s| s.stage == stage).unwrap()
}

#[tokio::test]
async fn counts_every_outcome_in_pipeline_order() {
    for workers in [1, 3] {
        let metrics = Metrics::new();
        let (failed, mut letters) = mpsc::channel(100);
        let pipeline = TryMapPipe::new("load", |n: u32| async move { Ok(n) })
            .filter(|n| n % 2 == 0)
            .try_map("work", |n| async move {
                match n % 10 {
                    4 | 6 => Err(Error::pipeline("bad")),
                    _ => Ok(n),
                }
            })
            .with_retry(
                RetryPolicy::new(3)
                    .base_delay(Duration::ZERO)
                    .retry_if(|_| true),
            )
            .dead_letters(failed)
            .try_map("last", |n: u32| async move {
                match n % 10 {
                    8 => Err(Error::pipeline("skip me")),
                    _ => Ok(n),
                }
            })
            .on_error(|_| ErrorAction::Skip)
            .pipe(Batcher::new(4))
            .map(|_| ());
        let rt = Runtime::new()
            .metrics(&metrics)
            .concurrency_stage("work", workers);
        assert!(metrics.snapshot().is_empty());
        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
        for n in 0..100 {
            tx.send(n).await.unwrap();
        }
        drop(tx);
        handle.await.unwrap().unwrap();
        let mut dead = 0;
        while letters.recv().await.is_some() {
            dead += 1;
        }
        assert_eq!(dead, 20);

        let stages: Vec<_> = metrics.snapshot().iter().map(|s| s.stage).collect();
        assert_eq!(stages, ["load", "filter", "work", "last", "batch", "map"]);
        let filter = find(&metrics, "filter");
        assert_eq!((filter.received, filter.sent), (100, 50));
        let work = find(&metrics, "work");
        assert_eq!((work.received, work.sent), (50, 30));
        assert_eq!((work.errors, work.retries, work.dead_letters), (60, 40, 20));
        let last = find(&metrics, "last");
        assert_eq!((last.received, last.sent, last.skipped), (30, 20, 10));
        let batch = find(&metrics, "batch");
        assert_eq!((batch.received, batch.sent), (20, 5));
    }
}

#[tokio::test]
async fn busy_time_shows_the_bottleneck() {
    let metrics = Metrics::new();
    let sleep = |ms| tokio::time::sleep(Duration::from_millis(ms));
    let limiter = RateLimiter::new(1, Duration::from_millis(30));
    let pipeline = TryMapPipe::new("fast", move |n: u32| async move {
        sleep(1).await;
        Ok(n)
    })
    .try_map("slow", move |n| async move {
        sleep(20).await;
        Ok(n)
    })
    .try_map("limited", |_| async { Ok(()) })
    .with_rate_limit(limiter);
    let rt = Runtime::new().metrics(&metrics).buffer(1);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
    for n in 0..10 {
        tx.send(n).await.unwrap();
    }
    // Readable while it runs.
    assert!(find(&metrics, "fast").received > 0);
    drop(tx);
    handle.await.unwrap().unwrap();

    let busy = |stage| find(&metrics, stage).busy;
    assert!(
        busy("slow") >= Duration::from_millis(200),
        "{:?}",
        busy("slow")
    );
    // Waiting for room, for input or for the limiter is not work.
    assert!(
        busy("fast") < Duration::from_millis(100),
        "{:?}",
        busy("fast")
    );
    assert!(
        busy("limited") < Duration::from_millis(50),
        "{:?}",
        busy("limited")
    );
}

#[cfg(feature = "ndjson")]
#[tokio::test]
async fn counts_sources_and_decoders() {
    use ragpipe::chunk::bytes::ByteChunker;
    use ragpipe::ndjson::NdjsonDecoder;
    use ragpipe::source::fs::FsSource;

    let metrics = Metrics::new();
    let pipeline = FsSource::new("mocks/data.ndjson")
        .pipe(ByteChunker::new(16))
        .pipe(NdjsonDecoder::<serde_json::Value>::new().allow_empty_lines(true))
        .map(|_| ());
    let (tx, _cancel, handle) = Runtime::new().metrics(&metrics).spawn_sink(pipeline);
    tx.send(()).await.unwrap();
    drop(tx);
    handle.await.unwrap().unwrap();
    let [source, chunker, decoder, map] = &metrics.snapshot()[..] else {
        panic!("{:?}", metrics.snapshot());
    };
    assert_eq!((source.received, source.sent), (1, 1));
    assert_eq!(decoder.received, chunker.sent);
    assert!(decoder.sent > 0);
    assert_eq!(map.received, decoder.sent);
}
