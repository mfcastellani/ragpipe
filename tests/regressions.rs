//! Regression tests for defects fixed in 0.2.0.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ragpipe::chunk::bytes::ByteChunker;
use ragpipe::error::{Error, Result};
use ragpipe::pipeline::cancel::CancelToken;
use ragpipe::pipeline::chain::PipeExt;
use ragpipe::pipeline::retry::RetryPolicy;
use ragpipe::pipeline::runtime::Runtime;
use ragpipe::source::fs::FsSource;
use tokio::time::{sleep, timeout};

mod common;
use common::{CollectSink, VecSource};

const PROMPT: Duration = Duration::from_secs(2);

fn source(n: u32) -> VecSource<u32> {
    VecSource::new((0..n).collect())
}

// ── Cancellation ────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_racing_with_cancelled_is_never_lost() {
    for _ in 0..20_000 {
        let token = CancelToken::default();
        let waiter = token.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let handle = tokio::spawn(async move {
            started_tx.send(()).unwrap();
            waiter.cancelled().await;
        });
        started_rx.recv().unwrap();
        token.cancel();
        timeout(Duration::from_secs(10), handle)
            .await
            .expect("cancellation was lost")
            .unwrap();
    }
}

#[tokio::test]
async fn cancel_stops_stages_blocked_on_an_undrained_output() {
    for workers in [1, 4] {
        let pipe = source(100)
            .map(|x| x)
            .filter(|_| true)
            .inspect(|_| {})
            .try_map("last", |x| async move { Ok::<_, Error>(x) });
        let rt = Runtime::new().buffer(1).concurrency_stage("last", workers);
        let (tx, _rx, cancel, handle) = rt.spawn(pipe);
        tx.send(()).await.unwrap();
        sleep(Duration::from_millis(30)).await;

        cancel.cancel();
        let result = timeout(PROMPT, handle).await.expect("hung").unwrap();
        assert!(matches!(result, Err(Error::Cancelled)));
    }
}

#[tokio::test]
async fn cancel_interrupts_a_call_in_flight() {
    for workers in [1, 4] {
        let pipe = source(10).try_map("embed", |x| async move {
            sleep(Duration::from_secs(60)).await;
            Ok::<_, Error>(x)
        });
        let rt = Runtime::new().concurrency_stage("embed", workers);
        let (tx, _rx, cancel, handle) = rt.spawn(pipe);
        tx.send(()).await.unwrap();
        sleep(Duration::from_millis(30)).await;

        cancel.cancel();
        timeout(PROMPT, handle)
            .await
            .expect("hung")
            .unwrap()
            .unwrap_err();
    }
}

#[tokio::test]
async fn aborting_the_handle_stops_every_stage() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let pipe = source(100_000)
        .try_map("work", move |x| {
            seen.fetch_add(1, Ordering::SeqCst);
            async move {
                sleep(Duration::from_millis(1)).await;
                Ok::<_, Error>(x)
            }
        })
        .map(|x| x)
        .map(|_| ());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();
    sleep(Duration::from_millis(30)).await;

    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
    sleep(Duration::from_millis(30)).await;
    let after_abort = calls.load(Ordering::SeqCst);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), after_abort);
}

// ── Failures ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn items_already_past_a_failed_stage_are_still_stored() {
    let stored = Arc::new(Mutex::new(Vec::new()));
    let pipe = source(10)
        .try_map("embed", |x| async move {
            if x == 5 {
                Err(Error::pipeline("boom"))
            } else {
                Ok(x)
            }
        })
        .try_map("slow", |x| async move {
            sleep(Duration::from_millis(5)).await;
            Ok::<_, Error>(x)
        })
        .pipe::<(), _>(CollectSink::new(stored.clone()));
    let (tx, cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();

    let err = handle.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Stage { stage: "embed", .. }), "{err}");
    assert_eq!(*stored.lock().unwrap(), [0, 1, 2, 3, 4]);
    assert!(
        !cancel.is_cancelled(),
        "failures must not look like cancels"
    );
}

#[tokio::test]
async fn downstream_failure_interrupts_upstream_work() {
    let pipe = source(10)
        .try_map("embed", |x| async move {
            if x > 0 {
                sleep(Duration::from_secs(60)).await;
            }
            Ok::<_, Error>(x)
        })
        .try_map("store", |_| async {
            Err::<(), _>(Error::pipeline("db down"))
        });
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();

    let result = timeout(PROMPT, handle).await.expect("hung").unwrap();
    assert!(matches!(result, Err(Error::Stage { stage: "store", .. })));
}

#[tokio::test]
async fn worker_panic_stops_the_other_workers() {
    let done = Arc::new(AtomicUsize::new(0));
    let counter = done.clone();
    let pipe = source(200).try_map("embed", move |x| {
        let counter = counter.clone();
        async move {
            assert!(x != 0, "boom");
            sleep(Duration::from_millis(5)).await;
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(())
        }
    });
    let rt = Runtime::new().concurrency_stage("embed", 4);
    let (tx, _cancel, handle) = rt.spawn_sink(pipe);
    tx.send(()).await.unwrap();

    assert!(matches!(handle.await.unwrap(), Err(Error::Join(_))));
    assert!(done.load(Ordering::SeqCst) < 10);
}

#[tokio::test]
async fn upstream_panic_reaches_the_handle() {
    let pipe = source(1).map(|_| panic!("boom")).map(|()| ());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();
    assert!(handle.await.unwrap_err().is_panic());
}

// ── Throughput and retries ──────────────────────────────────────────────────

/// Both stages must be inside their closure at once for either to proceed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cpu_bound_stages_run_in_parallel() -> Result<()> {
    let inside = Arc::new(AtomicUsize::new(0));
    let met = Arc::new(AtomicUsize::new(0));
    let rendezvous = {
        let (inside, met) = (inside.clone(), met.clone());
        move |x: u32| {
            inside.fetch_add(1, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_millis(100);
            while Instant::now() < deadline {
                if inside.load(Ordering::SeqCst) == 2 {
                    met.fetch_add(1, Ordering::SeqCst);
                    while Instant::now() < deadline {
                        std::hint::spin_loop();
                    }
                }
            }
            inside.fetch_sub(1, Ordering::SeqCst);
            x
        }
    };
    let pipe = source(5)
        .map(rendezvous.clone())
        .map(rendezvous)
        .map(|_| ());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();
    handle.await??;
    assert!(met.load(Ordering::SeqCst) > 0, "stages never overlapped");
    Ok(())
}

#[tokio::test]
async fn try_map_ref_can_hold_the_item_across_await() -> Result<()> {
    struct NotClone(Vec<u8>);
    async fn embed(item: &NotClone) -> Result<usize> {
        tokio::task::yield_now().await;
        Ok(item.0.len())
    }

    let pipe = source(3)
        .map(|n| NotClone(vec![0; n as usize]))
        .try_map_ref("embed", |item| async move { embed(&item).await });
    let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(pipe);
    tx.send(()).await.unwrap();
    let mut lens = Vec::new();
    while let Some(len) = rx.recv().await {
        lens.push(len);
    }
    handle.await??;
    assert_eq!(lens, [0, 1, 2]);
    Ok(())
}

#[tokio::test]
async fn try_map_only_clones_when_it_may_retry() -> Result<()> {
    struct Counted(Arc<AtomicUsize>);
    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Ordering::SeqCst);
            Self(self.0.clone())
        }
    }

    let clones = Arc::new(AtomicUsize::new(0));
    let counter = clones.clone();
    let pipe = source(5)
        .map(move |_| Counted(counter.clone()))
        .try_map("store", |_| async { Ok(()) });
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
    tx.send(()).await.unwrap();
    handle.await??;
    assert_eq!(clones.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Debug)]
struct HttpError {
    status: u16,
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "http status {}", self.status)
    }
}

impl std::error::Error for HttpError {}

#[tokio::test]
async fn retry_if_can_inspect_external_errors() {
    for (status, expected_attempts) in [(429, 3), (400, 1)] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let counter = attempts.clone();
        let pipe = source(1)
            .try_map("embed", move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
                async move { Err::<(), _>(Error::external(HttpError { status })) }
            })
            .with_retry(
                RetryPolicy::new(3)
                    .base_delay(Duration::from_millis(1))
                    .retry_if(|e| {
                        e.downcast_ref::<HttpError>()
                            .is_some_and(|e| e.status == 429)
                    }),
            );
        let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipe);
        tx.send(()).await.unwrap();

        let err = handle.await.unwrap().unwrap_err();
        assert_eq!(attempts.load(Ordering::SeqCst), expected_attempts);
        // Still reachable through the stage wrapper.
        assert_eq!(err.downcast_ref::<HttpError>().unwrap().status, status);
    }
}

// ── Sources, chunking and configuration ─────────────────────────────────────

#[tokio::test]
async fn fs_source_is_idle_without_a_trigger() -> Result<()> {
    // The path does not exist, so any attempt to read it would be an error.
    let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(FsSource::new("/nonexistent/ragpipe"));
    drop(tx);
    assert!(rx.recv().await.is_none());
    handle.await?
}

#[tokio::test]
async fn file_chunks_are_valid_utf8_across_reads() -> Result<()> {
    let text = "ação útil não é opção 🦀 ".repeat(50);
    let path = std::env::temp_dir().join(format!("ragpipe_utf8_{}.txt", std::process::id()));
    std::fs::write(&path, &text)?;

    let pipe = FsSource::new(path.to_string_lossy())
        .read_chunk_bytes(7)
        .pipe::<Bytes, _>(ByteChunker::new(16));
    let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(pipe);
    tx.send(()).await.unwrap();
    let mut joined = String::new();
    while let Some(chunk) = rx.recv().await {
        assert!(chunk.len() <= 16);
        joined.push_str(std::str::from_utf8(&chunk).expect("chunk split a character"));
    }
    handle.await??;
    std::fs::remove_file(&path)?;
    assert_eq!(joined, text);
    Ok(())
}

#[tokio::test]
async fn zero_sizes_are_clamped_instead_of_panicking() -> Result<()> {
    let pipe = VecSource::new(vec![Bytes::from_static(b"abc")])
        .pipe::<Bytes, _>(ByteChunker::new(0))
        .map(|_| ());
    let rt = Runtime::new().buffer(0).buffer_stage("byte_chunker", 0);
    let (tx, _cancel, handle) = rt.spawn_sink(pipe);
    tx.send(()).await.unwrap();
    handle.await?
}
