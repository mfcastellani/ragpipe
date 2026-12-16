use std::sync::Arc;
use std::time::Duration;

use ragpipe::error::{Error, Result};
use ragpipe::pipeline::dead_letter::DeadLetter;
use ragpipe::prelude::*;
use tokio::sync::mpsc::{self, Receiver};

/// Fails for multiples of 3, with another message for multiples of 10.
async fn check(n: u32) -> Result<u32> {
    match n {
        n if n % 10 == 0 => Err(Error::pipeline("fatal")),
        n if n % 3 == 0 => Err(Error::pipeline("bad")),
        n => Ok(n),
    }
}

async fn collect<T>(mut rx: Receiver<T>) -> Vec<T> {
    let mut items = Vec::new();
    while let Some(item) = rx.recv().await {
        items.push(item);
    }
    items
}

#[tokio::test]
async fn failed_items_go_to_the_channel_and_the_others_go_on() {
    for workers in [1, 4] {
        let (failed, letters) = mpsc::channel(1);
        let retry = RetryPolicy::new(3)
            .base_delay(Duration::ZERO)
            .retry_if(|e| e.to_string().contains("bad"));
        let pipeline = TryMapPipe::new("check", check)
            .with_retry(retry)
            .ordered()
            .dead_letters(failed);
        let rt = Runtime::new().concurrency_stage("check", workers);
        let (tx, rx, _cancel, handle) = rt.spawn(pipeline);
        let letters = tokio::spawn(collect(letters));
        for n in 1..=10 {
            tx.send(n).await.unwrap();
        }
        drop(tx);
        assert_eq!(collect(rx).await, [1, 2, 4, 5, 7, 8]);
        handle.await.unwrap().unwrap();

        // The channel closes with the pipeline, so this ends.
        let mut letters: Vec<DeadLetter<u32>> = letters.await.unwrap();
        letters.sort_by_key(|letter| letter.item);
        let letters: Vec<_> = letters
            .iter()
            .map(|l| (l.stage, l.item, l.attempts, l.error.to_string()))
            .collect();
        let bad = "pipeline error: bad".to_string();
        let expected = [
            ("check", 3, 3, bad.clone()),
            ("check", 6, 3, bad.clone()),
            ("check", 9, 3, bad),
            ("check", 10, 1, "pipeline error: fatal".to_string()),
        ];
        assert_eq!(letters, expected);
    }
}

#[tokio::test]
async fn by_reference_items_need_no_clone() {
    struct NotClone(u32);
    let (failed, letters) = mpsc::channel(8);
    let pipeline = TryMapPipe::by_ref("check", |n: Arc<NotClone>| async move { check(n.0).await })
        .dead_letters(failed)
        .map(|_| ());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    tx.send(NotClone(3)).await.unwrap();
    tx.send(NotClone(4)).await.unwrap();
    drop(tx);
    handle.await.unwrap().unwrap();
    let letters: Vec<DeadLetter<Arc<NotClone>>> = collect(letters).await;
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].item.0, 3);
}

#[tokio::test]
async fn the_error_handler_decides_first() {
    let (failed, letters) = mpsc::channel(8);
    let pipeline = TryMapPipe::new("check", check)
        .map(|n| n)
        .try_map("again", |n: u32| async move { check(n * 3).await })
        .on_error(|ctx| match ctx.error.to_string() {
            e if e.contains("fatal") => ErrorAction::Fail(Error::pipeline("stop")),
            _ => ErrorAction::Retry,
        })
        .dead_letters(failed);
    let (tx, rx, _cancel, handle) = Runtime::new().spawn(pipeline);
    let feed = tokio::spawn(async move {
        tx.send(1).await.unwrap(); // 3: a dead letter, with no attempts left
    });
    feed.await.unwrap();
    assert!(collect(rx).await.is_empty());
    handle.await.unwrap().unwrap();
    assert_eq!(collect(letters).await.len(), 1);

    let (failed, letters) = mpsc::channel::<DeadLetter<u32>>(8);
    let pipeline = TryMapPipe::new("check", check)
        .on_error(|_| ErrorAction::Fail(Error::pipeline("stop")))
        .dead_letters(failed);
    let (tx, _rx, _cancel, handle) = Runtime::new().spawn(pipeline);
    tx.send(10).await.unwrap();
    assert!(
        handle
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stop")
    );
    assert!(collect(letters).await.is_empty());
}

#[tokio::test]
async fn without_a_receiver_failures_stop_the_pipeline() {
    let (failed, letters) = mpsc::channel(8);
    drop(letters);
    let pipeline = TryMapPipe::new("check", check).dead_letters(failed);
    let (tx, _rx, _cancel, handle) = Runtime::new().spawn(pipeline);
    tx.send(3).await.unwrap();
    let error = handle.await.unwrap().unwrap_err().to_string();
    assert!(
        error.contains("`check`") && error.contains("bad"),
        "{error}"
    );
}

#[tokio::test]
async fn cancellation_works_while_the_channel_is_full() {
    let (failed, _letters) = mpsc::channel(1);
    let pipeline = TryMapPipe::new("check", check).dead_letters(failed);
    let (tx, _rx, cancel, handle) = Runtime::new().spawn(pipeline);
    for _ in 0..3 {
        tx.send(3).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!handle.is_finished());
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(1), handle).await;
    assert!(result.unwrap().unwrap().unwrap_err().is_cancelled());
}

/// Fails if the batch has a multiple of 10. Returns the batch.
async fn check_batch(batch: Arc<Vec<u32>>) -> Result<Vec<u32>> {
    match batch.iter().any(|n| n % 10 == 0) {
        true => Err(Error::pipeline("bad")),
        false => Ok(batch.to_vec()),
    }
}

#[tokio::test]
async fn batches_are_split_around_bad_items() {
    for workers in [1, 4] {
        let (failed, letters) = mpsc::channel(64);
        let stage = TryMapPipe::by_batch("check", check_batch)
            .ordered()
            .dead_letters(failed);
        let pipeline = Batcher::new(16).pipe(stage).flatten();
        let rt = Runtime::new().concurrency_stage("check", workers);
        let (tx, rx, _cancel, handle) = rt.spawn(pipeline);
        let feed = async {
            for n in 1..=100u32 {
                tx.send(n).await.unwrap();
            }
            drop(tx);
        };
        let ((), good) = tokio::join!(feed, collect(rx));
        handle.await.unwrap().unwrap();
        let expected: Vec<_> = (1..=100).filter(|n| n % 10 != 0).collect();
        assert_eq!(good, expected, "in order, with {workers} workers");
        let letters: Vec<DeadLetter<Arc<Vec<u32>>>> = collect(letters).await;
        let mut bad: Vec<_> = letters.iter().flat_map(|l| l.item.to_vec()).collect();
        bad.sort();
        assert_eq!(bad, (1..=10).map(|n| n * 10).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn batches_are_split_only_when_it_may_help() {
    use std::sync::atomic::{AtomicU32, Ordering};

    // (retryable, handler, calls for a batch of 4 with a bad item, items out)
    type Handler = fn() -> ErrorAction;
    let skip: Handler = || ErrorAction::Skip;
    let default: Handler = || ErrorAction::Default;
    let fail: Handler = || ErrorAction::Fail(Error::pipeline("stop"));
    for (retryable, handler, dead, calls, out) in [
        (false, skip, false, 5, 3),
        (false, default, true, 5, 3),
        (true, skip, false, 1, 0),
        (true, default, true, 2, 0), // out of attempts: the server is down
        (false, default, false, 1, 0), // stops the pipeline
        (false, fail, true, 1, 0),
    ] {
        let count = Arc::new(AtomicU32::new(0));
        let counter = count.clone();
        let stage = TryMapPipe::by_batch("check", move |batch| {
            counter.fetch_add(1, Ordering::SeqCst);
            check_batch(batch)
        })
        .with_retry(RetryPolicy::new(2).retry_if(move |_| retryable))
        .on_error(move |_| handler());
        let (failed, _letters) = mpsc::channel(8);
        let rt = Runtime::new();
        let (tx, rx, _cancel, _handle) = match dead {
            true => rt.spawn(stage.dead_letters(failed)),
            false => rt.spawn(stage),
        };
        tx.send(vec![10, 11, 12, 13]).await.unwrap();
        drop(tx);
        assert_eq!(collect(rx).await.concat().len(), out);
        assert_eq!(count.load(Ordering::SeqCst), calls);
    }
}
