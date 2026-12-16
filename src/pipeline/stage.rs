//! Cancellation-aware channel helpers shared by the built-in stages.

use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{Receiver, Sender};

use crate::pipeline::cancel::CancelToken;

/// Receive the next item. `None` means the stage should stop, either because
/// the input is exhausted or because the pipeline was cancelled.
pub(crate) async fn recv<T>(
    input: &mut Receiver<T>,
    cancel: &CancelToken,
    stage: &'static str,
) -> Option<T> {
    match cancel.run_until_cancelled(input.recv()).await {
        Some(item) => item,
        None => {
            log_cancelled(stage, "recv");
            None
        }
    }
}

/// Send an item downstream. `false` means the stage should stop, either because
/// downstream is closed or because the pipeline was cancelled.
pub(crate) async fn send<T>(
    output: &Sender<T>,
    item: T,
    cancel: &CancelToken,
    stage: &'static str,
) -> bool {
    match cancel.run_until_cancelled(output.send(item)).await {
        Some(Ok(())) => true,
        Some(Err(_)) => {
            #[cfg(feature = "tracing")]
            tracing::event!(
                tracing::Level::INFO,
                event = "ragpipe.downstream.closed",
                stage = stage,
                "ragpipe.downstream.closed"
            );
            false
        }
        None => {
            log_cancelled(stage, "send");
            false
        }
    }
}

#[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
pub(crate) fn log_cancelled(stage: &'static str, at: &'static str) {
    #[cfg(feature = "tracing")]
    tracing::event!(
        tracing::Level::DEBUG,
        event = "ragpipe.cancelled",
        stage = stage,
        where_ = at,
        "ragpipe.cancelled"
    );
}

/// Call after sending an item whose processing began at `started`.
///
/// A send queues the receiving stage on the sender's own worker thread, in a
/// slot other threads cannot steal from. If this stage then keeps the thread
/// busy with CPU work, the receiver is stuck behind it. Yielding after slow
/// items lets both run in parallel; fast items skip the cost.
pub(crate) async fn yield_if_slow(started: Instant) {
    const SLOW: Duration = Duration::from_micros(100);
    if started.elapsed() < SLOW {
        return;
    }
    // Not `tokio::task::yield_now`: that parks the task on this thread until it
    // runs out of work. Waking ourselves puts it on the stealable queue.
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}
