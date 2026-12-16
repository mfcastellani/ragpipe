//! What the built-in stages share: channel access that respects cancellation,
//! and the counters behind `Metrics`.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::mpsc::{Receiver, Sender};

use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::STAGE_CONFIG;
use crate::pipeline::metrics::Counters;

/// A stage's access to the rest of the pipeline. One per worker.
pub(crate) struct StageIo {
    name: &'static str,
    cancel: CancelToken,
    counters: Option<Arc<Counters>>,
    /// Since when the stage has been working, unless it is waiting.
    working_since: Option<Instant>,
}

impl StageIo {
    /// Must be called from `Pipe::process`, where the configuration is set.
    pub fn new(name: &'static str, cancel: &CancelToken) -> Self {
        let counters = STAGE_CONFIG
            .try_with(|config| config.metrics.as_ref().map(|m| m.counters(name)))
            .ok()
            .flatten();
        if let Some(counters) = &counters {
            counters.used.store(true, Ordering::Relaxed);
        }
        let mut io = Self {
            name,
            cancel: cancel.clone(),
            counters,
            working_since: None,
        };
        io.resume();
        io
    }

    /// For another worker of the same stage.
    pub fn for_worker(&self) -> Self {
        let mut io = Self {
            name: self.name,
            cancel: self.cancel.clone(),
            counters: self.counters.clone(),
            working_since: None,
        };
        io.resume();
        io
    }

    /// Await something that is not the stage's own work. `None` means the
    /// pipeline was cancelled.
    pub async fn wait<F: Future>(&mut self, at: &'static str, future: F) -> Option<F::Output> {
        self.pause();
        let result = self.cancel.run_until_cancelled(future).await;
        self.resume();
        if result.is_none() {
            log_cancelled(self.name, at);
        }
        result
    }

    /// Receive the next item. `None` means the stage should stop, either
    /// because the input is exhausted or because the pipeline was cancelled.
    pub async fn recv<T>(&mut self, input: &mut Receiver<T>) -> Option<T> {
        // Not through `wait`: another layer of futures is measurable per item.
        self.pause();
        let item = self.cancel.run_until_cancelled(input.recv()).await;
        self.resume();
        match item {
            Some(item) => {
                let item = item?;
                self.count(|c| &c.received);
                Some(item)
            }
            None => {
                log_cancelled(self.name, "recv");
                None
            }
        }
    }

    /// Send an item downstream. `false` means the stage should stop, either
    /// because downstream is closed or because the pipeline was cancelled.
    pub async fn send<T>(&mut self, output: &Sender<T>, item: T) -> bool {
        self.pause();
        let sent = self.cancel.run_until_cancelled(output.send(item)).await;
        self.resume();
        match sent {
            Some(Ok(())) => {
                self.count(|c| &c.sent);
                true
            }
            Some(Err(_)) => {
                #[cfg(feature = "tracing")]
                tracing::event!(
                    tracing::Level::INFO,
                    event = "ragpipe.downstream.closed",
                    stage = self.name,
                    "ragpipe.downstream.closed"
                );
                false
            }
            None => {
                log_cancelled(self.name, "send");
                false
            }
        }
    }

    #[inline]
    pub fn count(&self, counter: impl Fn(&Counters) -> &AtomicU64) {
        if let Some(counters) = &self.counters {
            counter(counters).fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn pause(&mut self) {
        if let (Some(counters), Some(since)) = (&self.counters, self.working_since.take()) {
            let nanos = since.elapsed().as_nanos() as u64;
            counters.busy_nanos.fetch_add(nanos, Ordering::Relaxed);
        }
    }

    /// Start counting time as work again. Only needed after dropping a `wait`
    /// before it ended.
    pub fn resume(&mut self) {
        if self.counters.is_some() && self.working_since.is_none() {
            self.working_since = Some(Instant::now());
        }
    }
}

impl Drop for StageIo {
    fn drop(&mut self) {
        self.pause();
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
