//! Counters for each stage of a pipeline.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Collects what each stage did. Attach it with
/// [`Runtime::metrics`](crate::pipeline::runtime::Runtime::metrics) and read it
/// at any time, also while the pipeline runs.
///
/// Clones share the same counters. So do pipelines that get the same `Metrics`,
/// and stages with the same name: every `map` of a pipeline counts as one.
///
/// Custom [`Pipe`](crate::pipeline::pipe::Pipe)s are not counted.
///
/// ```
/// use ragpipe::pipeline::metrics::Metrics;
/// use ragpipe::pipeline::runtime::Runtime;
///
/// let metrics = Metrics::new();
/// let rt = Runtime::new().metrics(&metrics);
/// // ... run a pipeline ...
/// for stage in metrics.snapshot() {
///     println!("{}: {} in, busy {:?}", stage.stage, stage.received, stage.busy);
/// }
/// ```
#[derive(Clone, Default)]
pub struct Metrics {
    /// From the last stage of the pipeline to the first.
    stages: Arc<Mutex<Vec<Arc<Counters>>>>,
}

/// What one stage did so far. See [`Metrics::snapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StageMetrics {
    /// Name of the stage.
    pub stage: &'static str,
    /// Items taken from the previous stage.
    pub received: u64,
    /// Items passed to the next stage. A batch that was split counts once for
    /// each part.
    pub sent: u64,
    /// Time spent working, added up over all workers.
    ///
    /// Waiting for input, for room in the output, for a rate limit or for the
    /// next attempt is not work. The stage whose busy time is closest to the
    /// elapsed time, multiplied by its workers, is the bottleneck.
    pub busy: Duration,
    /// Attempts that failed, in `try_map` stages.
    pub errors: u64,
    /// Attempts made after a failure.
    pub retries: u64,
    /// Items dropped by an `on_error` handler.
    pub skipped: u64,
    /// Items sent to a dead-letter channel.
    pub dead_letters: u64,
}

impl Metrics {
    /// No counters yet: stages add theirs when a pipeline runs.
    pub fn new() -> Self {
        Self::default()
    }

    /// The current values, in pipeline order.
    pub fn snapshot(&self) -> Vec<StageMetrics> {
        let stages = self.stages.lock().unwrap();
        let used = stages.iter().rev().filter(|c| c.used.load(RELAXED));
        used.map(|c| c.read()).collect()
    }

    /// The counters of `stage`, which takes its place in the order on the first
    /// call.
    pub(crate) fn counters(&self, stage: &'static str) -> Arc<Counters> {
        let mut stages = self.stages.lock().unwrap();
        if let Some(found) = stages.iter().find(|c| c.stage == stage) {
            return Arc::clone(found);
        }
        let new = Arc::new(Counters {
            stage,
            ..Counters::default()
        });
        stages.push(Arc::clone(&new));
        new
    }
}

/// The counters are independent, so no ordering between them is needed.
const RELAXED: Ordering = Ordering::Relaxed;

#[derive(Default)]
pub(crate) struct Counters {
    stage: &'static str,
    /// Set by stages that count. Custom ones only have a place in the order.
    pub used: AtomicBool,
    pub received: AtomicU64,
    pub sent: AtomicU64,
    pub busy_nanos: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
    pub skipped: AtomicU64,
    pub dead_letters: AtomicU64,
}

impl Counters {
    fn read(&self) -> StageMetrics {
        StageMetrics {
            stage: self.stage,
            received: self.received.load(RELAXED),
            sent: self.sent.load(RELAXED),
            busy: Duration::from_nanos(self.busy_nanos.load(RELAXED)),
            errors: self.errors.load(RELAXED),
            retries: self.retries.load(RELAXED),
            skipped: self.skipped.load(RELAXED),
            dead_letters: self.dead_letters.load(RELAXED),
        }
    }
}
