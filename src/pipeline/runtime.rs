use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::error::{Error, Result};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::{STAGE_CONFIG, StageConfig};
use crate::pipeline::metrics::Metrics;
use crate::pipeline::pipe::{Pipe, StageInfo};

/// Settings for running pipelines. One `Runtime` can spawn several.
///
/// It runs on the current Tokio runtime and has no threads of its own.
pub struct Runtime {
    buffer: usize,
    stage_buffers: HashMap<&'static str, usize>,
    stage_concurrencies: HashMap<&'static str, usize>,
    metrics: Option<Metrics>,
}

impl Runtime {
    /// Channels of 128 items, and one worker for each stage.
    pub fn new() -> Self {
        Self {
            buffer: 128,
            stage_buffers: HashMap::new(),
            stage_concurrencies: HashMap::new(),
            metrics: None,
        }
    }

    /// Default capacity of the channels between stages (minimum 1).
    pub fn buffer(mut self, buffer: usize) -> Self {
        self.buffer = buffer.max(1);
        self
    }

    /// Override the channel buffer size for a specific named stage.
    ///
    /// This applies to the channel feeding *into* the named stage, which for the
    /// first one is the channel of the returned `Sender`. Useful for
    /// tuning backpressure on slow or fast stages without affecting the global
    /// default.
    ///
    /// `map`, `filter` and `inspect` stages all share the names `"map"`,
    /// `"filter"` and `"inspect"`, so an override for those applies to every one
    /// of them. The minimum is 1. A name that no stage has is ignored, with a
    /// warning in the traces.
    pub fn buffer_stage(mut self, stage: &'static str, buffer: usize) -> Self {
        self.stage_buffers.insert(stage, buffer.max(1));
        self
    }

    /// Set the number of concurrent workers for a specific `try_map` or
    /// `try_map_ref` stage.
    ///
    /// When `workers > 1`, items are dispatched to a pool of `workers` async
    /// tasks that all read from the same input channel concurrently. Output
    /// ordering is **not** preserved unless the stage is marked `.ordered()`.
    ///
    /// Only `try_map` and `try_map_ref` stages can have several workers. That
    /// includes `embed_with`, `upsert_into`, `chunk_with` and both ends of
    /// `Incremental`. For other stages, and for names that no stage has, the
    /// setting is ignored, with a warning in the traces.
    pub fn concurrency_stage(mut self, stage: &'static str, workers: usize) -> Self {
        self.stage_concurrencies.insert(stage, workers.max(1));
        self
    }

    /// Count what each stage does. Without this, nothing is measured.
    pub fn metrics(mut self, metrics: &Metrics) -> Self {
        self.metrics = Some(metrics.clone());
        self
    }

    fn make_config(&self) -> StageConfig {
        StageConfig {
            buffers: Arc::new(self.stage_buffers.clone()),
            concurrencies: Arc::new(self.stage_concurrencies.clone()),
            metrics: self.metrics.clone(),
        }
    }

    /// Spawn a pipeline, returning its input, output, cancel token and handle.
    ///
    /// The handle resolves to:
    ///
    /// - `Ok(())` if the pipeline ran to the end, or stopped because its output
    ///   `Receiver` was dropped
    /// - `Err(Error::Cancelled)` if it was cancelled through the token
    /// - any other `Err` if a stage failed
    ///
    /// The output must be drained, otherwise backpressure stalls the pipeline.
    pub fn spawn<I, O, P>(
        &self,
        pipe: P,
    ) -> (
        mpsc::Sender<I>,
        mpsc::Receiver<O>,
        CancelToken,
        JoinHandle<Result<()>>,
    )
    where
        I: Send + 'static,
        O: Send + 'static,
        P: Pipe<I, O> + Send + Sync + 'static,
    {
        let (tx_out, rx_out) = mpsc::channel::<O>(self.buffer);
        let (tx_in, cancel, handle) = self.launch(pipe, tx_out, std::future::ready(()));
        (tx_in, rx_out, cancel, handle)
    }

    /// Spawn a pipeline that ends in a sink (output type `()`).
    ///
    /// Unlike [`Runtime::spawn`], there is no output `Receiver` to drain.
    /// The runtime drains the final channel internally so the caller only needs
    /// to send into `tx` and `await` the returned `JoinHandle`.
    ///
    /// # Returns
    ///
    /// `(Sender<I>, CancelToken, JoinHandle<Result<()>>)`
    ///
    /// # Example
    ///
    /// ```no_run
    /// use ragpipe::pipeline::chain::PipeExt;
    /// use ragpipe::pipeline::runtime::Runtime;
    /// use ragpipe::source::fs::FsSource;
    /// use ragpipe::store::debug::DebugSink;
    ///
    /// #[tokio::main]
    /// async fn main() -> ragpipe::error::Result<()> {
    ///     let pipe = FsSource::new("big.txt").pipe(DebugSink);
    ///
    ///     let rt = Runtime::new().buffer(128);
    ///     let (tx, _cancel, handle) = rt.spawn_sink(pipe);
    ///
    ///     tx.send(()).await.unwrap();
    ///     drop(tx);
    ///
    ///     handle.await??;
    ///     Ok(())
    /// }
    /// ```
    pub fn spawn_sink<I, P>(
        &self,
        pipe: P,
    ) -> (mpsc::Sender<I>, CancelToken, JoinHandle<Result<()>>)
    where
        I: Send + 'static,
        P: Pipe<I, ()> + Send + Sync + 'static,
    {
        let (tx_out, mut rx_out) = mpsc::channel::<()>(self.buffer);
        self.launch(pipe, tx_out, async move {
            while rx_out.recv().await.is_some() {}
        })
    }

    /// Not an error, since one `Runtime` may be shared by different pipelines.
    #[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
    fn warn_about_unused_settings(&self, stages: &[StageInfo]) {
        #[cfg(feature = "tracing")]
        {
            let warn = |setting, stage, reason| {
                tracing::event!(
                    tracing::Level::WARN,
                    event = "ragpipe.setting.unused",
                    setting = setting,
                    stage = stage,
                    reason = reason,
                    "ragpipe.setting.unused"
                );
            };
            for &stage in self.stage_buffers.keys() {
                if !stages.iter().any(|s| s.name == stage) {
                    warn("buffer_stage", stage, "no stage has this name");
                }
            }
            for (&stage, &workers) in &self.stage_concurrencies {
                if !stages.iter().any(|s| s.name == stage) {
                    warn("concurrency_stage", stage, "no stage has this name");
                } else if workers > 1 && !stages.iter().any(|s| s.name == stage && s.workers) {
                    warn(
                        "concurrency_stage",
                        stage,
                        "only try_map stages have workers",
                    );
                }
            }
        }
    }

    /// Run `pipe` on its own task, alongside `drain`.
    fn launch<I, O, P>(
        &self,
        pipe: P,
        tx_out: mpsc::Sender<O>,
        drain: impl Future<Output = ()> + Send + 'static,
    ) -> (mpsc::Sender<I>, CancelToken, JoinHandle<Result<()>>)
    where
        I: Send + 'static,
        O: Send + 'static,
        P: Pipe<I, O> + 'static,
    {
        let stages = pipe.stages();
        self.warn_about_unused_settings(&stages);
        let buffer = self.buffer;
        let first = stages.first().and_then(|s| self.stage_buffers.get(s.name));
        let (tx_in, rx_in) = mpsc::channel::<I>(first.copied().unwrap_or(buffer));
        let cancel = CancelToken::default();
        let cancel_task = cancel.clone();

        #[cfg(feature = "tracing")]
        let span = tracing::info_span!("ragpipe.stage", stage = pipe.stage_name(), buffer = buffer);

        let task = STAGE_CONFIG.scope(self.make_config(), async move {
            let run = pipe.process(rx_in, tx_out, buffer, cancel_task.clone());
            let (result, ()) = tokio::join!(run, drain);
            result?;
            // Stages return `Ok` when cancelled. Internal failures only cancel
            // child tokens, so this one is only ever set from outside.
            if cancel_task.is_cancelled() {
                return Err(Error::Cancelled);
            }
            Ok(())
        });

        #[cfg(feature = "tracing")]
        let task = tracing::Instrument::instrument(task, span);

        (tx_in, cancel, tokio::spawn(task))
    }
}

impl Default for Runtime {
    fn default() -> Self {
        Self::new()
    }
}
