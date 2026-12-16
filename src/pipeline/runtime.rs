use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::error::{Error, Result};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::{STAGE_CONFIG, StageConfig};
use crate::pipeline::pipe::Pipe;

pub struct Runtime {
    buffer: usize,
    stage_buffers: HashMap<&'static str, usize>,
    stage_concurrencies: HashMap<&'static str, usize>,
}

impl Runtime {
    pub fn new() -> Self {
        Self {
            buffer: 128,
            stage_buffers: HashMap::new(),
            stage_concurrencies: HashMap::new(),
        }
    }

    /// Default capacity of the channels between stages (minimum 1).
    pub fn buffer(mut self, buffer: usize) -> Self {
        self.buffer = buffer.max(1);
        self
    }

    /// Override the intermediate channel buffer size for a specific named stage.
    ///
    /// This applies to the channel feeding *into* the named stage. Useful for
    /// tuning backpressure on slow or fast stages without affecting the global
    /// default.
    ///
    /// `map`, `filter` and `inspect` stages all share the names `"map"`,
    /// `"filter"` and `"inspect"`, so an override for those applies to every one
    /// of them. The minimum is 1.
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
    /// This setting has no effect on `map`, `filter`, `inspect`, or custom
    /// [`Pipe`] implementations — only `try_map` and `try_map_ref` stages read
    /// the concurrency configuration.
    pub fn concurrency_stage(mut self, stage: &'static str, workers: usize) -> Self {
        self.stage_concurrencies.insert(stage, workers.max(1));
        self
    }

    fn make_config(&self) -> StageConfig {
        StageConfig {
            buffers: Arc::new(self.stage_buffers.clone()),
            concurrencies: Arc::new(self.stage_concurrencies.clone()),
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
        let (tx_in, rx_in) = mpsc::channel::<I>(self.buffer);
        let buffer = self.buffer;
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
