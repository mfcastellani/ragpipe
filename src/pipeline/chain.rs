use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc::{self, Sender};
use tokio::task::JoinSet;
#[cfg(feature = "tracing")]
use tracing::Instrument;

use crate::error::Result;
use crate::pipeline::adapters::{FilterPipe, FlattenPipe, InspectPipe, MapPipe};
use crate::pipeline::adapters_try::{ByRef, TryMapPipe};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::STAGE_CONFIG;
use crate::pipeline::dead_letter::DeadLetter;
use crate::pipeline::pipe::{Pipe, StageInfo};
use crate::pipeline::rate_limit::RateLimiter;
use crate::pipeline::retry::{ErrorAction, ErrorContext, RetryPolicy};

/// Two stages, one feeding the other. Created by the methods of [`PipeExt`].
pub struct Chain<A, B, M> {
    // Shared because the upstream half runs on its own task.
    a: Arc<A>,
    b: B,
    _m: PhantomData<fn() -> M>,
}

impl<A, B, M> Chain<A, B, M> {
    /// Send the output of `a` to `b`.
    pub fn new(a: A, b: B) -> Self {
        Self {
            a: Arc::new(a),
            b,
            _m: PhantomData,
        }
    }
}

/// Options for the last stage, when it is a `try_map` or `try_map_ref`.
impl<A, F, K, D, M> Chain<A, TryMapPipe<F, K, D>, M> {
    /// See [`TryMapPipe::with_retry`].
    pub fn with_retry(mut self, policy: RetryPolicy) -> Self {
        self.b = self.b.with_retry(policy);
        self
    }

    /// See [`TryMapPipe::on_error`].
    pub fn on_error<H>(mut self, handler: H) -> Self
    where
        H: for<'a> Fn(ErrorContext<'a>) -> ErrorAction + Send + Sync + 'static,
    {
        self.b = self.b.on_error(handler);
        self
    }

    /// See [`TryMapPipe::with_rate_limit`].
    pub fn with_rate_limit(mut self, limiter: RateLimiter) -> Self {
        self.b = self.b.with_rate_limit(limiter);
        self
    }

    /// See [`TryMapPipe::ordered`].
    pub fn ordered(mut self) -> Self {
        self.b = self.b.ordered();
        self
    }

    /// See [`TryMapPipe::dead_letters`].
    pub fn dead_letters<T>(
        self,
        channel: Sender<DeadLetter<T>>,
    ) -> Chain<A, TryMapPipe<F, K, Sender<DeadLetter<T>>>, M> {
        Chain {
            a: self.a,
            b: self.b.dead_letters(channel),
            _m: PhantomData,
        }
    }
}

#[async_trait]
impl<I, M, O, A, B> Pipe<I, O> for Chain<A, B, M>
where
    I: Send + 'static,
    M: Send + 'static,
    O: Send + 'static,
    A: Pipe<I, M> + Send + Sync + 'static,
    B: Pipe<M, O> + Send + Sync,
{
    fn stage_name(&self) -> &'static str {
        "chain"
    }

    fn stages(&self) -> Vec<StageInfo> {
        let mut stages = self.a.stages();
        stages.extend(self.b.stages());
        stages
    }

    async fn process(
        &self,
        input: mpsc::Receiver<I>,
        output: mpsc::Sender<O>,
        buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let config = STAGE_CONFIG.try_with(Clone::clone).unwrap_or_default();
        let buf = config.buffer_for(self.b.stage_name(), buffer);
        let (tx_mid, rx_mid) = mpsc::channel::<M>(buf);

        // Cancelled if downstream fails. Being a child token, it leaves stages
        // further downstream free to finish the items they already have.
        let upstream_cancel = cancel.child_token();

        // Stages are known from the last to the first. A nested chain, named
        // "chain", registers its own.
        if let Some(metrics) = &config.metrics {
            for stage in [self.b.stage_name(), self.a.stage_name()] {
                if stage != "chain" {
                    metrics.counters(stage);
                }
            }
        }

        let a = Arc::clone(&self.a);
        let left_cancel = upstream_cancel.clone();
        let left = STAGE_CONFIG.scope(config, async move {
            a.process(input, tx_mid, buffer, left_cancel).await
        });
        let right = self.b.process(rx_mid, output, buffer, cancel);

        #[cfg(feature = "tracing")]
        let left = left.instrument(tracing::info_span!(
            "ragpipe.stage",
            stage = self.a.stage_name(),
            buffer = buffer
        ));
        #[cfg(feature = "tracing")]
        let right = right.instrument(tracing::info_span!(
            "ragpipe.stage",
            stage = self.b.stage_name(),
            buffer = buf
        ));

        // The upstream half gets its own task so stages run in parallel. A
        // `JoinSet` aborts it if this future is dropped or panics.
        let mut upstream = JoinSet::new();
        upstream.spawn(left);

        // If upstream fails it closes `rx_mid`, so downstream drains what was
        // already produced and then ends by itself.
        let right_res = right.await;

        let left_res = match &right_res {
            Ok(()) => upstream.join_next().await,
            Err(_) => {
                // If upstream had already failed, that is the root cause.
                if let Some(Ok(Err(root_cause))) = upstream.try_join_next() {
                    return Err(root_cause);
                }
                upstream_cancel.cancel();
                upstream.join_next().await;
                return right_res;
            }
        };

        match left_res {
            Some(Ok(result)) => result,
            // Keep panics as panics, as if the stage ran on this task.
            Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Some(Err(e)) => Err(e.into()),
            None => Ok(()),
        }
    }
}

/// The methods that build pipelines, available on every [`Pipe`].
pub trait PipeExt<I, O>: Pipe<I, O> + Sized
where
    I: Send + 'static,
    O: Send + 'static,
{
    /// Send the output of this stage to `next`.
    fn pipe<N, P2>(self, next: P2) -> Chain<Self, P2, O>
    where
        N: Send + 'static,
        P2: Pipe<O, N> + Send + Sync,
        Self: Send + Sync,
    {
        Chain::new(self, next)
    }

    /// Transform each item with `f`.
    fn map<N, F>(self, f: F) -> Chain<Self, MapPipe<F>, O>
    where
        N: Send + 'static,
        F: Fn(O) -> N + Send + Sync + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, MapPipe(f))
    }

    /// Keep only the items for which `pred` returns `true`.
    fn filter<F>(self, pred: F) -> Chain<Self, FilterPipe<F>, O>
    where
        F: Fn(&O) -> bool + Send + Sync + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, FilterPipe(pred))
    }

    /// Call `f` with each item, and pass the item on.
    fn inspect<F>(self, f: F) -> Chain<Self, InspectPipe<F>, O>
    where
        F: Fn(&O) + Send + Sync + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, InspectPipe(f))
    }

    /// Send the elements of each item one by one, such as the contents of a
    /// batch.
    fn flatten(self) -> Chain<Self, FlattenPipe, O>
    where
        O: IntoIterator,
        O::Item: Send + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, FlattenPipe)
    }

    /// Fallible async map. `f` takes each item by value; it is cloned only when
    /// another attempt may follow, so never without a retry policy.
    fn try_map<N, F, Fut>(self, stage: &'static str, f: F) -> Chain<Self, TryMapPipe<F>, O>
    where
        N: Send + 'static,
        O: Clone + Send + 'static,
        F: Fn(O) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<N>> + Send + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, TryMapPipe::new(stage, f))
    }

    /// Like `try_map`, but `f` receives an `Arc` of the item: attempts share it
    /// and it does not need to be `Clone`. The future can keep the `Arc`, so
    /// the item can be used across `.await`.
    fn try_map_ref<N, F, Fut>(
        self,
        stage: &'static str,
        f: F,
    ) -> Chain<Self, TryMapPipe<F, ByRef>, O>
    where
        N: Send + 'static,
        O: Send + Sync + 'static,
        F: Fn(Arc<O>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<N>> + Send + 'static,
        Self: Send + Sync,
    {
        Chain::new(self, TryMapPipe::by_ref(stage, f))
    }
}

impl<I, O, P> PipeExt<I, O> for P
where
    I: Send + 'static,
    O: Send + 'static,
    P: Pipe<I, O> + Sized + Send + Sync,
{
}
