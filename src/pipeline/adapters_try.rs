use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;

use crate::error::{Error, Result};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::STAGE_CONFIG;
use crate::pipeline::dead_letter::{DeadLetter, DeadLetters};
use crate::pipeline::pipe::{Pipe, StageInfo};
use crate::pipeline::rate_limit::RateLimiter;
use crate::pipeline::retry::{ErrorAction, ErrorContext, ErrorHandler, RetryPolicy};
use crate::pipeline::stage::{self, StageIo};

/// Passes items to the closure by value. See [`TryMapPipe::new`].
pub struct ByValue;

/// Passes items to the closure in an `Arc`. See [`TryMapPipe::by_ref`].
pub struct ByRef;

/// Passes batches to the closure in an `Arc`, and can split them. See
/// [`TryMapPipe::by_batch`].
pub struct ByBatch;

/// Fallible async stage with retries, created by `try_map` and `try_map_ref`.
///
/// Create it directly to use it as the first stage of a pipeline.
pub struct TryMapPipe<F, K = ByValue, D = ()> {
    f: Arc<F>,
    settings: Settings,
    dead_letters: D,
    _kind: PhantomData<fn() -> K>,
}

impl<F> TryMapPipe<F> {
    /// `f` takes each item by value, as with `try_map`.
    pub fn new(stage: &'static str, f: F) -> Self {
        Self::with_kind(stage, f)
    }
}

impl<F> TryMapPipe<F, ByRef> {
    /// `f` takes each item in an `Arc`, as with `try_map_ref`.
    pub fn by_ref(stage: &'static str, f: F) -> Self {
        Self::with_kind(stage, f)
    }
}

impl<F> TryMapPipe<F, ByBatch> {
    /// `f` takes each batch in an `Arc`. [`embed_with`](crate::embed::embed_with)
    /// and [`upsert_into`](crate::store::upsert_into) are made of this.
    ///
    /// One bad item must not cost the whole batch. So, when a batch would be
    /// skipped or become a dead letter because of an error that is not retryable,
    /// it is split in halves that are tried on their own, until only the bad
    /// items are left. The stage then sends one output for each part that worked.
    ///
    /// Isolating one item in a batch of 64 takes about 12 more calls. If the
    /// error affects every item, such as a wrong API key, splitting is a waste:
    /// return `ErrorAction::Fail` from [`on_error`](TryMapPipe::on_error) for it.
    /// And set `retry_if`, since without it no error is retryable.
    pub fn by_batch(stage: &'static str, f: F) -> Self {
        Self::with_kind(stage, f)
    }
}

impl<F, K> TryMapPipe<F, K> {
    fn with_kind(stage: &'static str, f: F) -> Self {
        Self {
            f: Arc::new(f),
            settings: Settings {
                stage,
                retry_policy: RetryPolicy::none(),
                error_handler: None,
                rate_limit: None,
                ordered: false,
            },
            dead_letters: (),
            _kind: PhantomData,
        }
    }
}

impl<F, K, D> TryMapPipe<F, K, D> {
    /// Configure retry policy for this stage.
    ///
    /// `RetryPolicy::new(max_attempts)` does not retry by default until
    /// `retry_if(...)` is configured.
    pub fn with_retry(mut self, policy: RetryPolicy) -> Self {
        self.settings.retry_policy = policy;
        self
    }

    /// Install a per-item error handler.
    ///
    /// Its answer replaces the decision of the retry policy. Return
    /// `ErrorAction::Default` for errors that the policy should decide about.
    /// `ErrorAction::Retry` ignores `retry_if`, but still obeys `max_attempts`.
    pub fn on_error<H>(mut self, handler: H) -> Self
    where
        H: for<'a> Fn(ErrorContext<'a>) -> ErrorAction + Send + Sync + 'static,
    {
        self.settings.error_handler = Some(ErrorHandler::new(handler));
        self
    }

    /// Take one permit from `limiter` before every call, retries included.
    pub fn with_rate_limit(mut self, limiter: RateLimiter) -> Self {
        self.settings.rate_limit = Some(limiter);
        self
    }

    /// Keep items in input order when the stage has several workers.
    ///
    /// A worker that finishes early waits for the items before its own, so one
    /// slow item eventually holds up the others. Nothing extra is buffered.
    pub fn ordered(mut self) -> Self {
        self.settings.ordered = true;
        self
    }

    /// Send items that fail to `channel`, and go on with the next ones.
    ///
    /// An item fails when its error is not retryable or its attempts are used
    /// up. Without this, that stops the pipeline. An [`on_error`] handler still
    /// decides first: `Skip` drops the item, and `Fail` stops the pipeline, which
    /// is how to tell a bad item from a problem that affects all of them.
    ///
    /// Read the channel while the pipeline runs: when it is full, the stage
    /// waits. If the receiver is dropped, failures stop the pipeline again.
    /// Panics are never sent. Batches may be split first: see
    /// [`by_batch`](TryMapPipe::by_batch).
    ///
    /// ```
    /// use std::path::PathBuf;
    /// use ragpipe::document::Document;
    /// use ragpipe::pipeline::adapters_try::TryMapPipe;
    ///
    /// # async fn example() {
    /// let (failed, mut letters) = tokio::sync::mpsc::channel(16);
    /// let load = TryMapPipe::new("load", Document::from_file::<PathBuf>).dead_letters(failed);
    ///
    /// tokio::spawn(async move {
    ///     while let Some(letter) = letters.recv().await {
    ///         eprintln!("{:?}: {}", letter.item, letter.error);
    ///     }
    /// });
    /// # drop::<ragpipe::pipeline::chain::Chain<_, _, Document>>(
    /// #     ragpipe::pipeline::chain::PipeExt::map(load, |d: Document| d.id),
    /// # );
    /// # }
    /// ```
    ///
    /// [`on_error`]: TryMapPipe::on_error
    pub fn dead_letters<T>(
        self,
        channel: Sender<DeadLetter<T>>,
    ) -> TryMapPipe<F, K, Sender<DeadLetter<T>>> {
        TryMapPipe {
            f: self.f,
            settings: self.settings,
            dead_letters: channel,
            _kind: PhantomData,
        }
    }
}

#[async_trait]
impl<I, O, F, Fut, D> Pipe<I, O> for TryMapPipe<F, ByValue, D>
where
    D: DeadLetters<I>,
    I: Send + Clone + 'static,
    O: Send + 'static,
    F: Fn(I) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        self.settings.stage
    }

    fn stages(&self) -> Vec<StageInfo> {
        vec![StageInfo::with_workers(self.settings.stage)]
    }

    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let f = Arc::clone(&self.f);
        // The final attempt can take the item instead of cloning it, unless it
        // may still become a dead letter.
        let call = move |item: &mut Option<I>, last_attempt: bool| {
            let item = if last_attempt && !D::ENABLED {
                item.take()
            } else {
                item.clone()
            };
            f(item.expect("item is only taken by the last attempt"))
        };
        let job = Job {
            hold: Some,
            release: |item| item,
            split: |_| None,
            call,
            dead_letters: self.dead_letters.clone(),
        };
        run_stage(self.settings.clone(), input, output, cancel, job).await
    }
}

#[async_trait]
impl<I, O, F, Fut, D> Pipe<I, O> for TryMapPipe<F, ByRef, D>
where
    D: DeadLetters<Arc<I>>,
    I: Send + Sync + 'static,
    O: Send + 'static,
    F: Fn(Arc<I>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        self.settings.stage
    }

    fn stages(&self) -> Vec<StageInfo> {
        vec![StageInfo::with_workers(self.settings.stage)]
    }

    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let f = Arc::clone(&self.f);
        let call = move |item: &mut Arc<I>, _last_attempt: bool| f(Arc::clone(item));
        let job = Job {
            hold: Arc::new,
            release: Some,
            split: |_| None,
            call,
            dead_letters: self.dead_letters.clone(),
        };
        run_stage(self.settings.clone(), input, output, cancel, job).await
    }
}

#[async_trait]
impl<T, O, F, Fut, D> Pipe<Vec<T>, O> for TryMapPipe<F, ByBatch, D>
where
    D: DeadLetters<Arc<Vec<T>>>,
    T: Clone + Send + Sync + 'static,
    O: Send + 'static,
    F: Fn(Arc<Vec<T>>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        self.settings.stage
    }

    fn stages(&self) -> Vec<StageInfo> {
        vec![StageInfo::with_workers(self.settings.stage)]
    }

    async fn process(
        &self,
        input: Receiver<Vec<T>>,
        output: Sender<O>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let f = Arc::clone(&self.f);
        let call = move |batch: &mut Arc<Vec<T>>, _last_attempt: bool| f(Arc::clone(batch));
        let job = Job {
            hold: Arc::new,
            release: Some,
            split: |batch: &Arc<Vec<T>>| {
                let (left, right) = batch.split_at(batch.len() / 2);
                let halves = || (Arc::new(left.to_vec()), Arc::new(right.to_vec()));
                (batch.len() > 1).then(halves)
            },
            call,
            dead_letters: self.dead_letters.clone(),
        };
        run_stage(self.settings.clone(), input, output, cancel, job).await
    }
}

// ── Shared implementation ───────────────────────────────────────────────────

#[derive(Clone)]
struct Settings {
    stage: &'static str,
    retry_policy: RetryPolicy,
    error_handler: Option<ErrorHandler>,
    rate_limit: Option<RateLimiter>,
    ordered: bool,
}

/// What became of an item.
enum RunResult<O> {
    Emit(O),
    /// The outputs of the parts of a batch that was split.
    EmitParts(Vec<O>),
    Skip,
    Stop,
}

/// What became of an item, or of a part of one.
enum Tried<H, O> {
    Emit(O),
    Skip,
    Stop,
    Split(H, H),
}

/// What differs between `try_map` and `try_map_ref`.
struct Job<I, H, T, C, D> {
    /// Wraps an item in whatever `call` needs to make several attempts.
    hold: fn(I) -> H,
    /// Gets the item back for a dead letter.
    release: fn(H) -> Option<T>,
    /// Halves a batch. `None` for anything that cannot be split.
    split: fn(&H) -> Option<(H, H)>,
    call: C,
    dead_letters: D,
}

/// Process `input` with as many workers as the runtime configured.
async fn run_stage<I, H, T, O, C, Fut, D>(
    settings: Settings,
    input: Receiver<I>,
    output: Sender<O>,
    cancel: CancelToken,
    job: Job<I, H, T, C, D>,
) -> Result<()>
where
    I: Send + 'static,
    H: Send + 'static,
    T: Send + 'static,
    O: Send + 'static,
    C: Fn(&mut H, bool) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
    D: DeadLetters<T>,
{
    let workers = STAGE_CONFIG
        .try_with(|cfg| cfg.concurrency_for(settings.stage))
        .unwrap_or(1);

    let io = StageIo::new(settings.stage, &cancel);
    let worker = Arc::new(Worker {
        settings,
        input: Mutex::new(Intake {
            items: input,
            last_done: None,
        }),
        output,
        cancel,
        job,
    });

    if workers <= 1 {
        return worker.run(io).await;
    }

    let mut set = JoinSet::new();
    for _ in 0..workers {
        let worker = Arc::clone(&worker);
        let io = io.for_worker();
        let task = async move { worker.run(io).await };
        #[cfg(feature = "tracing")]
        let task = tracing::Instrument::in_current_span(task);
        set.spawn(task);
    }
    // Workers now hold the only references to the channels.
    drop(worker);
    drop(io);

    // On the first failure (error or panic) stop the others right away: work
    // they would still do, such as paid API calls, is wasted.
    let mut result = Ok(());
    while let Some(joined) = set.join_next().await {
        let outcome = match joined {
            Err(e) if e.is_cancelled() => Ok(()), // aborted below
            joined => joined.map_err(Error::Join).and_then(|r| r),
        };
        if outcome.is_err() && result.is_ok() {
            result = outcome;
            set.abort_all();
        }
    }
    result
}

struct Intake<I> {
    items: Receiver<I>,
    /// In ordered stages, resolves when the last item taken has been sent.
    last_done: Option<oneshot::Receiver<()>>,
}

/// An item's place in the output order.
struct Turn {
    previous: Option<oneshot::Receiver<()>>,
    done: oneshot::Sender<()>,
}

struct Worker<I, H, T, O, C, D> {
    settings: Settings,
    input: Mutex<Intake<I>>,
    output: Sender<O>,
    cancel: CancelToken,
    job: Job<I, H, T, C, D>,
}

impl<I, H, T, O, C, Fut, D> Worker<I, H, T, O, C, D>
where
    D: DeadLetters<T>,
    C: Fn(&mut H, bool) -> Fut,
    Fut: Future<Output = Result<O>>,
{
    async fn run(&self, mut io: StageIo) -> Result<()> {
        loop {
            let next = io.wait("recv", self.next_item()).await;
            let Some(Some((item, turn))) = next else {
                return Ok(()); // cancelled, or no more input
            };
            io.count(|c| &c.received);

            let started = Instant::now();
            let (value, parts) = match self.run_item(item, &mut io).await? {
                RunResult::Emit(value) => (Some(value), Vec::new()),
                RunResult::EmitParts(parts) => (None, parts),
                RunResult::Skip => (None, Vec::new()),
                RunResult::Stop => return Ok(()),
            };

            let mut done = None;
            if let Some(turn) = turn {
                if let Some(previous) = turn.previous {
                    // An error here means the previous item will never be sent,
                    // because its worker stopped: the stage is ending.
                    let Some(Ok(())) = io.wait("turn", previous).await else {
                        return Ok(());
                    };
                }
                done = Some(turn.done);
            }
            if let Some(value) = value
                && !io.send(&self.output, value).await
            {
                return Ok(());
            }
            for part in parts {
                if !io.send(&self.output, part).await {
                    return Ok(());
                }
            }
            if let Some(done) = done {
                // Nobody may be waiting, if this was the last item.
                let _ = done.send(());
            }
            stage::yield_if_slow(started).await;
        }
    }

    async fn next_item(&self) -> Option<(I, Option<Turn>)> {
        let mut intake = self.input.lock().await;
        let item = intake.items.recv().await?;
        // Taken under the same lock as the item, so turns follow input order.
        let turn = self.settings.ordered.then(|| {
            let (done, next_previous) = oneshot::channel();
            Turn {
                previous: intake.last_done.replace(next_previous),
                done,
            }
        });
        Some((item, turn))
    }

    async fn run_item(&self, item: I, io: &mut StageIo) -> Result<RunResult<O>> {
        let held = (self.job.hold)(item);
        let (left, right) = match self.try_held(held, io).await? {
            Tried::Emit(value) => return Ok(RunResult::Emit(value)),
            Tried::Skip => return Ok(RunResult::Skip),
            Tried::Stop => return Ok(RunResult::Stop),
            Tried::Split(left, right) => (left, right),
        };
        let mut pending = vec![right, left]; // the next one is the last
        let mut parts = Vec::new();
        while let Some(held) = pending.pop() {
            match self.try_held(held, io).await? {
                Tried::Emit(value) => parts.push(value),
                Tried::Skip => {}
                Tried::Stop => return Ok(RunResult::Stop),
                Tried::Split(left, right) => pending.extend([right, left]),
            }
        }
        Ok(RunResult::EmitParts(parts))
    }

    /// Make as many attempts as the retry policy and the error handler allow.
    async fn try_held(&self, mut held: H, io: &mut StageIo) -> Result<Tried<H, O>> {
        let Settings {
            stage,
            retry_policy,
            error_handler,
            rate_limit,
            ordered: _,
        } = &self.settings;
        let stage = *stage;
        let max_attempts = retry_policy.max_attempts();
        let mut attempt = 1u32;

        loop {
            if let Some(limiter) = rate_limit
                && io.wait("rate_limit", limiter.acquire(1)).await.is_none()
            {
                return Ok(Tried::Stop);
            }
            if attempt > 1 {
                io.count(|c| &c.retries);
            }
            let call = (self.job.call)(&mut held, attempt >= max_attempts);
            let error = match self.cancel.run_until_cancelled(call).await {
                Some(Ok(value)) => return Ok(Tried::Emit(value)),
                Some(Err(error)) => error,
                None => {
                    stage::log_cancelled(stage, "attempt");
                    return Ok(Tried::Stop);
                }
            };
            io.count(|c| &c.errors);
            let retryable = retry_policy.is_retryable(&error);

            #[cfg(feature = "tracing")]
            tracing::event!(
                tracing::Level::WARN,
                event = "ragpipe.retry.attempt_failed",
                stage = stage,
                attempt = attempt,
                max_attempts = max_attempts,
                retryable = retryable,
                error = %error,
                "ragpipe.retry.attempt_failed"
            );

            let retry = match error_handler {
                Some(handler) => {
                    let action = handler.call(ErrorContext {
                        stage,
                        attempt,
                        max_attempts,
                        error: &error,
                    });
                    log_handler_action(stage, attempt, retryable, &action);
                    match action {
                        ErrorAction::Default => retryable,
                        ErrorAction::Retry => true,
                        ErrorAction::Skip => {
                            if !retryable && let Some((left, right)) = (self.job.split)(&held) {
                                return Ok(Tried::Split(left, right));
                            }
                            io.count(|c| &c.skipped);
                            return Ok(Tried::Skip);
                        }
                        ErrorAction::Fail(mapped) => {
                            return Err(Error::stage_source(stage, mapped));
                        }
                    }
                }
                None => retryable,
            };
            if !retry {
                if D::ENABLED
                    && let Some((left, right)) = (self.job.split)(&held)
                {
                    return Ok(Tried::Split(left, right));
                }
                let wrap = |error| Error::stage_source(stage, error);
                return self.give_up(held, error, attempt, io, wrap).await;
            }

            if attempt >= max_attempts {
                #[cfg(feature = "tracing")]
                tracing::event!(
                    tracing::Level::ERROR,
                    event = "ragpipe.retry.exhausted",
                    stage = stage,
                    attempts = max_attempts,
                    error = %error,
                    "ragpipe.retry.exhausted"
                );
                let wrap = |error| Error::retry_exhausted(stage, max_attempts, error);
                return self.give_up(held, error, attempt, io, wrap).await;
            }

            let delay = retry_policy.delay_for(attempt, &error);
            if !delay.is_zero() {
                #[cfg(feature = "tracing")]
                tracing::event!(
                    tracing::Level::WARN,
                    event = "ragpipe.retry.sleep",
                    stage = stage,
                    attempt = attempt,
                    delay_ms = delay.as_millis() as u64,
                    "ragpipe.retry.sleep"
                );
                let sleep = tokio::time::sleep(delay);
                if io.wait("backoff", sleep).await.is_none() {
                    return Ok(Tried::Stop);
                }
            }
            attempt += 1;
        }
    }
}

impl<I, H, T, O, C, D: DeadLetters<T>> Worker<I, H, T, O, C, D> {
    /// Hand the item over as a dead letter, or fail the stage.
    async fn give_up(
        &self,
        held: H,
        error: Error,
        attempts: u32,
        io: &mut StageIo,
        wrap: impl Fn(Error) -> Error,
    ) -> Result<Tried<H, O>> {
        if !D::ENABLED {
            return Err(wrap(error));
        }
        let Some(item) = (self.job.release)(held) else {
            return Err(wrap(error));
        };
        let letter = DeadLetter {
            stage: self.settings.stage,
            item,
            error,
            attempts,
        };
        match io
            .wait("dead_letter", self.job.dead_letters.deliver(letter))
            .await
        {
            Some(Ok(())) => {
                io.count(|c| &c.dead_letters);
                Ok(Tried::Skip)
            }
            Some(Err(letter)) => Err(wrap(letter.error)),
            None => Ok(Tried::Stop),
        }
    }
}

/// Log when the handler decided differently from the retry policy.
#[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
fn log_handler_action(stage: &'static str, attempt: u32, retryable: bool, action: &ErrorAction) {
    #[cfg(feature = "tracing")]
    {
        let name = match action {
            ErrorAction::Default => return,
            ErrorAction::Retry if retryable => return,
            ErrorAction::Fail(_) if !retryable => return,
            ErrorAction::Retry => "retry",
            ErrorAction::Skip => "skip",
            ErrorAction::Fail(_) => "fail",
        };
        tracing::event!(
            tracing::Level::DEBUG,
            event = "ragpipe.error_handler.action",
            stage = stage,
            attempt = attempt,
            action = name,
            "ragpipe.error_handler.action"
        );
    }
}
