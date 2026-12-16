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
use crate::pipeline::pipe::Pipe;
use crate::pipeline::rate_limit::RateLimiter;
use crate::pipeline::retry::{ErrorAction, ErrorContext, ErrorHandler, RetryPolicy};
use crate::pipeline::stage;

/// Passes items to the closure by value. See [`TryMapPipe::new`].
pub struct ByValue;

/// Passes items to the closure in an `Arc`. See [`TryMapPipe::by_ref`].
pub struct ByRef;

/// Fallible async stage with retries, created by `try_map` and `try_map_ref`.
///
/// Create it directly to use it as the first stage of a pipeline.
pub struct TryMapPipe<F, K = ByValue> {
    f: Arc<F>,
    settings: Settings,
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
            _kind: PhantomData,
        }
    }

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
    /// If set, this handler overrides the policy's default retry/fail decision.
    /// `ErrorAction::Retry` still obeys `max_attempts`.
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
}

#[async_trait]
impl<I, O, F, Fut> Pipe<I, O> for TryMapPipe<F>
where
    I: Send + Clone + 'static,
    O: Send + 'static,
    F: Fn(I) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        self.settings.stage
    }

    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let f = Arc::clone(&self.f);
        // The final attempt can take the item instead of cloning it.
        let call = move |item: &mut Option<I>, last_attempt: bool| {
            let item = if last_attempt {
                item.take()
            } else {
                item.clone()
            };
            f(item.expect("item is only taken by the last attempt"))
        };
        run_stage(&self.settings, input, output, cancel, Some, call).await
    }
}

#[async_trait]
impl<I, O, F, Fut> Pipe<I, O> for TryMapPipe<F, ByRef>
where
    I: Send + Sync + 'static,
    O: Send + 'static,
    F: Fn(Arc<I>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        self.settings.stage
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
        run_stage(&self.settings, input, output, cancel, Arc::new, call).await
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

enum RunResult<O> {
    Emit(O),
    Skip,
    Stop,
}

/// Process `input` with as many workers as the runtime configured.
///
/// `hold` wraps an item in whatever `call` needs to make several attempts.
async fn run_stage<I, H, O, C, Fut>(
    settings: &Settings,
    input: Receiver<I>,
    output: Sender<O>,
    cancel: CancelToken,
    hold: fn(I) -> H,
    call: C,
) -> Result<()>
where
    I: Send + 'static,
    H: Send + 'static,
    O: Send + 'static,
    C: Fn(&mut H, bool) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    let workers = STAGE_CONFIG
        .try_with(|cfg| cfg.concurrency_for(settings.stage))
        .unwrap_or(1);

    let worker = Arc::new(Worker {
        settings: settings.clone(),
        input: Mutex::new(Intake {
            items: input,
            last_done: None,
        }),
        output,
        cancel,
        hold,
        call,
    });

    if workers <= 1 {
        return worker.run().await;
    }

    let mut set = JoinSet::new();
    for _ in 0..workers {
        let worker = Arc::clone(&worker);
        let task = async move { worker.run().await };
        #[cfg(feature = "tracing")]
        let task = tracing::Instrument::in_current_span(task);
        set.spawn(task);
    }
    // Workers now hold the only references to the channels.
    drop(worker);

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

struct Worker<I, H, O, C> {
    settings: Settings,
    input: Mutex<Intake<I>>,
    output: Sender<O>,
    cancel: CancelToken,
    hold: fn(I) -> H,
    call: C,
}

impl<I, H, O, C, Fut> Worker<I, H, O, C>
where
    C: Fn(&mut H, bool) -> Fut,
    Fut: Future<Output = Result<O>>,
{
    async fn run(&self) -> Result<()> {
        let stage = self.settings.stage;
        loop {
            let next = self.cancel.run_until_cancelled(self.next_item()).await;
            let (item, turn) = match next {
                Some(Some(next)) => next,
                Some(None) => return Ok(()),
                None => {
                    stage::log_cancelled(stage, "recv");
                    return Ok(());
                }
            };

            let started = Instant::now();
            let value = match self.run_item(item).await? {
                RunResult::Emit(value) => Some(value),
                RunResult::Skip => None,
                RunResult::Stop => return Ok(()),
            };

            let mut done = None;
            if let Some(turn) = turn {
                if let Some(previous) = turn.previous {
                    // An error here means the previous item will never be sent,
                    // because its worker stopped: the stage is ending.
                    let Some(Ok(())) = self.cancel.run_until_cancelled(previous).await else {
                        return Ok(());
                    };
                }
                done = Some(turn.done);
            }
            if let Some(value) = value
                && !stage::send(&self.output, value, &self.cancel, stage).await
            {
                return Ok(());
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

    async fn run_item(&self, item: I) -> Result<RunResult<O>> {
        let Settings {
            stage,
            retry_policy,
            error_handler,
            rate_limit,
            ordered: _,
        } = &self.settings;
        let stage = *stage;
        let max_attempts = retry_policy.max_attempts();
        let mut held = (self.hold)(item);
        let mut attempt = 1u32;

        loop {
            if let Some(limiter) = rate_limit {
                let permit = limiter.acquire(1);
                if self.cancel.run_until_cancelled(permit).await.is_none() {
                    stage::log_cancelled(stage, "rate_limit");
                    return Ok(RunResult::Stop);
                }
            }
            let call = (self.call)(&mut held, attempt >= max_attempts);
            let error = match self.cancel.run_until_cancelled(call).await {
                Some(Ok(value)) => return Ok(RunResult::Emit(value)),
                Some(Err(error)) => error,
                None => {
                    stage::log_cancelled(stage, "attempt");
                    return Ok(RunResult::Stop);
                }
            };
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
                        ErrorAction::Retry => true,
                        ErrorAction::Skip => return Ok(RunResult::Skip),
                        ErrorAction::Fail(mapped) => {
                            return Err(Error::stage_source(stage, mapped));
                        }
                    }
                }
                None => retryable,
            };
            if !retry {
                return Err(Error::stage_source(stage, error));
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
                return Err(Error::retry_exhausted(stage, max_attempts, error));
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
                if self.cancel.run_until_cancelled(sleep).await.is_none() {
                    stage::log_cancelled(stage, "backoff");
                    return Ok(RunResult::Stop);
                }
            }
            attempt += 1;
        }
    }
}

/// Log when the handler decided differently from the retry policy.
#[cfg_attr(not(feature = "tracing"), allow(unused_variables))]
fn log_handler_action(stage: &'static str, attempt: u32, retryable: bool, action: &ErrorAction) {
    #[cfg(feature = "tracing")]
    {
        let name = match action {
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
