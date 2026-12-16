use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use crate::error::{Error, Result};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::config::STAGE_CONFIG;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::retry::{ErrorAction, ErrorContext, ErrorHandler, RetryPolicy};
use crate::pipeline::stage;

pub struct TryMapPipe<F> {
    f: Arc<F>,
    settings: Settings,
}

pub struct TryMapRefPipe<F> {
    f: Arc<F>,
    settings: Settings,
}

impl<F> TryMapPipe<F> {
    pub fn new(stage: &'static str, f: F) -> Self {
        Self {
            f: Arc::new(f),
            settings: Settings::new(stage),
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
}

impl<F> TryMapRefPipe<F> {
    pub fn new(stage: &'static str, f: F) -> Self {
        Self {
            f: Arc::new(f),
            settings: Settings::new(stage),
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
impl<I, O, F, Fut> Pipe<I, O> for TryMapRefPipe<F>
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
}

impl Settings {
    fn new(stage: &'static str) -> Self {
        Self {
            stage,
            retry_policy: RetryPolicy::none(),
            error_handler: None,
        }
    }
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
        input: Mutex::new(input),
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

struct Worker<I, H, O, C> {
    settings: Settings,
    input: Mutex<Receiver<I>>,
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
            let next = self
                .cancel
                .run_until_cancelled(async { self.input.lock().await.recv().await })
                .await;
            let item = match next {
                Some(Some(item)) => item,
                Some(None) => return Ok(()),
                None => {
                    stage::log_cancelled(stage, "recv");
                    return Ok(());
                }
            };

            let started = Instant::now();
            match self.run_item(item).await? {
                RunResult::Emit(value) => {
                    if !stage::send(&self.output, value, &self.cancel, stage).await {
                        return Ok(());
                    }
                }
                RunResult::Skip => {}
                RunResult::Stop => return Ok(()),
            }
            stage::yield_if_slow(started).await;
        }
    }

    async fn run_item(&self, item: I) -> Result<RunResult<O>> {
        let Settings {
            stage,
            retry_policy,
            error_handler,
        } = &self.settings;
        let stage = *stage;
        let max_attempts = retry_policy.max_attempts();
        let mut held = (self.hold)(item);
        let mut attempt = 1u32;

        loop {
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
                            return Err(Error::stage_source(stage, mapped))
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
