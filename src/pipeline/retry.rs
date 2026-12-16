use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::Duration;

use crate::error::Error;

type RetryPredicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;
type RetryAfter = Arc<dyn Fn(&Error) -> Option<Duration> + Send + Sync>;
type BoxErrorHandler = Arc<dyn for<'a> Fn(ErrorContext<'a>) -> ErrorAction + Send + Sync>;

/// Per-item retry policy used by `try_map` and `try_map_ref`.
///
/// By default, a policy retries nothing. Configure retryability explicitly with
/// [`RetryPolicy::retry_if`].
#[derive(Clone)]
pub struct RetryPolicy {
    max_attempts: u32,
    base_delay: Duration,
    max_delay: Duration,
    jitter: Option<Duration>,
    retry_if: RetryPredicate,
    retry_after: Option<RetryAfter>,
}

impl RetryPolicy {
    /// Create a policy with at most `max_attempts` total attempts per item.
    ///
    /// The default predicate retries nothing until [`RetryPolicy::retry_if`] is
    /// configured.
    pub fn new(max_attempts: u32) -> Self {
        Self {
            max_attempts: max_attempts.max(1),
            base_delay: Duration::from_millis(25),
            max_delay: Duration::from_secs(5),
            jitter: None,
            retry_if: Arc::new(|_| false),
            retry_after: None,
        }
    }

    /// Convenience helper for a policy with no retries (`max_attempts = 1`).
    pub fn none() -> Self {
        Self::new(1)
    }

    /// Explicitly disable retries for this policy.
    pub fn retry_none(mut self) -> Self {
        self.retry_if = Arc::new(|_| false);
        self
    }

    /// Delay before the first retry (default 25 ms). It doubles on each one.
    pub fn base_delay(mut self, base_delay: Duration) -> Self {
        self.base_delay = base_delay;
        self
    }

    /// Longest delay between attempts (default 5 s).
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = max_delay;
        self
    }

    /// Spread retries randomly over a window of `max_jitter`.
    ///
    /// The window starts at the backoff delay. If it would go past `max_delay`
    /// it is moved back to end there, so retries stay spread out even once the
    /// backoff has reached its cap.
    pub fn with_jitter(mut self, max_jitter: Duration) -> Self {
        self.jitter = Some(max_jitter);
        self
    }

    /// Retry the errors for which `predicate` returns `true`.
    pub fn retry_if<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&Error) -> bool + Send + Sync + 'static,
    {
        self.retry_if = Arc::new(predicate);
        self
    }

    /// Read a server-provided delay (such as HTTP `Retry-After`) from the error.
    ///
    /// When the callback returns `Some(delay)`, that delay replaces the backoff
    /// and is **not** capped by `max_delay`. Jitter, if configured, is added on
    /// top. This does not make an error retryable; see [`RetryPolicy::retry_if`].
    pub fn retry_after<F>(mut self, delay_hint: F) -> Self
    where
        F: Fn(&Error) -> Option<Duration> + Send + Sync + 'static,
    {
        self.retry_after = Some(Arc::new(delay_hint));
        self
    }

    /// Attempts allowed per item, the first one included.
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    pub(crate) fn is_retryable(&self, error: &Error) -> bool {
        (self.retry_if)(error)
    }

    /// Delay before the next attempt, honouring a server-provided hint.
    pub(crate) fn delay_for(&self, attempt: u32, error: &Error) -> Duration {
        match self.retry_after.as_ref().and_then(|hint| hint(error)) {
            Some(hint) => hint.saturating_add(random_up_to(self.jitter.unwrap_or_default())),
            None => self.backoff_delay(attempt),
        }
    }

    fn backoff_delay(&self, attempt: u32) -> Duration {
        let exp = attempt.saturating_sub(1);
        let delay = self
            .base_delay
            .saturating_mul(2u32.saturating_pow(exp))
            .min(self.max_delay);

        let Some(max_jitter) = self.jitter else {
            return delay;
        };
        let latest = delay.saturating_add(max_jitter).min(self.max_delay);
        let earliest = latest.saturating_sub(max_jitter);
        earliest + random_up_to(latest - earliest)
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(3)
    }
}

/// Random duration in `0..=max`.
///
/// Seeded from the standard library's randomized hasher: plenty for spreading
/// retries, and it avoids a dependency on a random number crate.
fn random_up_to(max: Duration) -> Duration {
    let nanos = max.as_nanos().min(u128::from(u64::MAX)) as u64;
    if nanos == 0 {
        return Duration::ZERO;
    }
    let random = RandomState::new().build_hasher().finish();
    Duration::from_nanos(random % nanos.saturating_add(1))
}

/// An attempt that failed, for a handler to decide about.
#[derive(Debug)]
pub struct ErrorContext<'a> {
    /// The stage that failed.
    pub stage: &'static str,
    /// The number of this attempt, from 1.
    pub attempt: u32,
    /// How many attempts the retry policy allows.
    pub max_attempts: u32,
    /// Why it failed.
    pub error: &'a Error,
}

/// What to do about a failed attempt.
#[derive(Debug)]
pub enum ErrorAction {
    /// Do what would happen without a handler: the retry policy decides.
    Default,
    /// Retry the current item even if [`RetryPolicy::retry_if`] would not, bounded
    /// by [`RetryPolicy::max_attempts`].
    Retry,
    /// Drop the current item and continue processing subsequent items.
    Skip,
    /// Fail the stage immediately with this error.
    Fail(Error),
}

/// The closure given to `on_error`.
pub struct ErrorHandler(BoxErrorHandler);

impl ErrorHandler {
    /// Wrap a closure.
    pub fn new<F>(f: F) -> Self
    where
        F: for<'a> Fn(ErrorContext<'a>) -> ErrorAction + Send + Sync + 'static,
    {
        Self(Arc::new(f))
    }

    pub(crate) fn call(&self, ctx: ErrorContext<'_>) -> ErrorAction {
        (self.0)(ctx)
    }
}

impl Clone for ErrorHandler {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        #[test]
        fn backoff_is_non_decreasing_and_capped(
            base_ms in 1u64..50,
            max_ms in 1u64..200,
            attempts in 1u32..32
        ) {
            let max_ms = max_ms.max(base_ms);
            let policy = RetryPolicy::new(8)
                .base_delay(Duration::from_millis(base_ms))
                .max_delay(Duration::from_millis(max_ms));

            let mut prev = Duration::ZERO;
            for attempt in 1..=attempts {
                let delay = policy.backoff_delay(attempt);
                prop_assert!(delay >= prev);
                prop_assert!(delay <= Duration::from_millis(max_ms));
                prev = delay;
            }
        }

        #[test]
        fn jitter_stays_within_expected_bounds(
            base_ms in 1u64..50,
            max_ms in 1u64..200,
            jitter_ms in 0u64..50,
            attempts in 1u32..32
        ) {
            let max_ms = max_ms.max(base_ms);
            let base_policy = RetryPolicy::new(8)
                .base_delay(Duration::from_millis(base_ms))
                .max_delay(Duration::from_millis(max_ms));
            let jitter_policy = base_policy
                .clone()
                .with_jitter(Duration::from_millis(jitter_ms));

            for attempt in 1..=attempts {
                let no_jitter = base_policy.backoff_delay(attempt);
                let with_jitter = jitter_policy.backoff_delay(attempt);
                let upper = no_jitter
                    .saturating_add(Duration::from_millis(jitter_ms))
                    .min(Duration::from_millis(max_ms));

                let lower = upper.saturating_sub(Duration::from_millis(jitter_ms));

                prop_assert!(with_jitter >= lower);
                prop_assert!(with_jitter <= upper);
                prop_assert!(with_jitter <= Duration::from_millis(max_ms));
            }
        }
    }

    #[test]
    fn jitter_varies_even_at_the_delay_cap() {
        let policy = RetryPolicy::new(8)
            .base_delay(Duration::from_secs(1))
            .max_delay(Duration::from_secs(1))
            .with_jitter(Duration::from_millis(500));

        let delays: std::collections::HashSet<_> =
            (0..32).map(|_| policy.backoff_delay(6)).collect();
        assert!(delays.len() > 1, "jitter must differ between callers");
    }

    #[test]
    fn retry_after_hint_overrides_backoff_and_cap() {
        let policy = RetryPolicy::new(3)
            .max_delay(Duration::from_secs(1))
            .retry_after(|err| {
                matches!(err, Error::Pipeline { .. }).then(|| Duration::from_secs(30))
            });

        let limited = Error::pipeline("429");
        let other = Error::Message("500".into());
        assert_eq!(policy.delay_for(1, &limited), Duration::from_secs(30));
        assert_eq!(policy.delay_for(1, &other), Duration::from_millis(25));
    }
}
