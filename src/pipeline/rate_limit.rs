use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// Token-bucket rate limiter, for API quotas such as requests or tokens per
/// minute.
///
/// Clones share the same quota, so one limiter can cover several stages or
/// pipelines that use the same account. Waiters are served in order.
///
/// Attach it to a stage with `with_rate_limit` to limit *calls*. To limit
/// something that varies per call, such as tokens, use
/// [`acquire`](RateLimiter::acquire) inside the `try_map` closure.
#[derive(Debug, Clone)]
pub struct RateLimiter {
    permits: u64,
    period: Duration,
    burst: u64,
    /// When the bucket will be full again, counting every permit handed out.
    full_at: Arc<Mutex<Option<Instant>>>,
}

impl RateLimiter {
    /// Allow `permits` per `period` (minimum 1), all of which may be used at
    /// once.
    ///
    /// As in any token bucket, a full burst followed by the steady rate can
    /// reach `burst + permits` within one period. If the server counts strictly
    /// per window, lower the [`burst`](RateLimiter::burst).
    pub fn new(permits: u32, period: Duration) -> Self {
        let permits = u64::from(permits.max(1));
        Self {
            permits,
            period,
            burst: permits,
            full_at: Arc::default(),
        }
    }

    /// How many permits can be used at once after a quiet period (minimum 1).
    /// Call it before cloning: it does not affect existing clones.
    pub fn burst(mut self, permits: u32) -> Self {
        self.burst = u64::from(permits.max(1));
        self
    }

    /// Wait until `permits` can be used.
    ///
    /// Asking for more than the burst is allowed and waits proportionally. If
    /// the future is dropped while waiting, its permits still count as used.
    pub async fn acquire(&self, permits: u32) {
        let ready_at = {
            let mut full_at = self.full_at.lock().expect("never panics while locked");
            let now = Instant::now();
            let refilled = full_at.map_or(now, |at| at.max(now)) + self.time_for(permits.into());
            *full_at = Some(refilled);
            refilled.checked_sub(self.time_for(self.burst))
        };
        if let Some(ready_at) = ready_at {
            tokio::time::sleep_until(ready_at).await;
        }
    }

    /// Time to refill `permits`.
    fn time_for(&self, permits: u64) -> Duration {
        let nanos = self.period.as_nanos() * u128::from(permits) / u128::from(self.permits);
        Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
    }
}
