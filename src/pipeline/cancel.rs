use std::future::Future;

use tokio_util::sync::CancellationToken;

/// Cooperative cancellation signal shared by the stages of a pipeline.
///
/// Clones refer to the same signal.
#[derive(Clone, Debug, Default)]
pub struct CancelToken(CancellationToken);

impl CancelToken {
    /// Ask every stage to stop.
    pub fn cancel(&self) {
        self.0.cancel();
    }

    /// Whether [`cancel`](Self::cancel) was called.
    pub fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Wait until cancellation. Returns immediately if already cancelled.
    pub async fn cancelled(&self) {
        self.0.cancelled().await;
    }

    /// Run `future`, dropping it and returning `None` if cancellation comes
    /// first.
    ///
    /// Use this around anything in a custom stage that can wait for long,
    /// including `output.send(...)`.
    pub async fn run_until_cancelled<F: Future>(&self, future: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            _ = self.0.cancelled() => None,
            output = future => Some(output),
        }
    }

    /// A token cancelled along with this one, but which can also be cancelled
    /// on its own without affecting this one.
    pub fn child_token(&self) -> Self {
        Self(self.0.child_token())
    }
}
