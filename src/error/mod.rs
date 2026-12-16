use std::path::Path;

use thiserror::Error;

/// What every fallible function of this crate returns.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a stage or a pipeline failed.
#[non_exhaustive]
#[derive(Error, Debug)]
pub enum Error {
    /// A fixed message. Build it with [`Error::pipeline`].
    #[error("pipeline error: {context}")]
    Pipeline {
        /// What went wrong.
        context: &'static str,
    },

    /// Reading a file failed.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// A task panicked or was aborted.
    #[error("task join error: {0}")]
    Join(#[from] tokio::task::JoinError),

    /// Any other message.
    #[error("{0}")]
    Message(String),

    /// The pipeline was cancelled before it was known to have finished.
    ///
    /// Returned by the `JoinHandle` from `Runtime::spawn` / `spawn_sink`.
    /// Stages themselves return `Ok(())` when they observe cancellation.
    #[error("pipeline cancelled")]
    Cancelled,

    /// An error from another crate (HTTP client, database driver, ...).
    ///
    /// Build it with [`Error::external`], inspect it with
    /// [`Error::downcast_ref`].
    #[error("{0}")]
    External(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// A stage gave up without using all its attempts.
    #[error("stage `{stage}` error: {source}")]
    Stage {
        /// The stage that failed.
        stage: &'static str,
        /// Why it failed.
        #[source]
        source: Box<Error>,
    },

    /// Every attempt of a stage failed.
    #[error("stage `{stage}` exhausted retries after {attempts} attempts: {source}")]
    RetryExhausted {
        /// The stage that failed.
        stage: &'static str,
        /// How many attempts were made.
        attempts: u32,
        /// The error of the last attempt.
        #[source]
        source: Box<Error>,
    },
}

/// Say which file an error is about, keeping its kind so that callers can still
/// match on e.g. `NotFound`.
pub(crate) fn io_error_at(path: &Path, error: std::io::Error) -> Error {
    std::io::Error::new(error.kind(), format!("{}: {error}", path.display())).into()
}

impl Error {
    /// An error with a fixed message.
    pub fn pipeline(context: &'static str) -> Self {
        Self::Pipeline { context }
    }

    /// Wrap an error from another crate, preserving its type and source chain.
    pub fn external(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::External(error.into())
    }

    /// Whether the pipeline ended because it was cancelled.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// Find an external error of type `E`, looking through stage and
    /// retry-exhausted wrappers.
    ///
    /// Useful in `RetryPolicy::retry_if`, e.g. to retry a 429 but not a 400.
    pub fn downcast_ref<E: std::error::Error + 'static>(&self) -> Option<&E> {
        match self {
            Self::External(error) => error.downcast_ref(),
            Self::Stage { source, .. } | Self::RetryExhausted { source, .. } => {
                source.downcast_ref()
            }
            _ => None,
        }
    }

    /// Attach a simple message as the cause of a stage error.
    pub fn stage(stage: &'static str, message: impl Into<String>) -> Self {
        Self::Stage {
            stage,
            source: Box::new(Self::Message(message.into())),
        }
    }

    /// Attach an existing `Error` as the cause of a stage error.
    pub fn stage_source(stage: &'static str, source: Error) -> Self {
        match source {
            // Already stage-contextualized; avoid double wrapping.
            Error::Stage { .. } | Error::RetryExhausted { .. } => source,
            other => Self::Stage {
                stage,
                source: Box::new(other),
            },
        }
    }

    /// Attach the error of the last attempt of a stage.
    pub fn retry_exhausted(stage: &'static str, attempts: u32, source: Error) -> Self {
        Self::RetryExhausted {
            stage,
            attempts,
            source: Box::new(source),
        }
    }
}
