use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;

/// A stage of a pipeline: takes items from a channel and sends others to the next.
///
/// Two stages chained with [`PipeExt::pipe`](crate::pipeline::chain::PipeExt::pipe)
/// are a `Pipe` too. The [crate documentation](crate#writing-your-own-pipe) shows
/// how to write one.
#[async_trait]
pub trait Pipe<I: Send + 'static, O: Send + 'static>: Send + Sync {
    /// The name used in errors, traces, metrics and `Runtime` settings.
    fn stage_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// The stages inside this one, in order. Only itself, unless it runs others.
    ///
    /// The runtime uses it to apply settings to the first stage, and to warn
    /// about settings for stages that do not exist.
    fn stages(&self) -> Vec<StageInfo> {
        vec![StageInfo::new(self.stage_name())]
    }

    /// Run until `input` closes, `output` closes or `cancel` is triggered.
    ///
    /// `buffer` is the runtime's default channel capacity, for pipes that create
    /// channels of their own.
    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        buffer: usize,
        cancel: CancelToken,
    ) -> Result<()>;
}

/// Describes a stage. See [`Pipe::stages`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct StageInfo {
    /// See [`Pipe::stage_name`].
    pub name: &'static str,
    /// Whether `Runtime::concurrency_stage` applies to it.
    pub workers: bool,
}

impl StageInfo {
    /// A stage that always has one worker.
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            workers: false,
        }
    }

    pub(crate) fn with_workers(name: &'static str) -> Self {
        Self {
            name,
            workers: true,
        }
    }
}
