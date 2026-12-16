//! A sink for trying out byte pipelines.

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::StageIo;

/// Final stage that prints the size of each message.
pub struct DebugSink;

#[async_trait]
impl Pipe<Bytes, ()> for DebugSink {
    fn stage_name(&self) -> &'static str {
        "debug_sink"
    }

    async fn process(
        &self,
        mut input: Receiver<Bytes>,
        _output: Sender<()>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        while let Some(chunk) = io.recv(&mut input).await {
            println!("chunk: {} bytes", chunk.len());
        }
        Ok(())
    }
}

impl Default for DebugSink {
    fn default() -> Self {
        Self
    }
}
