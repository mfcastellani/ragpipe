use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage;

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
        while let Some(chunk) = stage::recv(&mut input, &cancel, self.stage_name()).await {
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
