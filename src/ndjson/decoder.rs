use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::ndjson::lines::{InvalidLine, LineAction, LineConfig, LineParser};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage;

/// Streaming NDJSON decoder.
///
/// Accepts `Bytes` chunks and emits one deserialized item per line.
/// Lines can cross chunk boundaries.
pub struct NdjsonDecoder<T> {
    lines: LineConfig,
    _marker: PhantomData<fn() -> T>,
}

impl<T> NdjsonDecoder<T> {
    /// Create a decoder with default limits.
    pub fn new() -> Self {
        Self {
            lines: LineConfig::default(),
            _marker: PhantomData,
        }
    }

    /// Maximum number of bytes allowed for a single NDJSON line.
    pub fn max_line_bytes(mut self, n: usize) -> Self {
        self.lines.max_line_bytes = n;
        self
    }

    /// Whether blank lines should be ignored.
    pub fn allow_empty_lines(mut self, yes: bool) -> Self {
        self.lines.allow_empty_lines = yes;
        self
    }

    /// Decide what happens to lines that are malformed or too long.
    ///
    /// Without a handler, the first one fails the stage.
    pub fn on_invalid_line<H>(mut self, handler: H) -> Self
    where
        H: for<'a> Fn(InvalidLine<'a>) -> LineAction + Send + Sync + 'static,
    {
        self.lines.on_invalid_line = Some(Arc::new(handler));
        self
    }
}

impl<T> Default for NdjsonDecoder<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl<T> Pipe<Bytes, T> for NdjsonDecoder<T>
where
    T: DeserializeOwned + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        "ndjson_decoder"
    }

    async fn process(
        &self,
        mut input: Receiver<Bytes>,
        output: Sender<T>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let name = self.stage_name();
        let mut parser = LineParser::new(&self.lines, output, cancel.clone(), name);

        while let Some(chunk) = stage::recv(&mut input, &cancel, name).await {
            if !parser.feed(&chunk).await? {
                return Ok(());
            }
        }
        // A line cut short by cancellation is not a malformed line.
        if cancel.is_cancelled() {
            return Ok(());
        }
        parser.finish().await
    }
}
