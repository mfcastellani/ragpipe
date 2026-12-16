use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::{Error, Result, io_error_at};
use crate::ndjson::lines::{InvalidLine, LineAction, LineConfig, LineParser};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::{self, StageIo};

const DEFAULT_READ_CHUNK_BYTES: usize = 8 * 1024;

/// Stream NDJSON records directly from a file path.
///
/// This source reads the file in chunks, handles line boundaries across reads,
/// and deserializes each line as one JSON value. Reading starts when the stage
/// receives its `()` trigger; if the input closes without one, nothing is read.
pub struct NdjsonSource<T> {
    path: String,
    read_chunk_bytes: usize,
    lines: LineConfig,
    _marker: PhantomData<fn() -> T>,
}

impl<T> NdjsonSource<T> {
    /// Create a source from a file path.
    pub fn from_file(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            read_chunk_bytes: DEFAULT_READ_CHUNK_BYTES,
            lines: LineConfig::default(),
            _marker: PhantomData,
        }
    }

    /// Number of bytes read per filesystem call.
    pub fn read_chunk_bytes(mut self, n: usize) -> Self {
        self.read_chunk_bytes = n.max(1);
        self
    }

    /// Maximum number of bytes allowed for one NDJSON line.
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

#[async_trait]
impl<T> Pipe<(), T> for NdjsonSource<T>
where
    T: DeserializeOwned + Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        "ndjson_source"
    }

    async fn process(
        &self,
        mut input: Receiver<()>,
        output: Sender<T>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        if io.recv(&mut input).await.is_none() {
            return Ok(());
        }

        let mut file = File::open(&self.path)
            .await
            .map_err(|e| Error::stage_source("ndjson", io_error_at(self.path.as_ref(), e)))?;
        let mut read_buf = vec![0_u8; self.read_chunk_bytes];
        let mut parser = LineParser::new(&self.lines, output, io);

        loop {
            let Some(read) = cancel.run_until_cancelled(file.read(&mut read_buf)).await else {
                stage::log_cancelled(self.stage_name(), "read");
                return Ok(());
            };
            let n = read
                .map_err(|e| Error::stage_source("ndjson", io_error_at(self.path.as_ref(), e)))?;
            if n == 0 {
                return parser.finish().await;
            }
            if !parser.feed(&read_buf[..n]).await? {
                return Ok(());
            }
        }
    }
}
