use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::{Result, io_error_at};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::{self, StageIo};

const DEFAULT_READ_CHUNK_BYTES: usize = 64 * 1024;

/// Streams a file as a sequence of `Bytes`, without loading it into memory.
///
/// Reading starts when the stage receives its `()` trigger. If the input closes
/// without one, the file is not read. Boundaries between messages are arbitrary
/// and an empty file produces no messages.
pub struct FsSource {
    path: String,
    read_chunk_bytes: usize,
}

impl FsSource {
    /// Stream the file at `path`.
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            read_chunk_bytes: DEFAULT_READ_CHUNK_BYTES,
        }
    }

    /// Maximum number of bytes per read, and so per message (default 64 KiB).
    pub fn read_chunk_bytes(mut self, n: usize) -> Self {
        self.read_chunk_bytes = n.max(1);
        self
    }
}

#[async_trait]
impl Pipe<(), Bytes> for FsSource {
    fn stage_name(&self) -> &'static str {
        "fs_source"
    }

    async fn process(
        &self,
        mut input: Receiver<()>,
        output: Sender<Bytes>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        if io.recv(&mut input).await.is_none() {
            return Ok(());
        }

        let file = File::open(&self.path)
            .await
            .map_err(|e| io_error_at(self.path.as_ref(), e))?;
        // `take` caps each read: `BytesMut` may have more capacity than asked.
        let mut file = file.take(0);
        loop {
            file.set_limit(self.read_chunk_bytes as u64);
            let mut buf = BytesMut::with_capacity(self.read_chunk_bytes);
            let Some(read) = cancel.run_until_cancelled(file.read_buf(&mut buf)).await else {
                stage::log_cancelled(self.stage_name(), "read");
                return Ok(());
            };
            let read = read.map_err(|e| io_error_at(self.path.as_ref(), e))?;
            if read == 0 || !io.send(&output, buf.freeze()).await {
                return Ok(());
            }
        }
    }
}
