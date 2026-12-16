use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage;

/// Longest UTF-8 encoding of one character.
const MAX_CHAR_BYTES: usize = 4;

/// Splits a byte stream into chunks of at most `size` **bytes**.
///
/// Sizes are bytes, not model tokens.
///
/// - UTF-8 characters are never split. A character longer than `size` is
///   emitted whole, so chunks can reach 4 bytes when `size < 4`.
/// - By default all inputs are treated as one continuous stream, so chunk
///   boundaries do not depend on how the source happened to read the data. If
///   each input is a separate document, use [`ByteChunker::per_message`].
pub struct ByteChunker {
    size: usize,
    per_message: bool,
}

impl ByteChunker {
    /// `size` is the maximum chunk size in bytes (minimum 1).
    pub fn new(size: usize) -> Self {
        Self {
            size: size.max(1),
            per_message: false,
        }
    }

    /// Chunk each input message on its own, never joining data across messages.
    pub fn per_message(mut self) -> Self {
        self.per_message = true;
        self
    }

    /// Where to cut `data`, which must be longer than `self.size`.
    fn cut_point(&self, data: &[u8]) -> usize {
        let is_boundary = |i: usize| i >= data.len() || (data[i] & 0xC0) != 0x80;

        let earliest = self.size.saturating_sub(MAX_CHAR_BYTES - 1);
        if let Some(cut) = (earliest.max(1)..=self.size)
            .rev()
            .find(|&i| is_boundary(i))
        {
            return cut;
        }
        // Either the first character alone exceeds `size`, or this isn't UTF-8.
        (self.size..=MAX_CHAR_BYTES)
            .find(|&i| is_boundary(i))
            .unwrap_or(self.size)
    }

    /// Split the next chunk off `data`, or `None` if more input is needed.
    fn next_chunk(&self, data: &mut Bytes, at_end: bool) -> Option<Bytes> {
        // Mid-stream, look far enough ahead to see where a character ends.
        let needed = if at_end {
            self.size
        } else {
            self.size.saturating_add(MAX_CHAR_BYTES)
        };
        if data.len() > needed {
            let cut = self.cut_point(data);
            Some(data.split_to(cut))
        } else if at_end && !data.is_empty() {
            Some(std::mem::take(data))
        } else {
            None
        }
    }
}

#[async_trait]
impl Pipe<Bytes, Bytes> for ByteChunker {
    fn stage_name(&self) -> &'static str {
        "byte_chunker"
    }

    async fn process(
        &self,
        mut input: Receiver<Bytes>,
        output: Sender<Bytes>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let name = self.stage_name();
        let mut pending = Bytes::new();

        while let Some(data) = stage::recv(&mut input, &cancel, name).await {
            pending = if pending.is_empty() {
                data
            } else {
                let mut joined = BytesMut::with_capacity(pending.len() + data.len());
                joined.extend_from_slice(&pending);
                joined.extend_from_slice(&data);
                joined.freeze()
            };
            while let Some(chunk) = self.next_chunk(&mut pending, self.per_message) {
                if !stage::send(&output, chunk, &cancel, name).await {
                    return Ok(());
                }
            }
        }

        // After cancellation `send` refuses the leftovers.
        while let Some(chunk) = self.next_chunk(&mut pending, true) {
            if !stage::send(&output, chunk, &cancel, name).await {
                break;
            }
        }
        Ok(())
    }
}

impl Default for ByteChunker {
    fn default() -> Self {
        Self::new(1024)
    }
}
