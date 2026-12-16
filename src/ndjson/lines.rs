//! Line splitting and parsing shared by `NdjsonDecoder` and `NdjsonSource`.

use std::sync::Arc;

use serde::de::DeserializeOwned;
use tokio::sync::mpsc::Sender;

use crate::error::{Error, Result};
use crate::pipeline::stage::StageIo;

const DEFAULT_MAX_LINE_BYTES: usize = 1024 * 1024;

/// A line that could not be turned into an item.
#[derive(Debug)]
#[non_exhaustive]
pub struct InvalidLine<'a> {
    /// 1-based position in the stream.
    pub line_number: u64,
    /// Raw content. Cut at `max_line_bytes` if the line was too long.
    pub line: &'a [u8],
    /// What is wrong with it.
    pub error: &'a Error,
}

/// What to do about an [`InvalidLine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineAction {
    /// Drop the line and continue with the next one.
    Skip,
    /// Fail the stage with the line's error.
    Fail,
}

type InvalidLineHandler = Arc<dyn for<'a> Fn(InvalidLine<'a>) -> LineAction + Send + Sync>;

pub(crate) struct LineConfig {
    pub max_line_bytes: usize,
    pub allow_empty_lines: bool,
    pub on_invalid_line: Option<InvalidLineHandler>,
}

impl Default for LineConfig {
    fn default() -> Self {
        Self {
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            allow_empty_lines: false,
            on_invalid_line: None,
        }
    }
}

/// Parses a stream of byte chunks into items, one per line, and sends them.
pub(crate) struct LineParser<'a, T> {
    config: &'a LineConfig,
    output: Sender<T>,
    pub io: StageIo,
    /// Start of the current line, from previous chunks.
    partial: Vec<u8>,
    line_number: u64,
    /// The current line was too long and skipped; ignore the rest of it.
    discarding: bool,
}

impl<'a, T> LineParser<'a, T>
where
    T: DeserializeOwned + Send + 'static,
{
    pub fn new(config: &'a LineConfig, output: Sender<T>, io: StageIo) -> Self {
        Self {
            config,
            output,
            io,
            partial: Vec::new(),
            line_number: 1,
            discarding: false,
        }
    }

    /// Process a chunk. `Ok(false)` means the stage should stop.
    pub async fn feed(&mut self, mut chunk: &[u8]) -> Result<bool> {
        while let Some(newline) = chunk.iter().position(|&b| b == b'\n') {
            self.append(&chunk[..newline])?;
            if !self.end_line().await? {
                return Ok(false);
            }
            chunk = &chunk[newline + 1..];
        }
        self.append(chunk)?;
        Ok(true)
    }

    /// Process a last line that has no trailing newline.
    pub async fn finish(mut self) -> Result<()> {
        if !self.line().is_empty() {
            self.end_line().await?;
        }
        Ok(())
    }

    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        if self.discarding {
            return Ok(());
        }
        let max = self.config.max_line_bytes;
        let room = max - self.partial.len();
        if bytes.len() <= room {
            self.partial.extend_from_slice(bytes);
            return Ok(());
        }

        self.partial.extend_from_slice(&bytes[..room]);
        let error = Error::stage(
            "ndjson",
            format!("line {} exceeded max_line_bytes ({max})", self.line_number),
        );
        self.reject(&self.partial, error)?;
        self.partial.clear();
        self.discarding = true;
        Ok(())
    }

    async fn end_line(&mut self) -> Result<bool> {
        let item = if self.discarding {
            None
        } else {
            self.parse_line()?
        };
        self.partial.clear();
        self.discarding = false;
        self.line_number += 1;

        match item {
            Some(item) => Ok(self.io.send(&self.output, item).await),
            None => Ok(true),
        }
    }

    /// The current line, without the byte order mark that some Windows programs
    /// put at the start of a file.
    fn line(&self) -> &[u8] {
        match self.partial.strip_prefix(b"\xEF\xBB\xBF") {
            Some(line) if self.line_number == 1 => line,
            _ => &self.partial,
        }
    }

    fn parse_line(&self) -> Result<Option<T>> {
        let line = self.line();
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() && self.config.allow_empty_lines {
            return Ok(None);
        }
        match serde_json::from_slice(line) {
            Ok(item) => Ok(Some(item)),
            Err(err) => {
                let error = Error::stage(
                    "ndjson",
                    format!(
                        "failed to parse line {} ({} bytes, preview: {:?}): {err}",
                        self.line_number,
                        line.len(),
                        preview(line),
                    ),
                );
                self.reject(line, error).map(|()| None)
            }
        }
    }

    /// `Ok` if the line should be skipped, `Err` if the stage should fail.
    fn reject(&self, line: &[u8], error: Error) -> Result<()> {
        let action = match &self.config.on_invalid_line {
            Some(handler) => handler(InvalidLine {
                line_number: self.line_number,
                line,
                error: &error,
            }),
            None => LineAction::Fail,
        };
        match action {
            LineAction::Skip => Ok(()),
            LineAction::Fail => Err(error),
        }
    }
}

fn preview(line: &[u8]) -> String {
    const PREVIEW_LEN: usize = 80;
    let text = String::from_utf8_lossy(line);
    let mut chars = text.chars();
    let mut short: String = chars.by_ref().take(PREVIEW_LEN).collect();
    if chars.next().is_some() {
        short.push_str("...");
    }
    short
}
