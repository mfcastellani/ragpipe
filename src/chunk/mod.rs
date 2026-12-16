//! Splitting documents into chunks.
//!
//! | Chunker | Cuts at |
//! |---|---|
//! | [`TokenChunker`] | a fixed number of tokens, wherever that falls |
//! | [`TextChunker`] | paragraphs, then sentences, lines and words |
//! | `MarkdownChunker` (feature `markdown`) | sections, then like `TextChunker` |
//! | [`ByteChunker`](bytes::ByteChunker) | a number of bytes, on raw streams |
//!
//! All but the last implement [`Chunker`], turn a [`Document`] into [`Chunk`]s,
//! and measure size with a [`Tokenizer`].

/// Splitting raw bytes.
pub mod bytes;
#[cfg(feature = "markdown")]
mod markdown;
mod text;
mod tokenizer;
mod window;

use std::collections::HashMap;
use std::future::{Ready, ready};
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(feature = "markdown")]
pub use self::markdown::MarkdownChunker;
pub use self::text::{TextChunker, TokenChunker};
#[cfg(feature = "tiktoken")]
pub use self::tokenizer::Tiktoken;
pub use self::tokenizer::{Chars, Tokenizer};
use crate::document::{Chunk, ChunkId, Document};
use crate::error::Result;
use crate::pipeline::adapters_try::{ByRef, TryMapPipe};
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::{self, StageIo};

/// Where a chunk lies in its document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Span {
    /// Byte range within the text, on character boundaries.
    pub range: Range<usize>,
    /// See [`Chunk::size`].
    pub size: usize,
    /// See [`Chunk::headings`].
    pub headings: Vec<String>,
}

/// Decides where to split a text.
///
/// Implementing [`split`](Chunker::split) is enough: every `Chunker` is also a
/// `Pipe<Document, Chunk>`, with the stage name `"chunker"`. Ids, positions and
/// metadata are filled in for you. That stage has one worker: see [`chunk_with`]
/// for more.
pub trait Chunker: Send + Sync {
    /// Split `text` into spans, in order. They may overlap.
    fn split(&self, text: &str) -> Vec<Span>;

    /// Chunk one document, without a pipeline.
    fn chunk(&self, document: &Document) -> Vec<Chunk> {
        let mut builder = ChunkBuilder::new(document);
        self.split(&document.text)
            .into_iter()
            .map(|span| builder.build(span))
            .collect()
    }
}

#[async_trait]
impl<C: Chunker> Pipe<Document, Chunk> for C {
    fn stage_name(&self) -> &'static str {
        "chunker"
    }

    async fn process(
        &self,
        mut input: Receiver<Document>,
        output: Sender<Chunk>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new("chunker", &cancel);
        while let Some(document) = io.recv(&mut input).await {
            let mut started = Instant::now();
            let mut builder = ChunkBuilder::new(&document);
            for span in self.split(&document.text) {
                if !io.send(&output, builder.build(span)).await {
                    return Ok(());
                }
                stage::yield_if_slow(started).await;
                started = Instant::now();
            }
        }
        Ok(())
    }
}

type ChunksFuture = Ready<Result<Vec<Chunk>>>;

/// A stage, also named `"chunker"`, that can chunk several documents in parallel.
///
/// Its output is one `Vec` per document, so follow it with `flatten`. Worth it
/// when chunking is the bottleneck, which `Metrics` shows.
/// The `changes` stage of [`Incremental`](crate::incremental::Incremental) already
/// does this.
///
/// ```
/// use ragpipe::chunk::{Chars, chunk_with};
/// use ragpipe::prelude::*;
///
/// let pipeline = chunk_with(TextChunker::new(Chars, 2_000))
///     .flatten()
///     .pipe(Batcher::new(64));
/// let rt = Runtime::new().concurrency_stage("chunker", 4);
/// # let _ = (rt, pipeline.map(|_| ()));
/// ```
pub fn chunk_with<C: Chunker + 'static>(
    chunker: C,
) -> TryMapPipe<impl Fn(Arc<Document>) -> ChunksFuture + Send + Sync + 'static, ByRef> {
    TryMapPipe::by_ref("chunker", move |document: Arc<Document>| {
        ready(Ok(chunker.chunk(&document)))
    })
}

/// Turns the spans of one document into chunks.
struct ChunkBuilder<'a> {
    document: &'a Document,
    next_index: usize,
    /// How many times each content has been seen, to keep ids unique.
    seen: HashMap<[u8; 32], u64>,
}

impl<'a> ChunkBuilder<'a> {
    fn new(document: &'a Document) -> Self {
        Self {
            document,
            next_index: 0,
            seen: HashMap::new(),
        }
    }

    fn build(&mut self, span: Span) -> Chunk {
        let text = &self.document.text[span.range.clone()];
        let index = self.next_index;
        self.next_index += 1;
        Chunk {
            id: self.id(&span.headings, text),
            document_id: self.document.id.clone(),
            index,
            text: text.to_owned(),
            range: span.range,
            headings: span.headings,
            size: span.size,
            metadata: self.document.metadata.clone(),
        }
    }

    /// Changing this changes every stored id: bump the prefix if you must.
    fn id(&mut self, headings: &[String], text: &str) -> ChunkId {
        let mut hasher = Sha256::new_with_prefix(b"ragpipe chunk v1");
        let mut field = |value: &str| {
            // Length-prefixed, so fields cannot run into each other.
            hasher.update((value.len() as u64).to_le_bytes());
            hasher.update(value);
        };
        field(&self.document.id);
        field(text);
        headings.iter().for_each(|heading| field(heading));
        let content: [u8; 32] = hasher.finalize().into();

        let occurrence = self.seen.entry(content).or_default();
        let hash = if *occurrence == 0 {
            content
        } else {
            Sha256::new_with_prefix(content)
                .chain_update(occurrence.to_le_bytes())
                .finalize()
                .into()
        };
        *occurrence += 1;
        ChunkId::from_hash(hash)
    }
}
