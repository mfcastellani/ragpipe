use super::window::{Cut, Window};
use super::{Chunker, Span, Tokenizer};

/// Splits text into windows of up to `max_size` tokens, wherever that falls.
///
/// Characters are never split, but words and sentences are. Prefer
/// [`TextChunker`] unless you need uniform chunks.
#[derive(Debug, Clone)]
pub struct TokenChunker<T> {
    tokenizer: T,
    max_size: usize,
    overlap: usize,
}

/// Splits text at paragraphs, falling back to sentences, lines and words.
///
/// It takes as much text as fits and cuts at the best boundary in the second
/// half of it, so chunks are coherent and reasonably full. It serves the same
/// purpose as the "recursive" splitters of other libraries.
#[derive(Debug, Clone)]
pub struct TextChunker<T> {
    tokenizer: T,
    max_size: usize,
    overlap: usize,
}

impl<T: Tokenizer> TokenChunker<T> {
    /// `max_size` is in tokens (minimum 1). Only a character that is larger
    /// than that by itself can exceed it.
    pub fn new(tokenizer: T, max_size: usize) -> Self {
        Self {
            tokenizer,
            max_size: max_size.max(1),
            overlap: 0,
        }
    }

    /// Repeat about this many tokens from the end of the previous chunk.
    ///
    /// Limited to half of `max_size`.
    pub fn overlap(mut self, tokens: usize) -> Self {
        self.overlap = tokens.min(self.max_size / 2);
        self
    }
}

impl<T: Tokenizer> TextChunker<T> {
    /// `max_size` is in tokens (minimum 1). Only a character that is larger
    /// than that by itself can exceed it.
    pub fn new(tokenizer: T, max_size: usize) -> Self {
        Self {
            tokenizer,
            max_size: max_size.max(1),
            overlap: 0,
        }
    }

    /// Repeat up to this many tokens from the end of the previous chunk,
    /// starting on a whole word.
    ///
    /// Limited to half of `max_size`.
    pub fn overlap(mut self, tokens: usize) -> Self {
        self.overlap = tokens.min(self.max_size / 2);
        self
    }
}

impl<T: Tokenizer> Chunker for TokenChunker<T> {
    fn split(&self, text: &str) -> Vec<Span> {
        split_all(
            &self.tokenizer,
            self.max_size,
            self.overlap,
            Cut::Anywhere,
            text,
        )
    }
}

impl<T: Tokenizer> Chunker for TextChunker<T> {
    fn split(&self, text: &str) -> Vec<Span> {
        let cut = Cut::Natural { keep_whole: &[] };
        split_all(&self.tokenizer, self.max_size, self.overlap, cut, text)
    }
}

fn split_all(
    tokenizer: &impl Tokenizer,
    max_size: usize,
    overlap: usize,
    cut: Cut<'_>,
    text: &str,
) -> Vec<Span> {
    let mut spans = Vec::new();
    Window {
        text,
        token_ends: &tokenizer.token_ends(text),
        max_size,
        overlap,
        measure: &|piece| tokenizer.count(piece),
        cut,
    }
    .split(0..text.len(), |range, size| {
        spans.push(Span {
            range,
            size,
            headings: Vec::new(),
        })
    });
    spans
}
