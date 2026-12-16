use std::sync::Arc;

/// Measures text in the units an embedding model is limited by.
///
/// Use the tokenizer of the model you embed with; otherwise chunks may be
/// larger than you think and get truncated. For a Hugging Face tokenizer,
/// return the end of each entry of `Encoding::get_offsets`.
pub trait Tokenizer: Send + Sync {
    /// Byte offset in `text` where each token ends, in order.
    ///
    /// Offsets may fall inside a character, since some tokenizers split them.
    fn token_ends(&self, text: &str) -> Vec<usize>;

    /// Number of tokens in `text`.
    fn count(&self, text: &str) -> usize {
        self.token_ends(text).len()
    }
}

impl<T: Tokenizer + ?Sized> Tokenizer for Arc<T> {
    fn token_ends(&self, text: &str) -> Vec<usize> {
        (**self).token_ends(text)
    }

    fn count(&self, text: &str) -> usize {
        (**self).count(text)
    }
}

/// Counts every character as a token.
///
/// Needs no vocabulary. As a rough guide, English averages 4 characters per
/// model token; other languages and code average fewer.
#[derive(Debug, Clone, Copy, Default)]
pub struct Chars;

impl Tokenizer for Chars {
    fn token_ends(&self, text: &str) -> Vec<usize> {
        text.char_indices().map(|(i, c)| i + c.len_utf8()).collect()
    }

    fn count(&self, text: &str) -> usize {
        text.chars().count()
    }
}

/// OpenAI tokenizers. The vocabularies are embedded, nothing is downloaded.
#[cfg(feature = "tiktoken")]
#[derive(Clone, Copy)]
pub struct Tiktoken(&'static tiktoken_rs::CoreBPE);

#[cfg(feature = "tiktoken")]
impl Tiktoken {
    /// Used by `text-embedding-3-small`, `text-embedding-3-large` and
    /// `text-embedding-ada-002`.
    pub fn cl100k_base() -> Self {
        Self(tiktoken_rs::cl100k_base_singleton())
    }

    /// Used by GPT-4o and later chat models.
    pub fn o200k_base() -> Self {
        Self(tiktoken_rs::o200k_base_singleton())
    }
}

#[cfg(feature = "tiktoken")]
impl Tokenizer for Tiktoken {
    fn token_ends(&self, text: &str) -> Vec<usize> {
        let mut end = 0;
        self.0
            .encode_ordinary(text)
            .into_iter()
            .map(|token| {
                let bytes = self.0.decode_bytes(&[token]);
                end += bytes.expect("token comes from this vocabulary").len();
                end
            })
            .collect()
    }

    fn count(&self, text: &str) -> usize {
        self.0.count_ordinary(text)
    }
}
