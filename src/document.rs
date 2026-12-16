//! The data that flows through a RAG ingestion pipeline:
//! [`Document`] → [`Chunk`] → [`EmbeddedChunk`].

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::error::{Error, Result, io_error_at};

/// Arbitrary JSON attributes, typically stored next to the vector for filtering.
pub type Metadata = serde_json::Map<String, Value>;

/// Byte order mark.
const BOM: char = '\u{feff}';

/// A source text, before chunking.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Document {
    /// Identifies the source across runs: a path, URL or database key. Chunk
    /// ids derive from it, so it must be stable and unique.
    pub id: String,
    /// The whole content.
    pub text: String,
    /// Copied to every chunk of the document.
    #[serde(default)]
    pub metadata: Metadata,
}

impl Document {
    /// A document without metadata.
    pub fn new(id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            text: text.into(),
            metadata: Metadata::new(),
        }
    }

    /// Add one metadata entry.
    pub fn with_metadata(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.metadata.insert(key.into(), value.into());
        self
    }

    /// Read a UTF-8 file. The path, as given, becomes the document id.
    ///
    /// A byte order mark at the start, as some Windows programs write, is left
    /// out of the text. Chunk ranges do not count it.
    ///
    /// Fits `try_map`, which adds retries, skipping and concurrency:
    ///
    /// ```
    /// use ragpipe::document::Document;
    /// use ragpipe::pipeline::adapters_try::TryMapPipe;
    ///
    /// // A pipeline fed with paths through its `tx`.
    /// let load = TryMapPipe::new("load", Document::from_file::<std::path::PathBuf>);
    /// ```
    pub async fn from_file<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        let read = tokio::fs::read_to_string(path).await;
        let mut text = read.map_err(|e| io_error_at(path, e))?;
        if text.starts_with(BOM) {
            text.drain(..BOM.len_utf8());
        }
        Ok(Self::new(path.to_string_lossy(), text))
    }
}

/// A piece of a [`Document`], sized for embedding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Chunk {
    /// Same document id, headings and text give the same id. See [`ChunkId`].
    pub id: ChunkId,
    /// The [`Document::id`] it comes from.
    pub document_id: String,
    /// Position among the chunks of the document, from 0.
    pub index: usize,
    /// The piece itself, without headings.
    pub text: String,
    /// Byte range of `text` within the document's text, for citations.
    pub range: Range<usize>,
    /// Titles of the sections the chunk is in, outermost first. Only filled by
    /// chunkers that understand document structure.
    #[serde(default)]
    pub headings: Vec<String>,
    /// Size of [`Chunk::embedding_text`], in tokens of the chunker's tokenizer.
    pub size: usize,
    /// Copied from the document.
    #[serde(default)]
    pub metadata: Metadata,
}

impl Chunk {
    /// The text to embed: the headings, if any, followed by the chunk's text.
    ///
    /// Including them helps retrieval, since a passage often does not repeat
    /// what its section is about.
    pub fn embedding_text(&self) -> String {
        embedding_text(&self.headings, &self.text)
    }

    /// Attach the vector computed for this chunk.
    pub fn with_embedding(self, embedding: Vec<f32>) -> EmbeddedChunk {
        EmbeddedChunk {
            chunk: self,
            embedding,
        }
    }
}

pub(crate) fn embedding_text(headings: &[String], text: &str) -> String {
    if headings.is_empty() {
        return text.to_owned();
    }
    format!("{}\n\n{text}", headings.join(" > "))
}

/// A [`Chunk`] with its vector, ready to be stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EmbeddedChunk {
    /// What was embedded.
    pub chunk: Chunk,
    /// The vector of [`Chunk::embedding_text`].
    pub embedding: Vec<f32>,
}

/// Deterministic chunk identifier, formatted as a UUID.
///
/// It is a hash of the document id and of what gets embedded (headings and
/// text), not of the position. Ingesting a document again therefore overwrites
/// its chunks instead of duplicating them, and chunks that did not change keep
/// their id even if text was inserted before them. Identical chunks within one
/// document are told apart by their order.
///
/// The UUID format (version 8) is accepted as a key by common vector stores.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChunkId([u8; 16]);

impl ChunkId {
    pub(crate) fn from_hash(hash: [u8; 32]) -> Self {
        let mut id = [0; 16];
        id.copy_from_slice(&hash[..16]);
        id[6] = (id[6] & 0x0F) | 0x80; // version 8: custom
        id[8] = (id[8] & 0x3F) | 0x80; // RFC 9562 variant
        Self(id)
    }

    /// The inverse of [`ChunkId::as_bytes`], for ids read from a store.
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The 16 bytes of the UUID.
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, byte) in self.0.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ChunkId({self})")
    }
}

impl FromStr for ChunkId {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        let invalid = || Error::Message(format!("invalid chunk id {s:?}"));
        let well_formed = s.len() == 36
            && s.bytes().enumerate().all(|(i, b)| match i {
                8 | 13 | 18 | 23 => b == b'-',
                _ => b.is_ascii_hexdigit(),
            });
        if !well_formed {
            return Err(invalid());
        }
        u128::from_str_radix(&s.replace('-', ""), 16)
            .map(|id| Self(id.to_be_bytes()))
            .map_err(|_| invalid())
    }
}

impl Serialize for ChunkId {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ChunkId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
