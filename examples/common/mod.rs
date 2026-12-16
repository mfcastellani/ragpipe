//! Shared by the examples, so that they run without an embedding model or a
//! vector store.
#![allow(dead_code)] // each example uses a part

pub mod memory_store;

use async_trait::async_trait;
use ragpipe::embed::Embedder;
use ragpipe::error::Result;

pub const DIMENSIONS: usize = 1024;

/// Counts words, hashed into a fixed number of dimensions.
///
/// It finds shared words and not meaning. Use a real model, such as
/// `OpenAiEmbedder`, for anything but a demonstration.
#[derive(Clone)]
pub struct HashEmbedder;

#[async_trait]
impl Embedder for HashEmbedder {
    fn model(&self) -> String {
        "word hashes".into()
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|text| hash_words(text)).collect())
    }
}

fn hash_words(text: &str) -> Vec<f32> {
    let mut vector = vec![0.0; DIMENSIONS];
    for word in text.to_lowercase().split(|c: char| !c.is_alphanumeric()) {
        if word.len() > 3 {
            // FNV-1a
            let hash = word.bytes().fold(0xcbf29ce484222325u64, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
            });
            vector[(hash % DIMENSIONS as u64) as usize] += 1.0;
        }
    }
    vector
}

/// The README, the changelog and everything in `docs`.
pub fn markdown_files() -> Vec<std::path::PathBuf> {
    let mut paths = vec!["README.md".into(), "CHANGELOG.md".into()];
    if let Ok(docs) = std::fs::read_dir("docs") {
        paths.extend(docs.flatten().map(|entry| entry.path()));
    }
    paths
}
