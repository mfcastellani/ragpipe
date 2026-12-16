//! The smallest useful `VectorStore`: everything in a map, and searches that
//! compare all of it.

use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use ragpipe::document::{Chunk, ChunkId, EmbeddedChunk};
use ragpipe::error::Result;
use ragpipe::store::{ScoredChunk, VectorStore};

#[derive(Default)]
pub struct MemoryStore {
    chunks: Mutex<BTreeMap<ChunkId, EmbeddedChunk>>,
}

#[async_trait]
impl VectorStore for MemoryStore {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        let new = chunks.iter().map(|item| (item.chunk.id, item.clone()));
        self.chunks.lock().unwrap().extend(new);
        Ok(())
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        let mut chunks = self.chunks.lock().unwrap();
        chunks.retain(|_, item| item.chunk.document_id != document_id);
        Ok(())
    }

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        let chunks = self.chunks.lock().unwrap();
        let chunks = chunks.values().map(|item| &item.chunk);
        let of_document = chunks.filter(|chunk| chunk.document_id == document_id);
        Ok(of_document.cloned().collect())
    }

    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        let mut stored = self.chunks.lock().unwrap();
        for chunk in chunks {
            if let Some(item) = stored.get_mut(&chunk.id) {
                item.chunk = chunk.clone();
            }
        }
        Ok(())
    }

    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        self.chunks
            .lock()
            .unwrap()
            .retain(|id, _| !ids.contains(id));
        Ok(())
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        let chunks = self.chunks.lock().unwrap();
        let mut hits: Vec<_> = chunks
            .values()
            .map(|item| ScoredChunk {
                score: cosine(embedding, &item.embedding),
                chunk: item.chunk.clone(),
            })
            .collect();
        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        hits.truncate(limit);
        Ok(hits)
    }
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(a, b)| a * b).sum::<f32>();
    dot(a, b) / (dot(a, a) * dot(b, b)).sqrt().max(f32::MIN_POSITIVE)
}
