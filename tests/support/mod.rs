//! A store in memory, a counting embedder, and checks that every store must
//! pass.
#![allow(dead_code)] // each test file uses a part

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ragpipe::chunk::Chars;
use ragpipe::document::{Chunk, ChunkId};
use ragpipe::embed::embed_with;
use ragpipe::error::{Error, Result};
use ragpipe::incremental::{IncrementalStats, MODEL_KEY};
use ragpipe::prelude::*;
use ragpipe::store::ScoredChunk;
use serde_json::json;

#[derive(Default)]
pub struct MemoryStore {
    pub chunks: Mutex<BTreeMap<ChunkId, EmbeddedChunk>>,
}

#[async_trait]
impl VectorStore for MemoryStore {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        tokio::task::yield_now().await;
        let new = chunks.iter().map(|item| (item.chunk.id, item.clone()));
        self.chunks.lock().unwrap().extend(new);
        tokio::task::yield_now().await;
        Ok(())
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        let mut chunks = self.chunks.lock().unwrap();
        chunks.retain(|_, item| item.chunk.document_id != document_id);
        Ok(())
    }

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        tokio::task::yield_now().await;
        let found = {
            let chunks = self.chunks.lock().unwrap();
            let chunks = chunks.values().map(|item| item.chunk.clone());
            chunks.filter(|c| c.document_id == document_id).collect()
        };
        tokio::task::yield_now().await;
        Ok(found)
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
        tokio::task::yield_now().await;
        let mut chunks = self.chunks.lock().unwrap();
        ids.iter().for_each(|id| drop(chunks.remove(id)));
        Ok(())
    }

    async fn search(&self, _embedding: &[f32], _limit: usize) -> Result<Vec<ScoredChunk>> {
        unimplemented!()
    }
}

/// Embeds as `[length, 1, version + 1]`, and fails if a text contains "poison".
#[derive(Default)]
pub struct CountingEmbedder {
    pub texts: AtomicUsize,
    /// Another version counts as another model.
    pub version: u8,
}

#[async_trait]
impl Embedder for CountingEmbedder {
    fn model(&self) -> String {
        format!("counting v{}", self.version)
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        if texts.iter().any(|text| text.contains("poison")) {
            return Err(Error::pipeline("poison"));
        }
        self.texts.fetch_add(texts.len(), Ordering::SeqCst);
        tokio::task::yield_now().await;
        Ok(texts
            .iter()
            .map(|t| vec![t.len() as f32, 1.0, f32::from(self.version) + 1.0])
            .collect())
    }
}

pub fn chunker() -> TextChunker<Chars> {
    TextChunker::new(Chars, 30)
}

/// Ingest `documents` in one run. Returns its result, the chunks embedded and
/// what `Incremental` counted.
pub async fn ingest(
    store: Arc<dyn VectorStore>,
    documents: Vec<Document>,
    batch: usize,
    workers: usize,
) -> (Result<()>, usize, IncrementalStats) {
    ingest_with_version(0, store, documents, batch, workers).await
}

pub async fn ingest_with_version(
    version: u8,
    store: Arc<dyn VectorStore>,
    documents: Vec<Document>,
    batch: usize,
    workers: usize,
) -> (Result<()>, usize, IncrementalStats) {
    let embedder = Arc::new(CountingEmbedder {
        version,
        ..Default::default()
    });
    let incremental = Incremental::new(store, &embedder);
    let pipeline = incremental
        .changes(chunker())
        .flatten()
        .pipe(Batcher::new(batch))
        .pipe(embed_with(embedder.clone()))
        .pipe(incremental.store());
    let rt = Runtime::new()
        .concurrency_stage("embed", workers)
        .concurrency_stage("store", workers);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
    for document in documents {
        if tx.send(document).await.is_err() {
            break;
        }
    }
    drop(tx);
    let result = handle.await.unwrap();
    let texts = embedder.texts.load(Ordering::SeqCst);
    (result, texts, incremental.stats())
}

fn by_index(mut chunks: Vec<Chunk>) -> Vec<Chunk> {
    chunks.sort_by_key(|chunk| chunk.index);
    chunks
}

/// The store has exactly the chunks of these documents.
pub async fn assert_stored(store: &dyn VectorStore, documents: &[Document]) {
    for document in documents {
        let stored = store.document_chunks(&document.id).await.unwrap();
        let mut expected = chunker().chunk(document);
        for chunk in &mut expected {
            let model = CountingEmbedder::default().model().into();
            chunk.metadata.insert(MODEL_KEY.into(), model);
        }
        assert_eq!(by_index(stored), expected);
    }
}

/// What every `VectorStore` must do. `store` is empty and takes 3 dimensions.
pub async fn check_store(store: Arc<dyn VectorStore>) {
    // Enough chunks to need several pages.
    let text: String = (0..1_300).map(|i| format!("Sentence {i}. ")).collect();
    let long = Document::new("long", text).with_metadata("n", 1);
    let other = Document::new("long 2", "Another document.");
    let chunks = TextChunker::new(Chars, 12).chunk(&long);
    assert!(chunks.len() > 1_200);
    let items: Vec<_> = chunks
        .iter()
        .map(|c| c.clone().with_embedding(vec![1.0, 0.0, 0.0]))
        .collect();
    store.upsert(&items).await.unwrap();
    let mut single = chunker().chunk(&other);
    let item = single[0].clone().with_embedding(vec![0.0, 1.0, 0.0]);
    store.upsert(&[item]).await.unwrap();
    assert_eq!(
        by_index(store.document_chunks("long").await.unwrap()),
        chunks
    );
    assert!(store.document_chunks("missing").await.unwrap().is_empty());

    // `update` changes everything but the vector, and creates nothing.
    single[0].headings = vec!["New, \"heading\"".into()];
    single[0].index = 9;
    single[0].metadata = json!({"new": [1, null]}).as_object().unwrap().clone();
    let missing = chunker().chunk(&Document::new("missing", "x"));
    let updates = [single.clone(), missing.clone()].concat();
    store.update(&updates).await.unwrap();
    store.update(&[]).await.unwrap();
    assert_eq!(store.document_chunks("long 2").await.unwrap(), single);
    assert!(store.document_chunks("missing").await.unwrap().is_empty());

    // So does a large one.
    let moved: Vec<_> = chunks
        .iter()
        .cloned()
        .map(|mut chunk| {
            chunk.index += 5;
            chunk
        })
        .collect();
    store.update(&moved).await.unwrap();
    assert_eq!(
        by_index(store.document_chunks("long").await.unwrap()),
        moved
    );

    let (gone, kept) = moved.split_at(1_000);
    let mut ids: Vec<_> = gone.iter().map(|c| c.id).collect();
    ids.push(missing[0].id);
    store.delete(&ids).await.unwrap();
    store.delete(&[]).await.unwrap();
    assert_eq!(by_index(store.document_chunks("long").await.unwrap()), kept);
    store.delete_document("long").await.unwrap();
    assert!(store.document_chunks("long").await.unwrap().is_empty());
    assert_eq!(store.document_chunks("long 2").await.unwrap(), single);
    store.delete_document("long 2").await.unwrap();

    // And all of it together, through a pipeline.
    let version = |middle: &str, n: i64| {
        let text = format!("One paragraph here.\n\n{middle}\n\nThe last paragraph.");
        Document::new("a", text).with_metadata("meta", json!({"f": 1.5, "n": n, "s": null}))
    };
    let first = version("Will change soon.", 1);
    let (result, embedded, _) = ingest(store.clone(), vec![first.clone()], 2, 1).await;
    result.unwrap();
    assert_eq!(embedded, 3);
    let (result, embedded, stats) = ingest(store.clone(), vec![first], 2, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.unchanged, stats.updated), (0, 3, 0));
    let second = version("This is the new text.", 2);
    let (result, embedded, stats) = ingest(store.clone(), vec![second.clone()], 2, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.updated, stats.deleted), (1, 2, 1));
    assert_stored(&*store, &[second]).await;
    store.delete_document("a").await.unwrap();
}
