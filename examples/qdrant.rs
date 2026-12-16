//! Ingest Markdown files into Qdrant, then search them
//!
//! Start a server, then run:
//!   docker run -p 6334:6334 qdrant/qdrant
//!   cargo run --example qdrant --features markdown,tiktoken,qdrant -- "how do retries work?"
//!
//! Everything is real except the embeddings: `embed` hashes words into a
//! vector, so it finds shared words and not meaning. Replace it with a call to
//! your embedding model.

use std::path::PathBuf;

use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::document::Chunk;
use ragpipe::error::Result;
use ragpipe::pipeline::adapters_try::TryMapPipe;
use ragpipe::prelude::*;
use ragpipe::store::qdrant::{self, QdrantStore};
use ragpipe::store::upsert_into;

const DIMENSIONS: usize = 1024;

fn embed(text: &str) -> Vec<f32> {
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

#[tokio::main]
async fn main() -> Result<()> {
    let question = std::env::args()
        .nth(1)
        .unwrap_or("how do retries work?".into());
    let url = std::env::var("QDRANT_URL").unwrap_or("http://localhost:6334".into());

    let store = QdrantStore::connect(&url, "ragpipe_example")?;
    store.ensure_collection(DIMENSIONS as u64).await?;

    let old_versions = store.clone();
    let pipeline = TryMapPipe::new("load", move |path: PathBuf| {
        let store = old_versions.clone();
        async move {
            let document = Document::from_file(path).await?;
            // Remove chunks that the new version may no longer have.
            store.delete_document(&document.id).await?;
            Ok(document)
        }
    })
    .pipe(MarkdownChunker::new(Tiktoken::cl100k_base(), 256).overlap(32))
    .pipe(Batcher::new(64))
    .map(|batch: Vec<Chunk>| {
        batch
            .into_iter()
            .map(|chunk| {
                let vector = embed(&chunk.embedding_text());
                chunk.with_embedding(vector)
            })
            .collect::<Vec<_>>()
    })
    .pipe(
        upsert_into(store.clone()).with_retry(
            RetryPolicy::new(5)
                .retry_if(qdrant::is_transient)
                .retry_after(qdrant::retry_after),
        ),
    );

    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    let mut paths = vec![PathBuf::from("README.md"), PathBuf::from("CHANGELOG.md")];
    if let Ok(docs) = std::fs::read_dir("docs") {
        paths.extend(docs.flatten().map(|entry| entry.path()));
    }
    for path in paths {
        if tx.send(path).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    println!("{question}");
    for hit in store.search(&embed(&question), 5).await? {
        let chunk = hit.chunk;
        println!(
            "{:.3}  {}[{:?}]  {}",
            hit.score,
            chunk.document_id,
            chunk.range,
            chunk.headings.join(" > ")
        );
    }
    Ok(())
}
