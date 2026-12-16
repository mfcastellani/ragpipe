//! Ingest Markdown files into Qdrant, then search them
//!
//! Start a server, then run:
//!   docker run -p 6334:6334 qdrant/qdrant
//!   cargo run --example qdrant --features markdown,tiktoken,qdrant -- "how do retries work?"
//!
//! Everything is real except the embeddings: see `HashEmbedder`, and the
//! `openai` example for real ones.

mod common;

use std::path::PathBuf;

use common::{DIMENSIONS, HashEmbedder, markdown_files};
use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::error::Result;
use ragpipe::prelude::*;
use ragpipe::store::qdrant::{self, QdrantStore};

#[tokio::main]
async fn main() -> Result<()> {
    let question = std::env::args()
        .nth(1)
        .unwrap_or("how do retries work?".into());
    let url = std::env::var("QDRANT_URL").unwrap_or("http://localhost:6334".into());

    let store = QdrantStore::connect(&url, "ragpipe_example")?;
    store.ensure_collection(DIMENSIONS as u64).await?;

    // Run it twice: the second time there is nothing to embed.
    let incremental = Incremental::new(store.clone(), &HashEmbedder);
    let retry = RetryPolicy::new(5)
        .retry_if(qdrant::is_transient)
        .retry_after(qdrant::retry_after);
    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .pipe(incremental.changes(MarkdownChunker::new(Tiktoken::cl100k_base(), 256).overlap(32)))
        .with_retry(retry.clone())
        .flatten()
        .pipe(Batcher::new(64))
        .pipe(embed_with(HashEmbedder))
        .pipe(incremental.store())
        .with_retry(retry);

    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    for path in markdown_files() {
        if tx.send(path).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    println!("{:?}\n\n{question}", incremental.stats());
    let query = HashEmbedder.embed_query(&question).await?;
    for hit in store.search(&query, 5).await? {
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
