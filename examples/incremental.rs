//! Embed only what changed
//!
//!   cargo run --example incremental
//!
//! Ingests three versions of the same documents and shows how many chunks each
//! run embeds. Needs no services.

mod common;

use std::sync::Arc;

use common::HashEmbedder;
use common::memory_store::MemoryStore;
use ragpipe::chunk::Chars;
use ragpipe::error::Result;
use ragpipe::prelude::*;

async fn ingest(store: Arc<MemoryStore>, documents: Vec<Document>) -> Result<()> {
    let incremental = Incremental::new(store, &HashEmbedder);
    let pipeline = incremental
        .changes(TextChunker::new(Chars, 60))
        .flatten()
        .pipe(Batcher::new(16))
        .pipe(embed_with(HashEmbedder))
        .pipe(incremental.store());

    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    for document in documents {
        if tx.send(document).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    let stats = incremental.stats();
    println!(
        "embedded {}, moved {}, unchanged {}, deleted {}",
        stats.added, stats.updated, stats.unchanged, stats.deleted
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let faq = Document::new("faq", "Passwords are reset from the login page.");
    let guide = |paragraphs: &[&str]| Document::new("guide", paragraphs.join("\n\n"));
    let install = "Install the tool with cargo, then run it once to configure.";
    let usage = "Run it every night to keep the index up to date.";

    print!("first run:        ");
    let first = guide(&[install, usage]);
    ingest(store.clone(), vec![faq.clone(), first.clone()]).await?;

    print!("nothing changed:  ");
    ingest(store.clone(), vec![faq.clone(), first]).await?;

    // The introduction is new and the last paragraph was edited.
    print!("guide was edited: ");
    let intro = "This guide is about the nightly index.";
    let usage = "Run it every hour to keep the index up to date.";
    ingest(store.clone(), vec![faq, guide(&[intro, install, usage])]).await?;

    println!("\nstored version of the guide:");
    let mut chunks = store.document_chunks("guide").await?;
    chunks.sort_by_key(|chunk| chunk.index);
    for chunk in chunks {
        println!("{}  {}", chunk.id, chunk.text);
    }
    Ok(())
}
