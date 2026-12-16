//! Ingest Markdown files into Postgres, then search them
//!
//! Start a server, then run:
//!   docker run -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg18
//!   cargo run --example pgvector --features markdown,tiktoken,pgvector -- "how do retries work?"
//!
//! Everything is real except the embeddings: see `HashEmbedder`, and the
//! `openai` example for real ones.

mod common;

use std::path::PathBuf;

use common::{DIMENSIONS, HashEmbedder, markdown_files};
use ragpipe::chunk::{MarkdownChunker, Tiktoken};
use ragpipe::error::Result;
use ragpipe::prelude::*;
use ragpipe::store::pgvector::{self, PgVectorStore};

#[tokio::main]
async fn main() -> Result<()> {
    let question = std::env::args()
        .nth(1)
        .unwrap_or("how do retries work?".into());
    let url = std::env::var("DATABASE_URL")
        .unwrap_or("postgres://postgres:postgres@localhost/postgres".into());

    let store = PgVectorStore::connect(&url, "ragpipe_example")?;
    store.ensure_table(DIMENSIONS as u64).await?;

    // Run it twice: the second time there is nothing to embed.
    let incremental = Incremental::new(store.clone(), &HashEmbedder);
    let retry = RetryPolicy::new(5).retry_if(pgvector::is_transient);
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

    // It is a normal table, so the rest of SQL is available too.
    let sql = "SELECT document_id, count(*), sum(size)::bigint
               FROM ragpipe_example GROUP BY document_id ORDER BY document_id";
    let rows: Vec<(String, i64, i64)> = pgvector::sqlx::query_as(sql)
        .fetch_all(store.pool())
        .await
        .map_err(ragpipe::error::Error::external)?;
    println!();
    for (document, chunks, tokens) in rows {
        println!("{document}: {chunks} chunks, {tokens} tokens");
    }
    Ok(())
}
