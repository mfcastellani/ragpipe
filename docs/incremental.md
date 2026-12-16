# Incremental ingestion

Embedding is the slow and expensive part, and most documents do not change
between runs. `Incremental` compares each document with what the store already
has, and only new chunks go on to be embedded:

```rust,no_run
use std::path::PathBuf;

use ragpipe::chunk::Chars;
use ragpipe::prelude::*;

async fn ingest(
    embedder: impl Embedder + 'static,
    store: impl VectorStore + 'static,
    paths: Vec<PathBuf>,
) -> ragpipe::error::Result<()> {
    let incremental = Incremental::new(store, &embedder);
    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        .pipe(incremental.changes(TextChunker::new(Chars, 2_000))) // in place of the chunker
        .flatten()
        .pipe(Batcher::new(64))
        .pipe(embed_with(embedder))
        .pipe(incremental.store()); // in place of `upsert_into`

    let rt = Runtime::new()
        .concurrency_stage("changes", 8)
        .concurrency_stage("embed", 8);
    let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
    for path in paths {
        if tx.send(path).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;
    println!("{:?}", incremental.stats());
    Ok(())
}
```

Both ends work like `try_map_ref` stages. They are named `"changes"` and `"store"`, and take
[retries, rate limits](pipelines.md#try_map--retry) and workers.

## What happens to each chunk

| Compared with the store | Action |
|---|---|
| same text, headings, position and metadata | nothing |
| same content, but embedded by another model | embedded again and replaced |
| same text and headings, the rest changed | updated, without embedding it again |
| new or edited | embedded and stored |
| no longer in the document | deleted, once the new version is complete |

While a document is being replaced, a search may find chunks of both versions,
but the document never disappears from the results.

## Interrupted runs

There is no checkpoint file to keep: the store is the record. If a run fails or
is cancelled, run it again with the same documents. Those that were stored are
skipped, and half-stored ones continue with the missing chunks. Each document is
still read, chunked and looked up in the store, which takes one request.

If a chunk never arrives at the store, because you filtered it or it became a
[dead letter](pipelines.md#dead-letters), the old chunks of its document stay
until a later run completes it.

## Keep in mind

- **Another embedding model:** `Incremental` stores `Embedder::model` in the
  metadata of each chunk, as `embedding_model`, and embeds again the chunks that
  have another one or none. Until that run ends the store has vectors of both
  models, which cannot be compared: filter searches by `embedding_model`, or
  fill a new collection or table and then switch to it. With another number of
  dimensions, a new one is the only way.
- **Deleted documents:** a pipeline only sees the documents you send. When one is
  deleted at the source, call `store.delete_document(id)`.
- **The same document twice in one run:** the last version wins if `"changes"`
  has one worker, the default. With more, the order is not defined.
- **One process per document:** two processes that ingest different versions of a
  document at the same time do not know about each other. The next run fixes what
  they leave.

[`examples/incremental.rs`](../examples/incremental.rs) runs without any service.
