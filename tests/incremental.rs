mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use proptest::prelude::{ProptestConfig, Strategy, prop, proptest};
use ragpipe::document::{Chunk, ChunkId};
use ragpipe::embed::embed_with;
use ragpipe::error::{Error, Result};
use ragpipe::incremental::{Incremental, IncrementalStats};
use ragpipe::prelude::*;
use ragpipe::store::ScoredChunk;
use support::{
    CountingEmbedder, MemoryStore, assert_stored, check_store, chunker, ingest, ingest_with_version,
};

fn document(id: &str, paragraphs: &[&str]) -> Document {
    Document::new(id, paragraphs.join("\n\n"))
}

#[tokio::test]
async fn the_memory_store_passes_the_store_checks() {
    check_store(Arc::new(MemoryStore::default())).await;
}

#[tokio::test]
async fn embeds_only_what_changed() {
    let store = Arc::new(MemoryStore::default());
    let a = document("a", &["first paragraph text", "second paragraph text"]);
    let b = document("b", &["first paragraph text"]);
    let all = vec![a.clone(), b.clone()];
    let (result, embedded, stats) = ingest(store.clone(), all.clone(), 10, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.added), (3, 3));

    let (result, embedded, stats) = ingest(store.clone(), all, 10, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.unchanged), (0, 3));

    // Inserting a paragraph moves the others, which are not embedded again.
    let a2 = document(
        "a",
        &[
            "a new introduction",
            "first paragraph text",
            "second changed",
        ],
    );
    let (result, embedded, stats) = ingest(store.clone(), vec![a2.clone()], 10, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.added), (2, 2));
    assert_eq!((stats.updated, stats.deleted), (1, 1));
    assert_stored(&*store, &[a2.clone(), b.clone()]).await;

    // Metadata alone needs no embedding.
    let a3 = a2.with_metadata("lang", "pt");
    let (result, embedded, stats) = ingest(store.clone(), vec![a3.clone()], 10, 1).await;
    result.unwrap();
    assert_eq!((embedded, stats.updated), (0, 3));
    assert_stored(&*store, &[a3]).await;

    // An emptied document has no chunks to wait for.
    let (result, _, stats) = ingest(store.clone(), vec![Document::new("a", "")], 10, 1).await;
    result.unwrap();
    assert_eq!(stats.deleted, 3);
    assert_stored(&*store, &[Document::new("a", ""), b]).await;
}

#[tokio::test]
async fn an_interrupted_run_keeps_the_old_version_and_resumes() {
    let store = Arc::new(MemoryStore::default());
    let old = document(
        "a",
        &["old paragraph number one", "old paragraph number two"],
    );
    ingest(store.clone(), vec![old.clone()], 1, 1)
        .await
        .0
        .unwrap();

    let broken = document(
        "a",
        &[
            "new paragraph number one",
            "poison",
            "new paragraph number three",
        ],
    );
    let (result, _, stats) = ingest(store.clone(), vec![broken], 1, 1).await;
    assert!(result.is_err());
    assert_eq!(stats.deleted, 0);
    let ids: Vec<_> = store.chunks.lock().unwrap().keys().copied().collect();
    for chunk in chunker().chunk(&old) {
        assert!(ids.contains(&chunk.id), "the old version is still there");
    }

    let fixed = document(
        "a",
        &[
            "new paragraph number one",
            "cured paragraph number 2",
            "new paragraph number three",
        ],
    );
    let (result, embedded, _) = ingest(store.clone(), vec![fixed.clone()], 1, 1).await;
    result.unwrap();
    assert_eq!(
        embedded, 2,
        "the first paragraph was stored by the failed run"
    );
    assert_stored(&*store, &[fixed]).await;
}

/// Fails the first `delete`, and checks that nothing is deleted too early.
#[derive(Default)]
struct Picky {
    inner: MemoryStore,
    failed: AtomicBool,
}

#[async_trait]
impl VectorStore for Picky {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        self.inner.upsert(chunks).await
    }
    async fn delete_document(&self, document_id: &str) -> Result<()> {
        self.inner.delete_document(document_id).await
    }
    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        self.inner.document_chunks(document_id).await
    }
    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        self.inner.update(chunks).await
    }
    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        let new = {
            let chunks = self.inner.chunks.lock().unwrap();
            chunks
                .values()
                .filter(|c| c.chunk.text.contains("new"))
                .count()
        };
        assert_eq!(new, 5, "deleted before the new version was complete");
        if !self.failed.swap(true, Ordering::SeqCst) {
            return Err(Error::pipeline("delete failed"));
        }
        self.inner.delete(ids).await
    }
    async fn search(&self, _: &[f32], _: usize) -> Result<Vec<ScoredChunk>> {
        unimplemented!()
    }
}

#[tokio::test]
async fn deletes_last_and_retries_the_deletion() {
    let store = Arc::new(Picky::default());
    let old = document(
        "a",
        &["old paragraph number one", "old paragraph number two"],
    );
    ingest(store.clone(), vec![old], 1, 1).await.0.unwrap();

    let paragraphs: Vec<_> = (0..5)
        .map(|i| format!("new paragraph number {i}"))
        .collect();
    let paragraphs: Vec<_> = paragraphs.iter().map(String::as_str).collect();
    let new = document("a", &paragraphs);
    let embedder = CountingEmbedder::default();
    let incremental = Incremental::new(store.clone(), &embedder);
    let pipeline = incremental
        .changes(chunker())
        .flatten()
        .pipe(Batcher::new(2))
        .pipe(embed_with(embedder))
        .pipe(incremental.store())
        .with_retry(RetryPolicy::new(2).retry_if(|_| true));
    let (tx, _cancel, handle) = Runtime::new()
        .concurrency_stage("store", 3)
        .spawn_sink(pipeline);
    tx.send(new.clone()).await.unwrap();
    drop(tx);
    handle.await.unwrap().unwrap();
    assert!(store.failed.load(Ordering::SeqCst));
    assert_eq!(incremental.stats().deleted, 2);
    assert_stored(&*store, &[new]).await;
}

/// Vectors of another model, with the same dimensions. Fails on "poison" too.
struct OtherModel;

#[async_trait]
impl Embedder for OtherModel {
    fn model(&self) -> String {
        "other".into()
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        if texts.iter().any(|text| text.contains("poison")) {
            return Err(Error::pipeline("poison"));
        }
        Ok(vec![vec![9.0, 9.0, 9.0]; texts.len()])
    }
}

async fn ingest_with_other_model(
    store: Arc<MemoryStore>,
    document: Document,
) -> (Result<()>, IncrementalStats) {
    let incremental = Incremental::new(store, &OtherModel);
    let pipeline = incremental
        .changes(chunker())
        .flatten()
        .pipe(Batcher::new(1))
        .pipe(embed_with(OtherModel))
        .pipe(incremental.store());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    tx.send(document).await.unwrap();
    drop(tx);
    (handle.await.unwrap(), incremental.stats())
}

#[tokio::test]
async fn another_model_embeds_everything_again() {
    let store = Arc::new(MemoryStore::default());
    let new_vectors = || {
        let chunks = store.chunks.lock().unwrap();
        chunks.values().filter(|c| c.embedding[0] == 9.0).count()
    };
    // Stored without `Incremental`, so nothing says which model it was.
    let first = document(
        "a",
        &["the first paragraph is here", "then goes a second one"],
    );
    let chunks = chunker().chunk(&first).into_iter();
    let items: Vec<_> = chunks.map(|c| c.with_embedding(vec![1.0; 3])).collect();
    store.upsert(&items).await.unwrap();
    let (result, embedded, _) = ingest(store.clone(), vec![first.clone()], 1, 1).await;
    result.unwrap();
    assert_eq!(embedded, 2);

    // Interrupted after one chunk. The old version stays until the new one is
    // complete.
    let mut broken = first.clone();
    broken.text = broken.text.replace("then goes a second one", "poison");
    let (result, stats) = ingest_with_other_model(store.clone(), broken).await;
    assert!(result.is_err());
    assert_eq!((stats.added, stats.deleted), (2, 0));
    assert_eq!((new_vectors(), store.chunks.lock().unwrap().len()), (1, 2));

    let (result, stats) = ingest_with_other_model(store.clone(), first.clone()).await;
    result.unwrap();
    assert_eq!((stats.added, stats.unchanged), (1, 1));
    assert_eq!((new_vectors(), store.chunks.lock().unwrap().len()), (2, 2));
    let (_, stats) = ingest_with_other_model(store.clone(), first).await;
    assert_eq!((stats.added, stats.unchanged), (0, 2));
}

#[tokio::test]
async fn a_rejected_chunk_costs_only_itself() {
    let store = Arc::new(MemoryStore::default());
    let embedder = Arc::new(CountingEmbedder::default());
    let incremental = Incremental::new(store.clone(), &embedder);
    let (failed, mut letters) = tokio::sync::mpsc::channel(8);
    let pipeline = incremental
        .changes(chunker())
        .flatten()
        .pipe(Batcher::new(64))
        .pipe(embed_with(embedder))
        .dead_letters(failed)
        .pipe(incremental.store());
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    for i in 0..64 {
        let text = if i == 7 { "poison" } else { "fine" };
        tx.send(Document::new(format!("{i}"), text)).await.unwrap();
    }
    drop(tx);
    handle.await.unwrap().unwrap();
    let letter = letters.recv().await.unwrap();
    assert_eq!(letter.item.len(), 1);
    assert_eq!(letter.item[0].document_id, "7");
    assert!(letters.recv().await.is_none());
    assert_eq!(store.chunks.lock().unwrap().len(), 63);
}

/// Short texts from few words, so versions share many chunks.
fn any_documents() -> impl Strategy<Value = Vec<Document>> {
    let paragraph = prop::sample::select(vec![
        "alpha beta gamma delta",
        "one two three four five",
        "lorem ipsum dolor sit amet",
        "the quick brown fox jumps",
        "pack my box with jugs",
        "poison and some more words",
    ]);
    let document = ("[ab]", prop::collection::vec(paragraph, 0..6), 0..2);
    let document = document.prop_map(|(id, paragraphs, n)| {
        Document::new(id, paragraphs.join("\n\n")).with_metadata("n", n)
    });
    prop::collection::vec(document, 1..8)
}

fn without_poison(documents: &[Document]) -> Vec<Document> {
    let heal = |mut d: Document| {
        d.text = d.text.replace("poison", "");
        d
    };
    documents.iter().cloned().map(heal).collect()
}

/// The last version of each document.
fn latest(documents: &[Document]) -> Vec<Document> {
    let by_id: HashMap<_, _> = documents
        .iter()
        .map(|d| (d.id.clone(), d.clone()))
        .collect();
    by_id.into_values().collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// Whatever was ingested before, by whatever model, and however it failed, one
    /// clean run leaves exactly the new version.
    #[test]
    fn a_clean_run_always_converges(
        history in prop::collection::vec((0u8..2, any_documents()), 0..4),
        last in any_documents(),
        batch in 1usize..5,
        workers in 1usize..4,
    ) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = Arc::new(MemoryStore::default());
            for (version, documents) in history {
                let _ = ingest_with_version(version, store.clone(), documents, batch, workers).await;
            }
            let last = latest(&without_poison(&last));
            let (result, ..) = ingest(store.clone(), last.clone(), batch, workers).await;
            result.unwrap();
            assert_stored(&*store, &last).await;
            let ids: Vec<_> = last.iter().map(|d| &d.id).collect();
            for item in store.chunks.lock().unwrap().values() {
                if ids.contains(&&item.chunk.document_id) {
                    assert_eq!(item.embedding[2], 1.0, "a vector of the other model");
                }
            }
        });
    }

    /// Several versions of a document in the same run: the last one wins.
    #[test]
    fn versions_in_one_run(documents in any_documents(), batch in 1usize..5, workers in 1usize..4) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let store = Arc::new(MemoryStore::default());
            let documents = without_poison(&documents);
            let (result, ..) = ingest(store.clone(), documents.clone(), batch, workers).await;
            result.unwrap();
            for document in latest(&documents) {
                let stored = store.document_chunks(&document.id).await.unwrap();
                let mut stored: Vec<_> = stored.iter().map(|c| c.id).collect();
                let mut expected: Vec<_> =
                    chunker().chunk(&document).iter().map(|c| c.id).collect();
                stored.sort();
                expected.sort();
                assert_eq!(stored, expected);
            }
        });
    }
}
