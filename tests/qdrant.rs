//! Tests against a real Qdrant server, which must listen at `QDRANT_URL`
//! (default `http://localhost:6334`):
//!
//!   cargo test --features qdrant --test qdrant -- --ignored

mod support;

use std::sync::Arc;
use std::time::Duration;

use ragpipe::chunk::Chars;
use ragpipe::document::Chunk;
use ragpipe::prelude::*;
use ragpipe::store::qdrant::qdrant_client::Qdrant;
use ragpipe::store::qdrant::qdrant_client::qdrant::{
    Condition, CountPointsBuilder, Filter, PointStruct, UpsertPointsBuilder,
};
use ragpipe::store::qdrant::{self, QdrantStore};
use ragpipe::store::upsert_into;
use serde_json::json;

/// A store on a new collection, deleted by `drop_store`.
async fn new_store(name: &str) -> QdrantStore {
    let url = std::env::var("QDRANT_URL").unwrap_or("http://localhost:6334".into());
    let name = format!("ragpipe_test_{name}_{}", std::process::id());
    let store = QdrantStore::connect(&url, name).unwrap();
    store.ensure_collection(3).await.unwrap();
    store
}

async fn drop_store(store: QdrantStore) {
    store
        .client()
        .delete_collection(store.collection())
        .await
        .unwrap();
}

async fn count(store: &QdrantStore) -> u64 {
    let request = CountPointsBuilder::new(store.collection()).exact(true);
    let response = store.client().count(request).await.unwrap();
    response.result.unwrap().count
}

fn chunk(document: &Document) -> Chunk {
    let mut chunks = TextChunker::new(Chars, 1_000).chunk(document);
    assert_eq!(chunks.len(), 1);
    chunks.remove(0)
}

#[tokio::test]
#[ignore = "needs a Qdrant server"]
async fn chunks_come_back_unchanged_and_ranked() {
    let store = new_store("roundtrip").await;
    let metadata = json!({
        "lang": "pt", "year": 2026, "score": 1.0, "negative": -3, "draft": false,
        "none": null, "tags": ["a", "b"], "nested": {"deep": [1, {"x": "é 🦀"}]}
    });
    let mut document = Document::new("guia/açaí.md", "Olá, mundo 🌍");
    document.metadata = metadata.as_object().unwrap().clone();
    let mut near = chunk(&document);
    near.headings = vec!["Guia".into(), "Início".into()];
    let mid = chunk(&Document::new("b", "middle"));
    let far = chunk(&Document::new("c", "far"));

    let items = [
        far.clone().with_embedding(vec![-1.0, 0.0, 0.0]),
        near.clone().with_embedding(vec![2.0, 0.0, 0.0]),
        mid.clone().with_embedding(vec![1.0, 1.0, 0.0]),
    ];
    store.upsert(&items).await.unwrap();

    let hits = store.search(&[1.0, 0.0, 0.0], 10).await.unwrap();
    let found: Vec<_> = hits.iter().map(|hit| hit.chunk.clone()).collect();
    assert_eq!(found, [near.clone(), mid, far]);
    assert!((hits[0].score - 1.0).abs() < 1e-5, "{}", hits[0].score);

    assert_eq!(store.search(&[1.0, 0.0, 0.0], 1).await.unwrap().len(), 1);
    assert!(store.search(&[1.0, 0.0, 0.0], 0).await.unwrap().is_empty());

    let filter = Filter::must([Condition::matches("metadata.lang", "pt".to_string())]);
    let hits = store
        .search_filtered(&[-1.0, 0.0, 0.0], 10, filter)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].chunk, near);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs a Qdrant server"]
async fn upsert_replaces_and_delete_is_per_document() {
    let store = new_store("upsert").await;
    store.upsert(&[]).await.unwrap();

    let a = chunk(&Document::new("docs/a", "one"));
    let b = chunk(&Document::new("docs/a b", "one"));
    let items = [
        a.clone().with_embedding(vec![1.0, 0.0, 0.0]),
        b.clone().with_embedding(vec![1.0, 0.0, 0.0]),
    ];
    store.upsert(&items).await.unwrap();
    store.upsert(&items).await.unwrap();
    assert_eq!(count(&store).await, 2);

    // A later version of the same chunk wins.
    let mut moved = a.clone();
    moved.index = 7;
    let moved_item = moved.clone().with_embedding(vec![0.0, 1.0, 0.0]);
    store.upsert(&[moved_item]).await.unwrap();
    let hits = store.search(&[0.0, 1.0, 0.0], 1).await.unwrap();
    assert_eq!(hits[0].chunk, moved);

    // Exact match on the id, not on its words.
    store.delete_document("docs/a").await.unwrap();
    store.delete_document("never stored").await.unwrap();
    let hits = store.search(&[1.0, 0.0, 0.0], 10).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].chunk, b);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs a Qdrant server"]
async fn ensure_collection_is_idempotent_and_checks_dimensions() {
    let store = new_store("ensure").await;
    store.ensure_collection(3).await.unwrap();
    let error = store.ensure_collection(4).await.unwrap_err().to_string();
    assert!(error.contains("has 3 dimensions, expected 4"), "{error}");

    // Several processes starting at once.
    drop_store(store.clone()).await;
    let calls: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move { store.ensure_collection(3).await })
        })
        .collect();
    for call in calls {
        call.await.unwrap().unwrap();
    }
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs a Qdrant server"]
async fn permanent_errors_are_not_transient() {
    let store = new_store("errors").await;
    let item = chunk(&Document::new("a", "x")).with_embedding(vec![1.0; 5]);
    let wrong_size = store.upsert(&[item]).await.unwrap_err();
    assert!(!qdrant::is_transient(&wrong_size), "{wrong_size}");

    let foreign = PointStruct::new(42, vec![1.0, 0.0, 0.0], [("title", "x".into())]);
    let request = UpsertPointsBuilder::new(store.collection(), vec![foreign]).wait(true);
    store.client().upsert_points(request).await.unwrap();
    let error = store.search(&[1.0, 0.0, 0.0], 1).await.unwrap_err();
    assert!(error.to_string().contains("not a ragpipe chunk"), "{error}");

    let missing = QdrantStore::new(store.client().clone(), "ragpipe_test_missing");
    let error = missing.search(&[1.0, 0.0, 0.0], 1).await.unwrap_err();
    assert!(!qdrant::is_transient(&error), "{error}");
    drop_store(store).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Qdrant server"]
async fn pipeline_ingests_twice_without_duplicates() {
    let store = new_store("pipeline").await;
    for _ in 0..2 {
        // `Arc<dyn VectorStore>` is how an application picks the store at run time.
        let sink: Arc<dyn VectorStore> = Arc::new(store.clone());
        let pipeline = TextChunker::new(Chars, 20)
            .pipe(Batcher::new(16))
            .map(|batch: Vec<Chunk>| {
                let embed = |c: Chunk| {
                    let size = c.size as f32;
                    c.with_embedding(vec![1.0, size, 0.5])
                };
                batch.into_iter().map(embed).collect::<Vec<_>>()
            })
            .pipe(upsert_into(sink).with_retry(RetryPolicy::new(3).retry_if(qdrant::is_transient)));
        let rt = Runtime::new().concurrency_stage("store", 4);
        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
        for i in 0..50 {
            let text = format!("First sentence of {i}. Second sentence of {i}.");
            tx.send(Document::new(format!("doc-{i}"), text))
                .await
                .unwrap();
        }
        drop(tx);
        handle.await.unwrap().unwrap();
    }
    let expected: usize = (0..50)
        .map(|i| {
            let text = format!("First sentence of {i}. Second sentence of {i}.");
            let document = Document::new(format!("doc-{i}"), text);
            TextChunker::new(Chars, 20).chunk(&document).len()
        })
        .sum();
    assert!(expected >= 100);
    assert_eq!(count(&store).await, expected as u64);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs a Qdrant server"]
async fn passes_the_store_checks() {
    let store = new_store("contract").await;
    support::check_store(Arc::new(store.clone())).await;
    drop_store(store).await;
}

// No server needed.

#[tokio::test]
async fn unreachable_server_is_transient() {
    // Bind and drop, so nothing listens on the port.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let store = QdrantStore::connect(&url, "docs").unwrap();
    let error = store.delete_document("a").await.unwrap_err();
    assert!(qdrant::is_transient(&error), "{error}");
}

#[tokio::test]
async fn timeout_is_transient() {
    // Accepts connections (through the backlog) but never answers.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = Qdrant::from_url(&format!("http://{}", listener.local_addr().unwrap()))
        .timeout(Duration::from_millis(200))
        .skip_compatibility_check()
        .build()
        .unwrap();
    let store = QdrantStore::new(client, "docs");
    let error = store.delete_document("a").await.unwrap_err();
    assert!(qdrant::is_transient(&error), "{error}");
}

#[test]
fn invalid_url_is_an_error() {
    assert!(QdrantStore::connect("not a url", "docs").is_err());
}
