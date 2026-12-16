//! Tests against a real Postgres with pgvector, at `DATABASE_URL` (default
//! `postgres://postgres:postgres@localhost/postgres`):
//!
//!   cargo test --features pgvector --test pgvector -- --ignored

mod support;

use std::sync::Arc;

use ragpipe::chunk::Chars;
use ragpipe::document::Chunk;
use ragpipe::prelude::*;
use ragpipe::store::pgvector::sqlx::{self, AssertSqlSafe, Row};
use ragpipe::store::pgvector::{self, PgVectorStore};
use ragpipe::store::{ScoredChunk, upsert_into};
use serde_json::json;

async fn new_store(name: &str, dimensions: u64) -> PgVectorStore {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or("postgres://postgres:postgres@localhost/postgres".into());
    let table = format!("ragpipe Test \"{name}\" {}", std::process::id());
    let store = PgVectorStore::connect(&url, table).unwrap();
    store.ensure_table(dimensions).await.unwrap();
    store
}

fn quoted(store: &PgVectorStore) -> String {
    format!("\"{}\"", store.table().replace('"', "\"\""))
}

async fn execute(store: &PgVectorStore, sql: String) {
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(store.pool())
        .await
        .unwrap();
}

async fn drop_store(store: PgVectorStore) {
    execute(&store, format!("DROP TABLE {}", quoted(&store))).await;
}

async fn count(store: &PgVectorStore) -> i64 {
    let sql = format!("SELECT count(*) FROM {}", quoted(store));
    sqlx::query_scalar(AssertSqlSafe(sql))
        .fetch_one(store.pool())
        .await
        .unwrap()
}

fn chunk(document: &Document) -> Chunk {
    let mut chunks = TextChunker::new(Chars, 1_000).chunk(document);
    assert_eq!(chunks.len(), 1);
    chunks.remove(0)
}

/// Unit vector whose similarity to the first axis falls as `i` grows.
fn fan(i: usize, dimensions: usize) -> Vec<f32> {
    let angle = i as f32 / 1_000.0;
    let mut vector = vec![0.0; dimensions];
    (vector[0], vector[1]) = (angle.cos(), angle.sin());
    vector
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn chunks_come_back_unchanged_and_ranked() {
    let store = new_store("roundtrip", 3).await;
    let metadata = json!({
        "lang": "pt", "year": 2026, "score": 1.0, "draft": false, "none": null,
        "tags": ["a", "b"], "nested": {"deep": [1, {"x": "é 🦀 ' \" \\"}]}
    });
    let mut document = Document::new("guia/açaí.md", "Olá, \"mundo\" 🌍 {a,b} \\ '");
    document.metadata = metadata.as_object().unwrap().clone();
    let mut near = chunk(&document);
    near.headings = vec!["Guia, \"1\"".into(), "Início {x}".into(), "NULL".into()];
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

    let filter = json!({"lang": "pt", "tags": ["b"]});
    let hits = store.search_filtered(&[-1.0, 0.0, 0.0], 10, &filter).await;
    let hits = hits.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].chunk, near);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn upsert_replaces_and_delete_is_per_document() {
    let store = new_store("upsert", 3).await;
    store.upsert(&[]).await.unwrap();
    let a = chunk(&Document::new("docs/a", "one"));
    let b = chunk(&Document::new("docs/a b", "one"));
    let mut moved = a.clone();
    moved.index = 7;
    // Twice in the same batch: the last one wins.
    let items = [
        a.clone().with_embedding(vec![1.0, 0.0, 0.0]),
        b.clone().with_embedding(vec![1.0, 0.0, 0.0]),
        moved.clone().with_embedding(vec![0.0, 1.0, 0.0]),
    ];
    store.upsert(&items).await.unwrap();
    store.upsert(&items).await.unwrap();
    assert_eq!(count(&store).await, 2);
    let hits = store.search(&[0.0, 1.0, 0.0], 1).await.unwrap();
    assert_eq!(hits[0].chunk, moved);

    store.delete_document("docs/a").await.unwrap();
    store.delete_document("never stored").await.unwrap();
    let hits = store.search(&[1.0, 0.0, 0.0], 10).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].chunk, b);
    drop_store(store).await;
}

/// Pgvector's defaults would return at most 40 rows, and fewer with a filter.
#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn index_scans_return_every_requested_row() {
    for dimensions in [3, 2_500] {
        let store = new_store(&format!("scan {dimensions}"), dimensions as u64).await;
        let items: Vec<_> = (0..1_000)
            .map(|i| {
                let document = Document::new(format!("d{i}"), "x")
                    .with_metadata("number", i)
                    .with_metadata("rare", i % 50 == 0);
                chunk(&document).with_embedding(fan(i, dimensions))
            })
            .collect();
        for batch in items.chunks(100) {
            store.upsert(batch).await.unwrap();
        }

        // Make the planner choose the index, and check that it can.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*store.pool().connect_options()).clone().options([
                ("enable_seqscan", "off"),
                ("enable_sort", "off"),
                ("enable_bitmapscan", "off"),
            ]))
            .await
            .unwrap();
        let index_scans = format!(
            "SELECT coalesce(sum(idx_scan), 0)::bigint FROM pg_stat_user_indexes
             WHERE relid = '{}'::regclass AND indexrelname LIKE '%_embedding_idx'",
            quoted(&store)
        );
        let indexed = PgVectorStore::new(pool, store.table());
        let query = fan(0, dimensions);

        let hits = indexed.search(&query, 100).await.unwrap();
        assert_eq!(hits.len(), 100);
        // HNSW is approximate, so a few neighbours may be missed.
        let number = |hit: &ScoredChunk| hit.chunk.metadata["number"].as_u64().unwrap();
        let right = hits.iter().filter(|hit| number(hit) < 100).count();
        assert!(right >= 95, "{right} of the 100 nearest");
        assert!(hits.is_sorted_by(|a, b| a.score >= b.score));

        let rare = json!({"rare": true});
        let hits = indexed.search_filtered(&query, 20, &rare).await.unwrap();
        assert_eq!(hits.len(), 20);
        assert!(hits.iter().all(|hit| number(hit) % 50 == 0));

        sqlx::raw_sql("SELECT pg_stat_force_next_flush()")
            .execute(indexed.pool())
            .await
            .unwrap();
        let scans: i64 = sqlx::query(AssertSqlSafe(index_scans))
            .fetch_one(indexed.pool())
            .await
            .unwrap()
            .get(0);
        assert!(scans >= 2, "the vector index was not used: {scans}");
        drop_store(store).await;
    }
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn ensure_table_is_idempotent_and_checks_dimensions() {
    let store = new_store("ensure", 3).await;
    let error = store.ensure_table(4).await.unwrap_err().to_string();
    assert!(
        error.contains("is vector(3), expected vector(4)"),
        "{error}"
    );

    // Several processes starting at once.
    drop_store(store.clone()).await;
    let calls: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move { store.ensure_table(3).await })
        })
        .collect();
    for call in calls {
        call.await.unwrap().unwrap();
    }
    drop_store(store.clone()).await;

    // Too many dimensions to index, but still usable.
    store.ensure_table(5_000).await.unwrap();
    let item = chunk(&Document::new("a", "x")).with_embedding(fan(1, 5_000));
    store.upsert(&[item]).await.unwrap();
    assert_eq!(store.search(&fan(0, 5_000), 5).await.unwrap().len(), 1);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn tables_in_a_schema() {
    let base = new_store("schema", 3).await;
    let schema = format!("ragpipe_test_{}", std::process::id());
    execute(&base, format!("CREATE SCHEMA {schema}")).await;
    let store = PgVectorStore::new(base.pool().clone(), format!("{schema}.chunks"));
    store.ensure_table(3).await.unwrap();
    store.ensure_table(3).await.unwrap();
    let item = chunk(&Document::new("a", "x")).with_embedding(vec![1.0, 0.0, 0.0]);
    store.upsert(&[item]).await.unwrap();
    assert_eq!(store.search(&[1.0, 0.0, 0.0], 5).await.unwrap().len(), 1);
    execute(&base, format!("DROP SCHEMA {schema} CASCADE")).await;
    drop_store(base).await;
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn classifies_server_errors() {
    let store = new_store("errors", 3).await;
    let item = chunk(&Document::new("a", "x")).with_embedding(vec![1.0; 5]);
    let wrong_size = store.upsert(&[item]).await.unwrap_err();
    assert!(!pgvector::is_transient(&wrong_size), "{wrong_size}");

    let missing = PgVectorStore::new(store.pool().clone(), "ragpipe_missing");
    let error = missing.search(&[1.0, 0.0, 0.0], 1).await.unwrap_err();
    assert!(!pgvector::is_transient(&error), "{error}");

    let terminated = sqlx::query("SELECT pg_terminate_backend(pg_backend_pid())")
        .execute(store.pool())
        .await
        .unwrap_err();
    let error = ragpipe::error::Error::external(terminated);
    assert!(pgvector::is_transient(&error), "{error}");
    drop_store(store).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Postgres with pgvector"]
async fn concurrent_pipelines_do_not_duplicate_or_deadlock() {
    let store = new_store("pipeline", 3).await;
    let document = |i: usize| {
        let text = format!("First sentence of {i}. Second sentence of {i}.");
        Document::new(format!("doc-{i}"), text)
    };
    let expected: usize = (0..200)
        .map(|i| TextChunker::new(Chars, 20).chunk(&document(i)).len())
        .sum();

    // The same documents in opposite orders, so batches overlap.
    let ingest = |reverse: bool| {
        let sink: Arc<dyn VectorStore> = Arc::new(store.clone());
        let pipeline = TextChunker::new(Chars, 20)
            .map(|chunk: Chunk| chunk.with_embedding(vec![1.0, 2.0, 3.0]))
            .pipe(Batcher::new(64))
            .pipe(upsert_into(sink));
        let rt = Runtime::new().concurrency_stage("store", 4);
        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
        async move {
            for i in 0..200 {
                let i = if reverse { 199 - i } else { i };
                tx.send(document(i)).await.unwrap();
            }
            drop(tx);
            handle.await.unwrap().unwrap();
        }
    };
    tokio::join!(ingest(false), ingest(true));
    assert_eq!(count(&store).await, expected as i64);
    drop_store(store).await;
}

#[tokio::test]
#[ignore = "needs Postgres with pgvector"]
async fn passes_the_store_checks() {
    let store = new_store("contract", 3).await;
    support::check_store(Arc::new(store.clone())).await;
    drop_store(store).await;
}

// No server needed.

#[tokio::test]
async fn unreachable_server_is_transient() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(300))
        .connect_lazy(&format!("postgres://u@127.0.0.1:{port}/db"))
        .unwrap();
    let store = PgVectorStore::new(pool, "chunks");
    let error = store.delete_document("a").await.unwrap_err();
    assert!(pgvector::is_transient(&error), "{error}");
}

#[tokio::test]
async fn invalid_configuration_is_an_error() {
    assert!(PgVectorStore::connect("not a url", "chunks").is_err());
    let long = "x".repeat(60);
    for table in ["", "a.b.c", "a.", &long] {
        let store = PgVectorStore::connect("postgres://u@127.0.0.1:1/db", table).unwrap();
        let error = store.ensure_table(3).await.unwrap_err();
        assert!(!pgvector::is_transient(&error), "{table:?}: {error}");
    }
}
