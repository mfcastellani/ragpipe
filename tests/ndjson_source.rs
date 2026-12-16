#![cfg(feature = "ndjson")]

use ragpipe::error::Result;
use ragpipe::pipeline::chain::PipeExt;
use ragpipe::pipeline::runtime::Runtime;
use ragpipe::source::ndjson::NdjsonSource;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Row {
    id: u32,
    name: String,
}

fn mock_path() -> String {
    format!("{}/mocks/data.ndjson", env!("CARGO_MANIFEST_DIR"))
}

async fn run_source(source: NdjsonSource<Row>) -> Result<Vec<Row>> {
    let rt = Runtime::new().buffer(8);
    let (tx, mut rx, _cancel, handle) = rt.spawn(source);

    tx.send(()).await.unwrap();
    drop(tx);

    let mut out = Vec::new();
    while let Some(item) = rx.recv().await {
        out.push(item);
    }

    handle.await??;
    Ok(out)
}

#[tokio::test]
async fn reads_mock_file() -> Result<()> {
    let out =
        run_source(NdjsonSource::<Row>::from_file(mock_path()).allow_empty_lines(true)).await?;
    assert_eq!(
        out,
        vec![
            Row {
                id: 1,
                name: "a".to_string(),
            },
            Row {
                id: 2,
                name: "b".to_string(),
            },
            Row {
                id: 3,
                name: "c".to_string(),
            },
        ]
    );
    Ok(())
}

#[tokio::test]
async fn reads_with_small_chunks() -> Result<()> {
    let out = run_source(
        NdjsonSource::<Row>::from_file(mock_path())
            .allow_empty_lines(true)
            .read_chunk_bytes(5),
    )
    .await?;
    assert_eq!(out.len(), 3);
    Ok(())
}

#[tokio::test]
async fn max_line_bytes_triggers_error() {
    let rt = Runtime::new().buffer(8);
    let (tx, _rx, _cancel, handle) = rt.spawn(
        NdjsonSource::<Row>::from_file(mock_path())
            .allow_empty_lines(true)
            .max_line_bytes(4),
    );

    tx.send(()).await.unwrap();
    drop(tx);

    let err = handle.await.unwrap().unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("stage `ndjson` error"));
    assert!(msg.contains("max_line_bytes"));
}

#[tokio::test]
async fn valid_records_before_a_bad_line_are_processed() {
    let path = std::env::temp_dir().join(format!("ragpipe_bad_line_{}", std::process::id()));
    std::fs::write(&path, "1\n2\noops\n4\n").unwrap();

    let source = NdjsonSource::<u32>::from_file(path.to_string_lossy());
    let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(source.map(|n| n));
    tx.send(()).await.unwrap();
    let mut seen = Vec::new();
    while let Some(n) = rx.recv().await {
        seen.push(n);
    }
    std::fs::remove_file(&path).unwrap();

    assert_eq!(seen, [1, 2]);
    let err = handle.await.unwrap().unwrap_err().to_string();
    assert!(err.contains("line 3"), "{err}");
}

#[tokio::test]
async fn a_byte_order_mark_is_ignored() {
    let path = std::env::temp_dir().join("ragpipe_bom_test.ndjson");
    let source = || NdjsonSource::<Row>::from_file(path.to_string_lossy()).read_chunk_bytes(1);
    std::fs::write(&path, "\u{feff}{\"id\":1,\"name\":\"a\"}\r\n").unwrap();
    assert_eq!(run_source(source()).await.unwrap().len(), 1);
    std::fs::write(&path, "\u{feff}").unwrap();
    assert!(run_source(source()).await.unwrap().is_empty());
    // Only at the start of the file.
    let twice = "{\"id\":1,\"name\":\"a\"}\n\u{feff}{\"id\":2,\"name\":\"b\"}\n";
    std::fs::write(&path, twice).unwrap();
    assert!(run_source(source()).await.is_err());
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn errors_name_the_file() {
    let source = NdjsonSource::<Row>::from_file("missing.ndjson");
    let error = run_source(source).await.unwrap_err().to_string();
    assert!(error.contains("missing.ndjson"), "{error}");
}
