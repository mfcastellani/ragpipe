use std::sync::{Arc, Mutex};

use bytes::Bytes;
use ragpipe::document::Document;
use ragpipe::error::{Error, Result};
use ragpipe::pipeline::chain::PipeExt;
use ragpipe::pipeline::runtime::Runtime;
use ragpipe::source::fs::FsSource;

mod common;
use common::CollectSink;

#[tokio::test]
async fn fs_source_nonexistent_file() {
    let pipe = FsSource::new("/nonexistent/path/that/does/not/exist.txt");

    let rt = Runtime::new().buffer(8);
    let (tx, _rx, _cancel, handle) = rt.spawn(pipe);

    tx.send(()).await.unwrap();
    drop(tx);

    let result = handle.await.unwrap();
    assert!(result.is_err(), "should fail on nonexistent file");

    let err = result.unwrap_err();
    assert!(matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound));
    let msg = format!("{err}");
    assert!(
        msg.contains("/nonexistent/path/that/does/not/exist.txt"),
        "error message: {msg}"
    );
}

#[tokio::test]
async fn fs_source_directory_instead_of_file() {
    let dir = std::env::temp_dir();

    let pipe = FsSource::new(dir.to_string_lossy().to_string());

    let rt = Runtime::new().buffer(8);
    let (tx, _rx, _cancel, handle) = rt.spawn(pipe);

    tx.send(()).await.unwrap();
    drop(tx);

    let result = handle.await.unwrap();
    assert!(
        result.is_err(),
        "should fail when trying to read a directory"
    );

    let err = result.unwrap_err();
    let msg = format!("{err}");
    assert!(
        msg.contains(&*dir.to_string_lossy()),
        "error message: {msg}"
    );
}

#[tokio::test]
async fn fs_source_empty_file() -> Result<()> {
    let dir = std::env::temp_dir();
    let path = dir.join("ragpipe_empty_file_test.txt");
    std::fs::write(&path, b"").unwrap();

    let collected = Arc::new(Mutex::new(Vec::<Bytes>::new()));
    let sink = CollectSink::new(collected.clone());

    let pipe = FsSource::new(path.to_string_lossy().to_string()).pipe::<(), _>(sink);

    let rt = Runtime::new().buffer(8);
    let (tx, mut rx, _cancel, handle) = rt.spawn(pipe);

    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

    tx.send(()).await.unwrap();
    drop(tx);

    handle.await??;
    drain.await.unwrap();

    let out = collected.lock().unwrap();
    assert!(out.is_empty(), "empty file should produce no messages");

    let _ = std::fs::remove_file(&path);
    Ok(())
}

#[tokio::test]
async fn fs_source_large_file() -> Result<()> {
    let dir = std::env::temp_dir();
    let path = dir.join("ragpipe_large_file_test.txt");
    let data = vec![42u8; 1024 * 1024]; // 1MB file
    std::fs::write(&path, &data).unwrap();

    let collected = Arc::new(Mutex::new(Vec::<Bytes>::new()));
    let sink = CollectSink::new(collected.clone());

    let pipe = FsSource::new(path.to_string_lossy().to_string()).pipe::<(), _>(sink);

    let rt = Runtime::new().buffer(8);
    let (tx, mut rx, _cancel, handle) = rt.spawn(pipe);

    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });

    tx.send(()).await.unwrap();
    drop(tx);

    handle.await??;
    drain.await.unwrap();

    let out = collected.lock().unwrap();
    assert!(out.len() > 1, "file should be streamed in pieces");
    assert!(out.iter().all(|b| b.len() <= 64 * 1024));
    assert_eq!(out.concat(), data);

    let _ = std::fs::remove_file(&path);
    Ok(())
}

#[tokio::test]
async fn documents_lose_their_byte_order_mark() {
    let path = std::env::temp_dir().join("ragpipe_bom_test.md");
    std::fs::write(&path, "\u{feff}# Title\n\n\u{feff}body").unwrap();
    let document = Document::from_file(&path).await.unwrap();
    assert_eq!(document.text, "# Title\n\n\u{feff}body");
    let _ = std::fs::remove_file(&path);
}
