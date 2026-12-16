//! Keep going when some items fail, and record them to try again later
//!
//!   cargo run --example dead_letters
//!
//! Two of the files do not exist. They end up in a file of their own, one JSON
//! object per line, while the others go through.

use std::path::PathBuf;

use ragpipe::chunk::Chars;
use ragpipe::error::{Error, Result};
use ragpipe::pipeline::dead_letter::DeadLetter;
use ragpipe::prelude::*;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

/// Runs next to the pipeline, until the pipeline ends and closes the channel.
async fn record(mut letters: mpsc::Receiver<DeadLetter<PathBuf>>, path: PathBuf) -> Result<u32> {
    let mut file = tokio::fs::File::create(path).await?;
    let mut count = 0;
    while let Some(letter) = letters.recv().await {
        let line = json!({
            "stage": letter.stage,
            "item": letter.item,
            "error": letter.error.to_string(),
            "attempts": letter.attempts,
        });
        file.write_all(format!("{line}\n").as_bytes()).await?;
        count += 1;
    }
    file.flush().await?;
    Ok(count)
}

#[tokio::main]
async fn main() -> Result<()> {
    let (failed, letters) = mpsc::channel(16);
    let pipeline = TryMapPipe::new("load", Document::from_file::<PathBuf>)
        // A missing file is that file's problem. Anything else, such as a full
        // disk, would affect them all, so it stops the pipeline.
        .on_error(|ctx| match ctx.error {
            Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound => ErrorAction::Default,
            e => ErrorAction::Fail(Error::Message(e.to_string())),
        })
        .dead_letters(failed)
        .pipe(TextChunker::new(Chars, 1_000))
        .inspect(|chunk| println!("{} #{}", chunk.document_id, chunk.index))
        .map(|_| ());

    let path = std::env::temp_dir().join("ragpipe_dead_letters.ndjson");
    let recorder = tokio::spawn(record(letters, path.clone()));
    let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
    for file in [
        "LICENSE-MIT",
        "missing.md",
        "rustfmt.toml",
        "also-missing.md",
    ] {
        if tx.send(file.into()).await.is_err() {
            break; // the pipeline stopped: the handle says why
        }
    }
    drop(tx);
    handle.await??;

    let count = recorder.await??;
    println!("\n{count} failed, recorded in {}:", path.display());
    print!("{}", tokio::fs::read_to_string(&path).await?);
    Ok(())
}
