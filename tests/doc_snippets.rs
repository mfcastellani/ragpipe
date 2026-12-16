//! Compiles the code in `docs/` that is too short to be a doctest of its own.
//!
//! Each snippet is copied below with the variables it assumes as parameters, and
//! the test checks that the copies are up to date. Nothing here runs.
#![cfg(all(feature = "markdown", feature = "ndjson", feature = "tiktoken"))]

/// Blocks marked `rust,ignore`, apart from those that start with these words.
const NOT_CHECKED: [&str; 2] = [
    "#[async_trait]\npub trait Pipe", // the definition itself
    "use tracing_subscriber::fmt;",   // not a dependency
];

#[test]
fn the_docs_have_the_code_that_is_compiled_here() {
    let squeeze = |text: &str| text.split_whitespace().collect::<String>();
    let compiled = squeeze(include_str!("doc_snippets.rs"));
    let docs = concat!(env!("CARGO_MANIFEST_DIR"), "/docs");
    let mut checked = 0;
    for entry in std::fs::read_dir(docs).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        for block in text.split("```rust,ignore\n").skip(1) {
            let code = block.split("```").next().unwrap();
            if NOT_CHECKED.iter().any(|start| code.starts_with(start)) {
                continue;
            }
            assert!(
                compiled.contains(&squeeze(code)),
                "copy this code from {} to tests/doc_snippets.rs:\n{code}",
                path.display()
            );
            checked += 1;
        }
    }
    assert!(checked > 20);
}

#[rustfmt::skip]
#[allow(dead_code, unused_must_use, unused_variables, unused_mut, clippy::all)]
mod snippets {
    use std::sync::Arc;
    use std::time::Duration;

    use ragpipe::chunk::{Chars, chunk_with};
    use ragpipe::error::{Error, Result};
    use ragpipe::pipeline::pipe::Pipe;
    use ragpipe::prelude::*;
    use tokio::sync::mpsc::Sender;

    #[derive(Clone)]
    struct Text(String);

    impl Text {
        fn is_valid(&self) -> bool { true }
        fn len(&self) -> usize { self.0.len() }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("{status}")]
    struct ApiError { status: u16, retry_after: Option<Duration> }

    async fn embed(_: Text) -> Result<Vec<f32>> { todo!() }
    async fn embed_ref(_: &Text) -> Result<Vec<f32>> { todo!() }
    async fn embed_batch(_: &[Text]) -> Result<Vec<Vec<f32>>> { todo!() }
    async fn client_embed(_: Text) -> std::result::Result<Vec<f32>, ApiError> { todo!() }

    /// Checks that it is a complete pipeline.
    fn runs<O: Send + 'static>(_: impl Pipe<(), O>) {}

    async fn chunking_0(pipeline: impl Pipe<(), Document> + 'static, document: Document) {
        use ragpipe::chunk::{Chars, Chunker, TextChunker, Tiktoken};

        // Sizes are in tokens of the given tokenizer.
        let chunker = TextChunker::new(Tiktoken::cl100k_base(), 512).overlap(64);
        pipeline.pipe(chunker);

        // Chars needs no feature. Chunkers also work without a pipeline.
        let chunks = TextChunker::new(Chars, 2_000).chunk(&document);
    }

    async fn chunking_1(documents: impl Pipe<(), Document> + 'static, chunker: TextChunker<Chars>) {
        let pipeline = documents.pipe(chunk_with(chunker)).flatten();
        let rt = Runtime::new().concurrency_stage("chunker", 4);
        rt.spawn_sink(pipeline.map(|_| ()));
    }

    async fn chunking_2() {
        let _batcher =
        Batcher::new(64)
            .max_weight(8_000, |chunk: &Chunk| chunk.size)
            .max_wait(Duration::from_millis(500));
    }

    async fn embeddings_0(chunks: impl Pipe<(), Chunk> + 'static, embedder: Arc<dyn Embedder>, retry: RetryPolicy) {
        let pipeline = chunks
            .pipe(Batcher::new(64).max_weight(8_000, |chunk: &Chunk| chunk.size))
            .pipe(embed_with(embedder.clone()).with_retry(retry));
        runs(pipeline);
    }

    async fn pipelines_1(source: impl Pipe<(), u32> + 'static) {
        let _pipeline =
        source.map(|x| x * 10);
    }

    async fn pipelines_3(source: impl Pipe<(), Text> + 'static) {
        let _pipeline =
        source.inspect(|chunk| println!("chunk size = {}", chunk.len()));
    }

    async fn pipelines_2(source: impl Pipe<(), Text> + 'static) {
        let _pipeline =
        source.filter(|x| x.is_valid());
    }

    async fn pipelines_4(source: impl Pipe<(), Text> + 'static) {
        use std::time::Duration;

        use ragpipe::error::Error;
        use ragpipe::pipeline::retry::RetryPolicy;

        let retry = RetryPolicy::new(4)
            .base_delay(Duration::from_millis(25))
            .max_delay(Duration::from_secs(1))
            .with_jitter(Duration::from_millis(20))
            // Retries are opt-in; configure retryability explicitly:
            .retry_if(|err| matches!(err, Error::Pipeline { .. }));

        let pipeline = source
            .try_map("embed", |chunk| async move { embed(chunk).await })
            .with_retry(retry);
        runs(pipeline);
    }

    async fn pipelines_5(source: impl Pipe<(), Text> + 'static) {
        let retry = RetryPolicy::new(5)
            .with_jitter(Duration::from_millis(250))
            .retry_if(|err| {
                err.downcast_ref::<ApiError>().is_some_and(|e| e.status == 429)
            })
            .retry_after(|err| err.downcast_ref::<ApiError>()?.retry_after);

        let pipeline = source
            .try_map("embed", |chunk| async move {
                client_embed(chunk).await.map_err(Error::external)
            })
            .with_retry(retry);
        runs(pipeline);
    }

    async fn pipelines_6(source: impl Pipe<(), Text> + 'static, retry: RetryPolicy) {
        let pipeline = source
            .try_map_ref("embed", |chunk| async move { embed_ref(&chunk).await })
            .with_retry(retry);
        runs(pipeline);
    }

    async fn pipelines_7(source: impl Pipe<(), Vec<Text>> + 'static) {
        let requests = RateLimiter::new(500, Duration::from_secs(60));

        let pipeline = source
            .try_map_ref("embed", |batch| async move { embed_batch(&batch).await })
            .with_rate_limit(requests.clone());
        runs(pipeline);
    }

    async fn pipelines_8(source: impl Pipe<(), Text> + 'static) {
        use ragpipe::error::Error;
        use ragpipe::pipeline::retry::ErrorAction;

        let pipeline = source
            .try_map("embed", |chunk| async move { embed(chunk).await })
            .on_error(|ctx| {
                eprintln!("stage={} attempt={} err={}", ctx.stage, ctx.attempt, ctx.error);
                match ctx.error {
                    Error::Pipeline { context: "empty" } => ErrorAction::Skip,
                    _ => ErrorAction::Default,
                }
            });
        runs(pipeline);
    }

    async fn pipelines_9(source: impl Pipe<(), Vec<Text>> + 'static, retry: RetryPolicy) {
        let (failed, mut letters) = tokio::sync::mpsc::channel(16);
        let pipeline = source
            .try_map_ref("embed", |batch| async move { embed_batch(&batch).await })
            .with_retry(retry)
            .dead_letters(failed);

        let recorder = tokio::spawn(async move {
            while let Some(letter) = letters.recv().await {
                // letter.stage, letter.item, letter.error, letter.attempts
            }
        });
        runs(pipeline);
        let _: tokio::task::JoinHandle<()> = recorder;
    }

    async fn pipelines_10(rt: Runtime, pipeline: impl Pipe<(), ()> + 'static) -> Result<()> {
        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

        tx.send(()).await.unwrap();
        drop(tx);
        handle.await??;
        Ok(())
    }

    async fn pipelines_11() {
        let rt = Runtime::new()
            .buffer(128)              // global default
            .buffer_stage("embed", 8); // narrow buffer into a slow stage
    }

    async fn pipelines_12() {
        let rt = Runtime::new()
            .concurrency_stage("embed", 4); // 4 parallel embed workers
    }

    async fn pipelines_13(source: impl Pipe<(), Text> + 'static) {
        let pipeline =
        source
            .try_map("embed", |chunk| async move { embed(chunk).await })
            .ordered();
        runs(pipeline);
    }

    async fn pipelines_14(pipeline: impl Pipe<(), ()> + 'static) {
        let rt = Runtime::new()
            .buffer(64)
            .buffer_stage("embed", 8)
            .concurrency_stage("embed", 4);

        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
        drop(tx);
        let _ = handle.await;
    }

    async fn pipelines_15(rt: Runtime, pipeline: impl Pipe<(), ()> + 'static) -> Result<()> {
        use ragpipe::error::Error;

        let (tx, cancel, handle) = rt.spawn_sink(pipeline);
        cancel.cancel(); // stops the entire pipeline

        match handle.await? {
            Ok(()) => println!("finished"),
            Err(Error::Cancelled) => println!("stopped early"),
            Err(err) => return Err(err),
        }
        Ok(())
    }

    async fn pipelines_16(cancel: CancelToken, output: Sender<u32>, item: u32) {
        loop {
        match cancel.run_until_cancelled(output.send(item)).await {
            Some(Ok(())) => {}
            _ => break, // cancelled, or downstream closed
        }
        }
    }

    async fn pipelines_17(pipeline: impl Pipe<(), ()> + 'static) {
        let metrics = Metrics::new();
        let rt = Runtime::new().metrics(&metrics);
        let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

        for s in metrics.snapshot() {
            println!("{}: {} in, {} out, busy {:?}", s.stage, s.received, s.sent, s.busy);
        }
        drop(tx);
        let _ = handle.await;
    }

    async fn sources_0() -> Result<()> {
        use ragpipe::chunk::bytes::ByteChunker;
        use ragpipe::source::fs::FsSource;
        use ragpipe::store::debug::DebugSink;

        let pipeline = FsSource::new("big.txt")
            .pipe(ByteChunker::new(512))
            .pipe(DebugSink);

        let (tx, _cancel, handle) = Runtime::new().spawn_sink(pipeline);
        tx.send(()).await.unwrap();
        drop(tx);
        handle.await??;
        Ok(())
    }

    async fn sources_1() {
        use ragpipe::ndjson::NdjsonDecoder;

        let decode = NdjsonDecoder::<serde_json::Value>::new()
            .max_line_bytes(1024 * 1024)
            .allow_empty_lines(true);
        let _ = decode;
    }

    async fn sources_2() {
        use ragpipe::source::ndjson::NdjsonSource;

        let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
            .allow_empty_lines(true);
        runs(source);
    }

    async fn sources_3() {
        use ragpipe::ndjson::LineAction;
        use ragpipe::source::ndjson::NdjsonSource;

        let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
            .on_invalid_line(|bad| {
                eprintln!("line {}: {}", bad.line_number, bad.error);
                LineAction::Skip
            });
        runs(source);
    }

    async fn stores_0(embedded_batches: impl Pipe<(), Vec<EmbeddedChunk>> + 'static, store: Arc<dyn VectorStore>, retry: RetryPolicy) {
        let pipeline = embedded_batches // Vec<EmbeddedChunk>
            .pipe(upsert_into(store.clone()).with_retry(retry));
        runs(pipeline);
    }
}
