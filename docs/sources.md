# Sources

To load whole files as documents, use `Document::from_file` in a `try_map`
stage, as the [README example](../README.md#example) does. The sources below are
for input that is read as a stream.

## Raw bytes

`FsSource` streams a file of any size in pieces, and `ByteChunker` cuts a byte
stream into pieces of at most N **bytes** without splitting UTF-8 characters.
They work on `Bytes`, not on documents. A source starts when it receives its
`()` trigger:

```rust,ignore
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
```

`ByteChunker` treats its input as one continuous stream. If messages are
unrelated, use `.per_message()`.

## NDJSON

Files with a byte order mark, common on Windows, are accepted.

Enable feature `ndjson` to decode line-delimited JSON from `Bytes` chunks without loading full files in memory:

```toml
ragpipe = { version = "0.5", features = ["ndjson"] }
```

Then use the `NdjsonDecoder` to decode chunks of JSON into `serde_json::Value`s:

```rust,ignore
use ragpipe::ndjson::NdjsonDecoder;

let decode = NdjsonDecoder::<serde_json::Value>::new()
    .max_line_bytes(1024 * 1024)
    .allow_empty_lines(true);
```

For file ingestion, use `NdjsonSource` directly:

```rust,ignore
use ragpipe::source::ndjson::NdjsonSource;

let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
    .allow_empty_lines(true);
```

By default, the first malformed or oversized line fails the pipeline. To keep
going, decide per line with `on_invalid_line`:

```rust,ignore
use ragpipe::ndjson::LineAction;
use ragpipe::source::ndjson::NdjsonSource;

let source = NdjsonSource::<serde_json::Value>::from_file("mocks/data.ndjson")
    .on_invalid_line(|bad| {
        eprintln!("line {}: {}", bad.line_number, bad.error);
        LineAction::Skip
    });
```
