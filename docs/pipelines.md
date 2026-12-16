# Pipelines

A pipeline is a chain of stages:

```
Source → Decode → Chunk → Embed → Store
```

Each stage is a Pipe:

```rust,ignore
#[async_trait]
pub trait Pipe<I, O>: Send + Sync {
    fn stage_name(&self) -> &'static str;

    async fn process(
        &self,
        input: Receiver<I>,
        output: Sender<O>,
        buffer: usize,
        cancel: CancelToken,
    ) -> Result<()>;
}
```

Stages communicate through bounded Tokio channels, providing:

- streaming semantics
- natural backpressure
- predictable memory usage

## Adapters

### map

```rust,ignore
source.map(|x| x * 10)
```

### filter

```rust,ignore
source.filter(|x| x.is_valid())
```

### inspect

```rust,ignore
source.inspect(|chunk| println!("chunk size = {}", chunk.len()))
```

### try_map + retry

```rust,ignore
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
```

`RetryPolicy::new(max_attempts)` retries nothing by default until `.retry_if(...)` is set.

Jitter is random, so concurrent workers that fail together do not retry together.

### Retrying on errors from other crates

Wrap errors with `Error::external` to keep their type. `retry_if` can then tell
them apart, and `retry_after` can honour a delay requested by the server. Here
`ApiError` stands for your client's error type:

```rust,ignore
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
```

A `retry_after` delay replaces the backoff and is not capped by `max_delay`.

### try_map_ref

`try_map` takes each item by value, so the item must be `Clone` (it is only
cloned when another attempt may follow). For large or non-`Clone` items use
`try_map_ref`, which passes an `Arc` shared by all attempts:

```rust,ignore
let pipeline = source
    .try_map_ref("embed", |chunk| async move { embed_ref(&chunk).await })
    .with_retry(retry);
```

### Rate limiting

`with_rate_limit` takes one permit per call, retries included. Clones of a
`RateLimiter` share the quota, also across pipelines:

```rust,ignore
let requests = RateLimiter::new(500, Duration::from_secs(60));

let pipeline = source
    .try_map_ref("embed", |batch| async move { embed_batch(&batch).await })
    .with_rate_limit(requests.clone());
```

For limits on something else, such as tokens per minute, call
`limiter.acquire(tokens).await` inside the closure.

### on_error semantics

`on_error` can decide per-item behavior:

- `ErrorAction::Default`: let the retry policy decide, as without a handler
- `ErrorAction::Retry`: retry the same item, even if `retry_if` would not (still
  bounded by `max_attempts`)
- `ErrorAction::Skip`: drop current item and continue stream processing
- `ErrorAction::Fail(err)`: fail stage immediately with `err`

If an error handler is registered, its action replaces the policy's decision.
Return `Default` for the errors it has no opinion about.

```rust,ignore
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
```

### Dead letters

By default, an item that fails stops the pipeline. `on_error` can skip it, but
then it is gone. `dead_letters` sends it to a channel, with its error, and goes on
with the next ones:

```rust,ignore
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
```

- **When:** the error is not retryable, or the attempts are used up.
- **Read it while the pipeline runs.** When the channel is full, the stage waits.
  It closes when the pipeline ends. If the receiver is dropped, failures stop the
  pipeline again.
- **Problems that affect every item**, such as a wrong API key, would turn all of
  them into dead letters. Return `ErrorAction::Fail` from `on_error` for those.
- **The item** is what the stage received, in an `Arc` in `try_map_ref` stages.
- **Batches:** `embed_with`, `upsert_into`, `Incremental::store` and your own
  `TryMapPipe::by_batch` stages split a batch that fails with an error that is
  not retryable, until only the bad items are left. Those become dead letters, as
  batches of one, and the others go on. `ErrorAction::Skip` works the same way. In
  a batch of 64 this takes about 12 more calls for each bad item. Set `retry_if`:
  without it no error is retryable, and an outage would split every batch.

[`examples/dead_letters.rs`](../examples/dead_letters.rs) records them in a file.

## Runtime

### spawn_sink

When the last stage of a pipeline outputs `()`, use `spawn_sink` to avoid
manually draining a `Receiver<()>`:

```rust,ignore
let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

tx.send(()).await.unwrap();
drop(tx);
handle.await??;
```

### buffer_stage

Override the buffer of the channel that feeds a specific stage. For the first
stage, it is the channel you send to:

```rust,ignore
let rt = Runtime::new()
    .buffer(128)              // global default
    .buffer_stage("embed", 8); // narrow buffer into a slow stage
```

### concurrency_stage

Run multiple async workers in parallel for `try_map` or `try_map_ref` stages:

```rust,ignore
let rt = Runtime::new()
    .concurrency_stage("embed", 4); // 4 parallel embed workers
```

Output ordering is **not** preserved when `workers > 1`, unless the stage is
marked with `.ordered()`:

```rust,ignore
source
    .try_map("embed", |chunk| async move { embed(chunk).await })
    .ordered();
```

Ordering buffers nothing extra, but one slow item eventually holds up the other
workers.

Only `try_map` and `try_map_ref` stages can have several workers, and the stages
made of them: `embed_with`, `upsert_into`, `chunk_with` and `Incremental`.

A setting for a stage that does not exist, or that cannot have workers, is
ignored. The `ragpipe.setting.unused` warning in the [traces](#observability)
tells you about it, so a typo does not go unnoticed.

All three options compose:

```rust,ignore
let rt = Runtime::new()
    .buffer(64)
    .buffer_stage("embed", 8)
    .concurrency_stage("embed", 4);

let (tx, _cancel, handle) = rt.spawn_sink(pipeline);
```

## Cancellation

Every pipeline receives a CancelToken:

```rust,ignore
use ragpipe::error::Error;

let (tx, cancel, handle) = rt.spawn_sink(pipeline);
cancel.cancel(); // stops the entire pipeline

match handle.await? {
    Ok(()) => println!("finished"),
    Err(Error::Cancelled) => println!("stopped early"),
    Err(err) => return Err(err),
}
```

Built-in stages stop even while waiting on a full channel, a retry delay or a
`try_map` call. A call in flight is dropped at its current `.await`, so the
remote side may or may not have processed it.

In custom stages, wrap anything that can wait for long, including `send`:

```rust,ignore
match cancel.run_until_cancelled(output.send(item)).await {
    Some(Ok(())) => {}
    _ => break, // cancelled, or downstream closed
}
```

## API Contracts

- **Backpressure:** stages communicate via bounded Tokio channels.
- **Parallelism:** each stage runs on its own task. Very heavy CPU work should
  still go through `tokio::task::spawn_blocking`.
- **Outcome:** the handle resolves to `Ok(())` when the pipeline ran to the end,
  `Err(Error::Cancelled)` when it was cancelled, and the stage's error when it
  failed.
- **Stage failure:** stages *before* the failed one are stopped at once. Stages
  *after* it finish the items they already received, then the error is reported.
  With concurrent workers, the first error or panic stops the other workers.
- **Retries:** `RetryPolicy::new(max_attempts)` retries nothing unless
  `.retry_if(...)` is configured.
- **Downstream closed:** treated as graceful shutdown, not as an error.
- **Triggers:** sources start on their `()` input. If `tx` is dropped without
  sending it, they finish without reading anything.
- **Minimum sizes:** buffer, worker and chunk sizes of 0 are treated as 1.

## Metrics

`Metrics` counts what each stage does. Read it whenever you want, also while the
pipeline runs:

```rust,ignore
let metrics = Metrics::new();
let rt = Runtime::new().metrics(&metrics);
let (tx, _cancel, handle) = rt.spawn_sink(pipeline);

for s in metrics.snapshot() {
    println!("{}: {} in, {} out, busy {:?}", s.stage, s.received, s.sent, s.busy);
}
```

There are also counts of `errors`, `retries`, `skipped` and `dead_letters`.

`busy` is the time spent working, added up over the workers of the stage. Waiting
for input, for room downstream, for a rate limit or for a retry does not count. To
find the bottleneck, divide it by the elapsed time and the number of workers: the
stage near 100% holds up the others. Give it more workers, if it is a `try_map`
stage.

Stages with the same name, such as two `map`s, are counted as one. Custom `Pipe`s
are not counted. ragpipe does not depend on a metrics library: export the snapshot
to the one you use.

[`examples/metrics.rs`](../examples/metrics.rs) prints a table.

## Observability

Tracing instrumentation is on by default. To leave it out, set
`default-features = false`.

Minimal setup with `tracing-subscriber`:

```rust,ignore
use tracing_subscriber::fmt;

fn main() {
    fmt()
        .with_target(false)
        .with_env_filter("ragpipe=info")
        .init();
}
```

With this enabled, ragpipe emits structured spans/events like:
- `ragpipe.stage`
- `ragpipe.retry.attempt_failed`
- `ragpipe.retry.sleep`
- `ragpipe.retry.exhausted`
- `ragpipe.error_handler.action`
- `ragpipe.downstream.closed`
- `ragpipe.setting.unused`
- `ragpipe.cancelled`
