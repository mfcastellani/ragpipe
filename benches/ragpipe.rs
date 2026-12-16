//! cargo bench --all-features

use std::fmt::Write;
use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use ragpipe::chunk::{Chars, MarkdownChunker, Tiktoken, Tokenizer};
use ragpipe::ndjson::NdjsonDecoder;
use ragpipe::pipeline::chain::Chain;
use ragpipe::pipeline::pipe::Pipe;
use ragpipe::prelude::*;

/// About 1 MB of Markdown with sections, paragraphs, lists and code.
fn markdown() -> Document {
    let mut text = String::new();
    let mut section = 0;
    while text.len() < 1_000_000 {
        section += 1;
        let level = "#".repeat(1 + section % 3);
        write!(
            text,
            "{level} Section number {section}\n\n\
             Stages communicate through bounded channels, so a slow stage makes the previous \
             ones wait. Memory use depends on capacity {section}, not on the size of the input.\n\n\
             A second paragraph, shorter than the first. It ends here.\n\n\
             - first item of list {section}\n- second item\n- third item, a little longer\n\n\
             ```rust\nlet capacity = {section};\nlet (tx, rx) = channel(capacity);\n```\n\n"
        )
        .unwrap();
    }
    Document::new("bench.md", text)
}

fn chunkers(c: &mut Criterion) {
    let document = markdown();
    let mut group = c.benchmark_group("chunk_1MB");
    group.sample_size(20);
    group.throughput(Throughput::Bytes(document.text.len() as u64));
    let mut bench = |name: &str, chunker: &dyn Fn() -> usize| {
        group.bench_function(name, |b| b.iter(|| black_box(chunker())));
    };
    let tokens = Tiktoken::cl100k_base();
    bench("tokenize_only", &|| tokens.count(&document.text));
    let chunker = TextChunker::new(Chars, 2_000).overlap(200);
    bench("text_chars", &|| chunker.chunk(&document).len());
    let chunker = TextChunker::new(Tiktoken::cl100k_base(), 512).overlap(64);
    bench("text_tokens", &|| chunker.chunk(&document).len());
    let chunker = TokenChunker::new(Tiktoken::cl100k_base(), 512).overlap(64);
    bench("token_windows", &|| chunker.chunk(&document).len());
    let chunker = MarkdownChunker::new(Tiktoken::cl100k_base(), 512).overlap(64);
    bench("markdown_tokens", &|| chunker.chunk(&document).len());
}

const ITEMS: u64 = 100_000;

async fn drive<P: Pipe<u64, u64> + 'static>(rt: Runtime, pipeline: P) {
    let (tx, mut rx, _cancel, handle) = rt.spawn(pipeline);
    let feed = tokio::spawn(async move {
        for n in 0..ITEMS {
            tx.send(n).await.unwrap();
        }
    });
    while rx.recv().await.is_some() {}
    feed.await.unwrap();
    handle.await.unwrap().unwrap();
}

/// What moving an item through stages costs, when the stages do nothing.
fn overhead(c: &mut Criterion) {
    let tokio = tokio::runtime::Runtime::new().unwrap();
    let mut group = c.benchmark_group("overhead_100k_items");
    group.sample_size(10);
    group.throughput(Throughput::Elements(ITEMS));

    let first = || ragpipe::pipeline::adapters::MapPipe(|n: u64| n + 1);
    let five = || -> Chain<_, _, u64> {
        first()
            .map(|n| n + 1)
            .map(|n| n + 1)
            .map(|n| n + 1)
            .map(|n| n + 1)
    };
    group.bench_function("1_map", |b| {
        b.to_async(&tokio).iter(|| drive(Runtime::new(), first()))
    });
    group.bench_function("5_maps", |b| {
        b.to_async(&tokio).iter(|| drive(Runtime::new(), five()))
    });
    group.bench_function("5_maps_with_metrics", |b| {
        b.to_async(&tokio)
            .iter(|| drive(Runtime::new().metrics(&Metrics::new()), five()))
    });
    for workers in [1, 8] {
        let id = BenchmarkId::new("try_map_workers", workers);
        group.bench_function(id, |b| {
            b.to_async(&tokio).iter(|| {
                let rt = Runtime::new().concurrency_stage("work", workers);
                drive(rt, first().try_map("work", |n| async move { Ok(n) }))
            })
        });
    }
}

fn ndjson(c: &mut Criterion) {
    let tokio = tokio::runtime::Runtime::new().unwrap();
    let line = format!(
        "{{\"id\": 1234, \"title\": \"A title\", \"body\": \"{}\"}}\n",
        "x".repeat(400)
    );
    let chunk = bytes::Bytes::from(line.repeat(100));
    let chunks = 100;
    let mut group = c.benchmark_group("ndjson");
    group.throughput(Throughput::Bytes((chunk.len() * chunks) as u64));
    group.bench_function("decode", |b| {
        b.to_async(&tokio).iter(|| async {
            let decoder = NdjsonDecoder::<serde_json::Value>::new();
            let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(decoder);
            let chunk = chunk.clone();
            tokio::spawn(async move {
                for _ in 0..chunks {
                    tx.send(chunk.clone()).await.unwrap();
                }
            });
            while rx.recv().await.is_some() {}
            handle.await.unwrap().unwrap();
        })
    });
}

criterion_group!(benches, chunkers, overhead, ndjson);
criterion_main!(benches);
