# Documents and chunks

A `Document` has an `id`, its `text` and JSON `metadata`. The id must identify
the source across runs, such as a path, URL or database key. Build documents
with `Document::new`, `Document::from_file`, or deserialize them, for example
with `NdjsonSource::<Document>`.

Each `Chunk` keeps what retrieval needs:

- `range`: its position in the document, for citations
- `headings`: the sections it is in (Markdown only)
- `metadata`: copied from the document
- `size`: in tokens
- `id`: a UUID derived from the document id, headings and text

Because ids depend on content and not on position, ingesting a document again
overwrites its chunks, and unchanged chunks keep their ids. Chunks whose text
changed get new ids, and the old ones stay in your store: see
[replacing documents](stores.md#replacing-documents).

## Chunkers

| Chunker | Cuts at |
|---|---|
| `TextChunker` | paragraphs, then sentences, lines and words |
| `MarkdownChunker` | sections, then like `TextChunker`; keeps code blocks and tables whole if they fit |
| `TokenChunker` | exact token windows |

```rust,ignore
use ragpipe::chunk::{Chars, Chunker, TextChunker, Tiktoken};

// Sizes are in tokens of the given tokenizer.
let chunker = TextChunker::new(Tiktoken::cl100k_base(), 512).overlap(64);
pipeline.pipe(chunker);

// Chars needs no feature. Chunkers also work without a pipeline.
let chunks = TextChunker::new(Chars, 2_000).chunk(&document);
```

Sizes are checked on the final text of each chunk, so they are a real limit and
not an estimate. Use the tokenizer of the model you embed with: implement
`Tokenizer` for others, and `Chunker` for your own splitting rules.

`MarkdownChunker` leaves heading lines out of `text` and puts them in
`headings`. Embed `chunk.embedding_text()`, which includes them.

The whole text of a document is in memory while it is chunked. Memory use is
bounded by document size times channel capacity, so use a small `buffer_stage`
for `"chunker"` if documents are large.

## Batching

`Batcher` groups items by count, total weight and time, whichever comes first.
`flatten` does the opposite:

```rust,ignore
Batcher::new(64)
    .max_weight(8_000, |chunk: &Chunk| chunk.size)
    .max_wait(Duration::from_millis(500));
```
