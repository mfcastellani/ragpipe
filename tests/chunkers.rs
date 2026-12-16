use proptest::prelude::*;
use ragpipe::chunk::{Chars, Chunker, TextChunker, TokenChunker, Tokenizer};
use ragpipe::document::{Chunk, ChunkId, Document};

fn texts(chunks: &[Chunk]) -> Vec<&str> {
    chunks.iter().map(|c| c.text.as_str()).collect()
}

fn split(chunker: impl Chunker, text: &str) -> Vec<Chunk> {
    chunker.chunk(&Document::new("doc", text))
}

/// What every chunker must guarantee, whatever the input.
fn check_invariants(
    text: &str,
    chunks: &[Chunk],
    count: &dyn Fn(&str) -> usize,
    max: usize,
) -> Result<(), TestCaseError> {
    let mut covered = 0;
    for (i, chunk) in chunks.iter().enumerate() {
        prop_assert_eq!(chunk.index, i);
        prop_assert_eq!(&text[chunk.range.clone()], &chunk.text);
        prop_assert_eq!(chunk.size, count(&chunk.text));
        prop_assert!(chunk.size <= max || chunk.text.chars().count() == 1);
        prop_assert_eq!(chunk.text.trim(), &chunk.text);
        prop_assert!(chunk.range.end > covered, "chunk adds nothing new");
        if chunk.range.start > covered {
            prop_assert!(text[covered..chunk.range.start].trim().is_empty());
        }
        covered = chunk.range.end;
    }
    prop_assert!(text[covered..].trim().is_empty(), "text was lost");

    let ids: std::collections::HashSet<_> = chunks.iter().map(|c| c.id).collect();
    prop_assert_eq!(ids.len(), chunks.len(), "ids must be unique");
    Ok(())
}

/// Like the worst of real tokenizers: tokens end inside characters, and a
/// leading space joins the next token, so trimming changes the count.
struct Hostile;

impl Tokenizer for Hostile {
    fn token_ends(&self, text: &str) -> Vec<usize> {
        let bytes = text.as_bytes();
        let mut ends = Vec::new();
        let mut at = 0;
        while at < bytes.len() {
            at += if bytes[at] == b' ' { 5 } else { 3 };
            ends.push(at.min(bytes.len()));
        }
        ends
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1500))]

    #[test]
    fn invariants_hold(
        text in "([a-zé🦀。.!?]{0,9}[ \n\t]{0,3}){0,60}",
        max in 1usize..40,
        overlap in 0usize..40,
    ) {
        let chars = |t: &str| Chars.count(t);
        let hostile = |t: &str| Hostile.count(t);
        check_invariants(&text, &split(TextChunker::new(Chars, max).overlap(overlap), &text), &chars, max)?;
        check_invariants(&text, &split(TokenChunker::new(Chars, max).overlap(overlap), &text), &chars, max)?;
        check_invariants(&text, &split(TextChunker::new(Hostile, max).overlap(overlap), &text), &hostile, max)?;
        check_invariants(&text, &split(TokenChunker::new(Hostile, max).overlap(overlap), &text), &hostile, max)?;
    }
}

#[test]
fn prefers_paragraphs_then_sentences_then_words() {
    let text = "One two. Three four.\n\nFive six seven. Eight nine ten eleven";
    let chunks = split(TextChunker::new(Chars, 24), text);
    assert_eq!(
        texts(&chunks),
        [
            "One two. Three four.",
            "Five six seven.",
            "Eight nine ten eleven"
        ]
    );
}

#[test]
fn prefers_sentences_over_wrapped_lines() {
    let chunks = split(
        TextChunker::new(Chars, 24),
        "First part\nends here. Then\nmore follows",
    );
    assert_eq!(
        texts(&chunks),
        ["First part\nends here.", "Then\nmore follows"]
    );
}

#[test]
fn overlap_starts_on_a_whole_word() {
    let text = "alpha beta gamma delta epsilon zeta";
    let chunks = split(TextChunker::new(Chars, 17).overlap(8), text);
    assert_eq!(
        texts(&chunks),
        [
            "alpha beta gamma",
            "gamma delta",
            "delta epsilon",
            "epsilon zeta"
        ]
    );
}

#[test]
fn token_windows_are_uniform_with_exact_overlap() {
    let chunks = split(TokenChunker::new(Chars, 4).overlap(2), "abcdefghij");
    assert_eq!(texts(&chunks), ["abcd", "cdef", "efgh", "ghij"]);
}

#[test]
fn unspaced_text_is_still_split_and_overlapped() {
    let chunks = split(
        TextChunker::new(Chars, 6).overlap(2),
        "検索拡張生成は便利です",
    );
    assert!(chunks.len() > 1);
    assert!(chunks[1].range.start < chunks[0].range.end);
}

#[test]
fn blank_documents_have_no_chunks() {
    assert!(split(TextChunker::new(Chars, 10), "").is_empty());
    assert!(split(TextChunker::new(Chars, 10), " \n\n\t").is_empty());
}

#[test]
fn chunks_carry_document_identity_and_metadata() {
    let doc = Document::new("a.txt", "hello world").with_metadata("lang", "en");
    let chunks = TextChunker::new(Chars, 5).chunk(&doc);
    assert_eq!(chunks.len(), 2);
    assert!(chunks.iter().all(|c| c.document_id == "a.txt"));
    assert!(chunks.iter().all(|c| c.metadata["lang"] == "en"));
}

// ── Ids ─────────────────────────────────────────────────────────────────────

#[test]
fn ids_survive_insertions_but_not_changes() {
    let chunker = TextChunker::new(Chars, 12);
    let ids = |id: &str, text: &str| -> Vec<ChunkId> {
        chunker
            .chunk(&Document::new(id, text))
            .iter()
            .map(|c| c.id)
            .collect()
    };
    let before = ids("a", "Second one.\n\nThird one.");
    let after = ids("a", "First one.\n\nSecond one.\n\nThird one!");
    assert_eq!(after[1], before[0], "unchanged chunk that moved");
    assert_ne!(after[2], before[1], "changed chunk");
    assert_ne!(ids("b", "Second one.")[0], before[0], "other document");
}

#[test]
fn repeated_content_gets_distinct_but_stable_ids() {
    let run = || split(TextChunker::new(Chars, 5), "same\n\nsame\n\nsame");
    let (first, second) = (run(), run());
    assert_eq!(texts(&first), ["same", "same", "same"]);
    assert_ne!(first[0].id, first[1].id);
    assert_ne!(first[1].id, first[2].id);
    assert_eq!(first, second);
}

/// If this fails, upgrading ragpipe would orphan every vector already stored.
#[test]
fn ids_do_not_change_between_versions() {
    let id = split(TextChunker::new(Chars, 10), "hello")[0].id;
    assert_eq!(id.to_string(), "f20bb5a6-e386-805b-9454-7c9e1fa58582");
}

#[test]
fn chunks_round_trip_through_json() {
    let embedded = split(TextChunker::new(Chars, 10), "hello")
        .remove(0)
        .with_embedding(vec![0.5, -1.0]);
    let json = serde_json::to_string(&embedded).unwrap();
    assert!(json.contains(&format!("\"{}\"", embedded.chunk.id)));
    assert_eq!(
        serde_json::from_str::<ragpipe::document::EmbeddedChunk>(&json).unwrap(),
        embedded
    );
    for bad in ["", "xyz", "+0000000-0000-0000-0000-000000000000"] {
        assert!(bad.parse::<ChunkId>().is_err());
    }
}

#[test]
fn documents_can_omit_metadata_in_json() {
    let doc: Document = serde_json::from_str(r#"{"id":"1","text":"hi"}"#).unwrap();
    assert_eq!(doc, Document::new("1", "hi"));
}

#[tokio::test]
async fn from_file_names_the_file_in_errors() {
    let err = Document::from_file("/nonexistent/doc.md")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("/nonexistent/doc.md"), "{err}");
    assert!(
        matches!(err, ragpipe::error::Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound)
    );
}

// ── Real tokenizer ──────────────────────────────────────────────────────────

#[cfg(feature = "tiktoken")]
mod tiktoken {
    use ragpipe::chunk::Tiktoken;

    use super::*;

    #[test]
    fn counts_model_tokens() {
        let t = Tiktoken::cl100k_base();
        assert_eq!(t.count("hello world"), 2);
        assert_eq!(t.token_ends("hello world"), [5, 11]);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]

        #[test]
        fn limits_hold_for_real_tokens(
            text in "(Rust|ação|não|🦀|検索|[a-zA-Z0-9]{1,12}|[ \n.,]{1,3}){0,120}",
            max in 1usize..30,
            overlap in 0usize..15,
        ) {
            let t = Tiktoken::cl100k_base();
            let count = |s: &str| t.count(s);
            check_invariants(&text, &split(TextChunker::new(t, max).overlap(overlap), &text), &count, max)?;
            check_invariants(&text, &split(TokenChunker::new(t, max).overlap(overlap), &text), &count, max)?;
        }
    }
}

// ── Markdown ────────────────────────────────────────────────────────────────

#[cfg(feature = "markdown")]
mod markdown {
    use ragpipe::chunk::MarkdownChunker;

    use super::*;

    #[test]
    fn splits_by_section_and_tracks_the_heading_path() {
        let text = "---\ntitle: x\n---\nintro\n\n# Guide\n\n## Install `cli`\nrun it\n\n\
                    ```sh\n# not a heading\n```\n\nUsage\n-----\nuse it\n\n# Other\nend\n";
        let chunks = split(MarkdownChunker::new(Chars, 200), text);
        let found: Vec<_> = chunks
            .iter()
            .map(|c| (c.headings.join("/"), c.text.as_str()))
            .collect();
        assert_eq!(
            found,
            [
                ("".into(), "intro"),
                (
                    "Guide/Install cli".into(),
                    "run it\n\n```sh\n# not a heading\n```"
                ),
                ("Guide/Usage".into(), "use it"),
                ("Other".into(), "end"),
            ]
        );
        assert_eq!(chunks[2].embedding_text(), "Guide > Usage\n\nuse it");
        assert_eq!(chunks[2].size, Chars.count("Guide > Usage\n\nuse it"));
    }

    #[test]
    fn keeps_code_blocks_whole_when_they_fit() {
        let code = "```\nlet a = 1;\n\nlet b = 2;\n```";
        let text = format!("Some words before it.\n\n{code}\n\nSome words after it.");
        for overlap in [0, 15] {
            let chunks = split(MarkdownChunker::new(Chars, 40).overlap(overlap), &text);
            assert!(chunks.iter().any(|c| c.text.contains(code)), "{chunks:#?}");
            for chunk in &chunks {
                assert_eq!(chunk.text.matches("```").count() % 2, 0, "{chunks:#?}");
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1000))]

        #[test]
        fn blocks_that_fit_are_never_split(
            parts in proptest::collection::vec(("([a-z]{1,8}[ .]){1,12}", 1usize..4), 1..8),
            overlap in 0usize..30,
        ) {
            // Largest block: 3 lines of 6 bytes, a blank line each, and fences.
            let mut text = String::new();
            for (prose, lines) in &parts {
                text += &format!("{prose}\n\n```\n{}```\n\n", "x = 1;\n\n".repeat(*lines));
            }
            for c in split(MarkdownChunker::new(Chars, 40).overlap(overlap), &text) {
                prop_assert_eq!(c.text.matches("```").count() % 2, 0, "{:?}", c.text);
            }
        }
    }

    #[test]
    fn splits_code_blocks_that_do_not_fit() {
        let text = format!("```\n{}```", "let x = 1;\n".repeat(20));
        let chunks = split(MarkdownChunker::new(Chars, 50), &text);
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.size <= 50));
    }

    #[test]
    fn headings_change_the_id() {
        let id = |text| split(MarkdownChunker::new(Chars, 50), text)[0].id;
        assert_ne!(id("# A\nbody"), id("# B\nbody"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(1000))]

        #[test]
        fn never_panics_and_respects_the_limit(
            text in "(# |## |```\n|---\n|\\| a \\| b \\|\n|> |- |[a-zé🦀]{1,9}|[ \n.]{1,3}){0,80}",
            max in 1usize..60,
            overlap in 0usize..30,
        ) {
            let mut end = 0;
            for c in split(MarkdownChunker::new(Chars, max).overlap(overlap), &text) {
                prop_assert_eq!(&text[c.range.clone()], &c.text);
                prop_assert_eq!(c.size, Chars.count(&c.embedding_text()));
                let headings = c.size - Chars.count(&c.text);
                prop_assert!(c.size <= max.max(headings + max.div_ceil(2)));
                prop_assert!(c.range.end > end);
                end = c.range.end;
            }
        }
    }
}
