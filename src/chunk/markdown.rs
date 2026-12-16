use std::ops::Range;

use pulldown_cmark::{Event, HeadingLevel, Options, Parser, Tag, TagEnd};

use super::window::{Cut, Window};
use super::{Chunker, Span, Tokenizer};
use crate::document::embedding_text;

/// Splits Markdown by section, then each section like
/// [`TextChunker`](super::TextChunker).
///
/// - A chunk never spans two sections, and neither does the overlap.
/// - Heading lines are not part of a chunk's `text`. They are in its `headings`,
///   as the path from the outermost section, and count towards its size. Embed
///   [`Chunk::embedding_text`](crate::document::Chunk::embedding_text) to
///   include them. Sections without content of their own produce no chunk.
/// - Code blocks and tables are kept whole when they fit in a chunk.
/// - YAML front matter is left out.
#[derive(Debug, Clone)]
pub struct MarkdownChunker<T> {
    tokenizer: T,
    max_size: usize,
    overlap: usize,
}

impl<T: Tokenizer> MarkdownChunker<T> {
    /// `max_size` is in tokens (minimum 1) and includes the headings. If they
    /// take more than half of it, the text still gets the other half and the
    /// total exceeds `max_size`.
    pub fn new(tokenizer: T, max_size: usize) -> Self {
        Self {
            tokenizer,
            max_size: max_size.max(1),
            overlap: 0,
        }
    }

    /// Repeat up to this many tokens from the end of the previous chunk of the
    /// same section, starting on a whole word.
    ///
    /// Limited to half of `max_size`.
    pub fn overlap(mut self, tokens: usize) -> Self {
        self.overlap = tokens.min(self.max_size / 2);
        self
    }
}

impl<T: Tokenizer> Chunker for MarkdownChunker<T> {
    fn split(&self, text: &str) -> Vec<Span> {
        let outline = Outline::parse(text);
        let token_ends = self.tokenizer.token_ends(text);
        let mut spans = Vec::new();

        for Section { body, headings } in outline.sections {
            let measure = |piece: &str| self.tokenizer.count(&embedding_text(&headings, piece));
            let for_headings = if headings.is_empty() { 0 } else { measure("") };
            let max_size = self.max_size.max(for_headings + self.max_size.div_ceil(2));
            Window {
                text,
                token_ends: &token_ends,
                max_size,
                overlap: self.overlap.min((max_size - for_headings) / 2),
                measure: &measure,
                cut: Cut::Natural {
                    keep_whole: &outline.blocks,
                },
            }
            .split(body, |range, size| {
                spans.push(Span {
                    range,
                    size,
                    headings: headings.clone(),
                })
            });
        }
        spans
    }
}

struct Section {
    body: Range<usize>,
    headings: Vec<String>,
}

struct Outline {
    sections: Vec<Section>,
    /// Code blocks and tables.
    blocks: Vec<Range<usize>>,
}

impl Outline {
    fn parse(text: &str) -> Self {
        let options = Options::ENABLE_TABLES | Options::ENABLE_YAML_STYLE_METADATA_BLOCKS;
        let mut sections = Vec::new();
        let mut blocks = Vec::new();
        let mut path: Vec<(HeadingLevel, String)> = Vec::new();
        let mut body_start = 0;
        let mut depth = 0;
        let mut title: Option<String> = None;

        let section = |body: Range<usize>, path: &[(HeadingLevel, String)]| Section {
            body,
            headings: path
                .iter()
                .map(|(_, title)| title.trim().to_owned())
                .filter(|title| !title.is_empty())
                .collect(),
        };

        for (event, range) in Parser::new_ext(text, options).into_offset_iter() {
            match event {
                Event::Start(tag) => {
                    match tag {
                        // Headings inside quotes or lists don't start a section.
                        Tag::Heading { .. } if depth == 0 => {
                            sections.push(section(body_start..range.start, &path));
                            title = Some(String::new());
                        }
                        Tag::CodeBlock(_) | Tag::Table(_) => blocks.push(range),
                        Tag::MetadataBlock(_) => body_start = range.end,
                        _ => {}
                    }
                    depth += 1;
                }
                Event::End(tag) => {
                    depth -= 1;
                    if let (TagEnd::Heading(level), 0) = (tag, depth) {
                        path.retain(|(outer, _)| *outer < level);
                        path.push((level, title.take().unwrap_or_default()));
                        body_start = range.end;
                    }
                }
                Event::Text(t) | Event::Code(t) => {
                    if let Some(title) = &mut title {
                        title.push_str(&t);
                    }
                }
                Event::SoftBreak | Event::HardBreak => {
                    if let Some(title) = &mut title {
                        title.push(' ');
                    }
                }
                _ => {}
            }
        }
        sections.push(section(body_start..text.len(), &path));
        Self { sections, blocks }
    }
}
