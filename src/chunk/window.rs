//! The sliding window shared by the token-based chunkers.

use std::ops::Range;

/// How to split one section of a text.
pub(super) struct Window<'a> {
    pub text: &'a str,
    /// End offset of each token of the whole `text`.
    pub token_ends: &'a [usize],
    pub max_size: usize,
    pub overlap: usize,
    /// Real size of a chunk with this text. Tokenizing a piece on its own can
    /// give more tokens than it had as part of the whole, so plans made with
    /// `token_ends` are always checked with this.
    pub measure: &'a dyn Fn(&str) -> usize,
    pub cut: Cut<'a>,
}

#[derive(Clone, Copy)]
pub(super) enum Cut<'a> {
    /// Exactly at the size limit.
    Anywhere,
    /// At the best natural boundary, keeping these ranges whole if they fit.
    /// They must be sorted and not overlap.
    Natural { keep_whole: &'a [Range<usize>] },
}

/// Quality of a place to cut, from worst to best.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Boundary {
    Word,
    Line,
    Sentence,
    Paragraph,
}

impl Window<'_> {
    /// Calls `emit` with the range and size of each chunk of `section`.
    ///
    /// Chunks are trimmed, and everything outside them is whitespace. Each one
    /// contains some text the previous ones did not.
    pub fn split(&self, section: Range<usize>, mut emit: impl FnMut(Range<usize>, usize)) {
        let mut start = section.start;
        // Everything before this is already in a chunk.
        let mut covered = section.start;
        loop {
            covered = self.skip_whitespace(covered, section.end);
            if covered >= section.end {
                return;
            }
            start = self.skip_whitespace(start, section.end);

            let (range, size) = self.next_chunk(start, covered, section.end);
            emit(range.clone(), size);
            covered = range.end;
            start = self.overlap_start(&range);
        }
    }

    /// The chunk starting at `start`, or later if the overlap does not fit.
    fn next_chunk(&self, mut start: usize, covered: usize, limit: usize) -> (Range<usize>, usize) {
        let full_budget = self.max_size.saturating_sub((self.measure)("")).max(1);
        let mut budget = full_budget;
        loop {
            let first_token = self.token_ends.partition_point(|&end| end <= start);
            let planned = match budget.checked_sub(1) {
                None => start,
                Some(n) => match self.token_ends.get(first_token.saturating_add(n)) {
                    Some(&end) if end < limit => floor_char(self.text, end),
                    _ => limit,
                },
            };
            if start < covered && (planned <= covered || self.would_break_block(covered, planned)) {
                // The overlap takes the room needed by new text: do without it.
                start = covered;
                budget = full_budget;
                continue;
            }

            let one_char = self.char_end(start);
            let planned = planned.max(one_char);
            let end = match self.cut {
                Cut::Natural { keep_whole } if planned < limit => {
                    self.natural_cut(start, covered, planned, keep_whole)
                }
                _ => planned,
            };
            let end = start + self.text[start..end].trim_end().len();

            let size = (self.measure)(&self.text[start..end]);
            // A single character is emitted even if it is too large.
            if size <= self.max_size || end <= one_char {
                return (start..end, size);
            }
            budget = budget.saturating_sub(size - self.max_size);
        }
    }

    /// Whether cutting at `planned` breaks a block that starts at `covered` and
    /// could be kept whole.
    fn would_break_block(&self, covered: usize, planned: usize) -> bool {
        let Cut::Natural { keep_whole } = self.cut else {
            return false;
        };
        block_around(keep_whole, planned).is_some_and(|r| {
            self.text[..covered].trim_end().len() <= r.start && r.start <= covered && self.fits(r)
        })
    }

    fn fits(&self, block: &Range<usize>) -> bool {
        (self.measure)(self.text[block.clone()].trim()) <= self.max_size
    }

    /// Best place to cut in `(covered, planned]`.
    fn natural_cut(
        &self,
        start: usize,
        covered: usize,
        planned: usize,
        keep_whole: &[Range<usize>],
    ) -> usize {
        let inside = |at: usize| block_around(keep_whole, at);

        let cut_block = inside(planned);
        if let Some(block) = cut_block
            && block.start > covered
            && self.fits(block)
        {
            return block.start;
        }

        // Prefer the best boundary in the second half, so chunks stay well
        // filled. Failing that, the closest one before it.
        let half = start + (planned - start) / 2;
        let mut best: Option<(Boundary, usize)> = None;
        let mut at = planned;
        while at > covered {
            if at <= half && best.is_some() {
                break;
            }
            if self.text.is_char_boundary(at)
                && (inside(at).is_none() || inside(at) == cut_block)
                && let Some(found) = self.boundary(at)
            {
                if best.is_none_or(|(b, _)| found > b) {
                    best = Some((found, at));
                }
                if found == Boundary::Paragraph {
                    break;
                }
            }
            at -= 1;
        }
        best.map_or(planned, |(_, at)| at)
    }

    /// What kind of boundary there is at `at`, if any.
    fn boundary(&self, at: usize) -> Option<Boundary> {
        let (before, after) = self.text.split_at(at);
        let previous = before.chars().next_back()?;
        // CJK full stops are not followed by a space.
        if matches!(previous, '。' | '！' | '？') {
            return Some(Boundary::Sentence);
        }
        if !after.starts_with(char::is_whitespace) {
            return None;
        }
        let next_line = after.strip_prefix("\r\n").or(after.strip_prefix('\n'));
        if next_line.is_some_and(|l| l.trim_start_matches([' ', '\t', '\r']).starts_with('\n')) {
            return Some(Boundary::Paragraph);
        }
        if matches!(previous, '.' | '!' | '?' | '…') {
            return Some(Boundary::Sentence);
        }
        Some(if next_line.is_some() {
            Boundary::Line
        } else {
            Boundary::Word
        })
    }

    /// Where the chunk after `previous` starts.
    fn overlap_start(&self, previous: &Range<usize>) -> usize {
        let end = previous.end;
        let last_token = self.token_ends.partition_point(|&e| e < end);
        let Some(before) = last_token.checked_sub(self.overlap) else {
            return end;
        };
        if self.overlap == 0 || self.token_ends[before] <= previous.start {
            // Never repeat a whole chunk.
            return end;
        }
        let earliest = ceil_char(self.text, self.token_ends[before]);

        let Cut::Natural { keep_whole } = self.cut else {
            return earliest;
        };
        // Start on a whole word. Text without spaces has no such place.
        let word = self.text[earliest..end]
            .char_indices()
            .map(|(i, c)| (earliest + i, c))
            .find(|&(i, c)| !c.is_whitespace() && self.text[..i].ends_with(char::is_whitespace))
            .map_or(earliest, |(i, _)| i);
        // Nor on the tail of a block that was kept whole.
        match block_around(keep_whole, word) {
            Some(block) if block.end <= end || self.text[end..block.end].trim().is_empty() => end,
            _ => word,
        }
    }

    fn skip_whitespace(&self, from: usize, limit: usize) -> usize {
        limit - self.text[from..limit].trim_start().len()
    }

    fn char_end(&self, at: usize) -> usize {
        at + self.text[at..].chars().next().map_or(0, char::len_utf8)
    }
}

/// The block that has `at` strictly inside it.
fn block_around(blocks: &[Range<usize>], at: usize) -> Option<&Range<usize>> {
    let next = blocks.partition_point(|r| r.start < at);
    blocks[..next].last().filter(|r| at < r.end)
}

fn floor_char(text: &str, mut at: usize) -> usize {
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

fn ceil_char(text: &str, mut at: usize) -> usize {
    while !text.is_char_boundary(at) {
        at += 1;
    }
    at
}
