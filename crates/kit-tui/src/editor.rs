//! A multi-line prompt editor with the line-editing keys people already have
//! in their fingers.
//!
//! The buffer is a plain `String` with a byte cursor; newlines are ordinary
//! characters, so a prompt can span lines without a separate line model. Every
//! mutation keeps the cursor on a character boundary.

use unicode_width::UnicodeWidthStr;

#[derive(Debug, Default)]
pub struct Editor {
    text: String,
    cursor: usize,
    history: Vec<String>,
    /// Index into `history` while browsing it, newest last.
    browsing: Option<usize>,
    /// The in-progress prompt parked while browsing history.
    stashed: String,
}

impl Editor {
    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Moves the cursor to a valid byte boundary without changing the draft.
    pub fn set_cursor(&mut self, cursor: usize) {
        if cursor <= self.text.len() && self.text.is_char_boundary(cursor) {
            self.cursor = cursor;
        }
    }

    /// Replaces the initial slash-command token and leaves following text intact.
    pub fn replace_command_token(&mut self, replacement: &str) -> bool {
        if !self.text.starts_with('/') {
            return false;
        }
        let end = self
            .text
            .char_indices()
            .find_map(|(index, character)| character.is_whitespace().then_some(index))
            .unwrap_or(self.text.len());
        self.text.replace_range(..end, replacement);
        self.cursor = replacement.len();
        true
    }

    pub fn is_empty(&self) -> bool {
        self.text.trim().is_empty()
    }

    /// Soft-wraps the prompt to `width` columns as byte ranges into `self.text`,
    /// paired with the cursor's `(row, column)` cell in the wrapped layout.
    pub fn row_ranges_with_cursor(&self, width: usize) -> (Vec<(usize, usize)>, (usize, usize)) {
        if self.text.is_empty() {
            return (vec![(0, 0)], (0, 0));
        }
        let mut ranges = self.rows(width);
        let index = self.cursor_row(&ranges);
        let (start, _) = ranges[index];
        let mut cursor = (index, display_width(&self.text[start..self.cursor]));
        if cursor.1 >= width.max(1) {
            let end = self.text.len();
            ranges.push((end, end));
            cursor = (ranges.len() - 1, 0);
        }
        (ranges, cursor)
    }

    /// Soft-wraps the prompt to `width` columns, with the cursor's cell in the
    /// wrapped layout.
    ///
    /// The prompt is edited in logical lines but shown in display rows, so
    /// wrapping and cursor placement have to agree: both come from this one
    /// pass over the buffer.
    pub fn wrapped(&self, width: usize) -> (Vec<String>, (usize, usize)) {
        let (ranges, cursor) = self.row_ranges_with_cursor(width);
        let rows = ranges
            .into_iter()
            .map(|(start, end)| self.text[start..end].to_string())
            .collect();
        (rows, cursor)
    }

    /// Display row and column for a byte offset in the prompt.
    /// Returns `None` if the offset is out of bounds or splits a character.
    pub fn display_position(&self, offset: usize, width: usize) -> Option<(usize, usize)> {
        let prefix = self.text.get(..offset)?;
        let width = width.max(1);
        let ranges = self.rows(width);
        let index = self.offset_row(&ranges, offset);
        let (start, _) = ranges[index];
        let column = display_width(&prefix[start..]);
        Some(if column >= width {
            (index + 1, 0)
        } else {
            (index, column)
        })
    }

    /// Display rows the prompt needs at `width` columns.
    #[cfg(test)]
    pub fn display_rows(&self, width: usize) -> usize {
        let ranges = self.rows(width);
        let index = self.cursor_row(&ranges);
        let (start, _) = ranges[index];
        let extra = usize::from(self.text[start..self.cursor].width() >= width.max(1));
        ranges.len() + extra
    }

    /// Moves to the display row above, keeping the column. Returns false on the
    /// first row so the caller can fall back to history browsing.
    pub fn move_row_up(&mut self, width: usize) -> bool {
        let ranges = self.rows(width);
        let index = self.cursor_row(&ranges);
        if index == 0 {
            return false;
        }
        self.move_between_rows(ranges[index], ranges[index - 1]);
        true
    }

    /// Moves to the display row below, keeping the column.
    pub fn move_row_down(&mut self, width: usize) -> bool {
        let ranges = self.rows(width);
        let index = self.cursor_row(&ranges);
        if index + 1 >= ranges.len() {
            return false;
        }
        self.move_between_rows(ranges[index], ranges[index + 1]);
        true
    }

    fn move_between_rows(&mut self, from: (usize, usize), to: (usize, usize)) {
        let column = self.text[from.0..self.cursor].chars().count();
        self.cursor = to.0 + char_offset(&self.text[to.0..to.1], column);
    }

    /// Byte ranges of the display rows, one per wrapped or logical line.
    fn rows(&self, width: usize) -> Vec<(usize, usize)> {
        let width = width.max(1);
        if self.text.len() <= width && self.text.bytes().all(is_printable_ascii) {
            return vec![(0, self.text.len())];
        }
        let mut ranges = Vec::with_capacity((self.text.len() / width + 1).min(256));
        let mut line_start = 0;
        for line in self.text.split('\n') {
            push_segments(line, width, line_start, &mut ranges);
            line_start += line.len() + 1;
        }
        ranges
    }

    /// The display row holding the cursor. A cursor resting exactly on a soft
    /// break belongs to the row that follows it.
    fn cursor_row(&self, ranges: &[(usize, usize)]) -> usize {
        self.offset_row(ranges, self.cursor)
    }

    fn offset_row(&self, ranges: &[(usize, usize)], offset: usize) -> usize {
        ranges
            .iter()
            .position(|(_, end)| offset < *end || (offset == *end && self.ends_row(*end)))
            .unwrap_or_else(|| ranges.len() - 1)
    }

    fn ends_row(&self, at: usize) -> bool {
        at == self.text.len() || self.text[at..].starts_with('\n')
    }

    /// Takes the prompt, records it in the history, and clears the buffer.
    /// Returns the unsent draft stashed while browsing history, if any.
    pub fn stashed_draft(&self) -> Option<&str> {
        self.browsing
            .is_some()
            .then_some(self.stashed.as_str())
            .filter(|draft| !draft.is_empty())
    }

    pub fn submit(&mut self) -> String {
        let text = std::mem::take(&mut self.text);
        self.cursor = 0;
        self.browsing = None;
        self.stashed.clear();
        self.remember(text.clone());
        text
    }

    /// Keeps text available for manual recall without submitting or changing the draft.
    pub fn remember(&mut self, text: String) {
        const MAX_HISTORY_ENTRIES: usize = 1_000;
        const MAX_HISTORY_BYTES: usize = 4 * 1024 * 1024;
        if self.history.last() != Some(&text) {
            self.history.push(text);
            let mut total_bytes: usize = self.history.iter().map(String::len).sum();
            let mut drop_count = 0;
            while self.history.len() - drop_count > MAX_HISTORY_ENTRIES
                || (self.history.len() - drop_count > 1 && total_bytes > MAX_HISTORY_BYTES)
            {
                total_bytes = total_bytes.saturating_sub(self.history[drop_count].len());
                drop_count += 1;
            }
            if drop_count > 0 {
                self.history.drain(..drop_count);
            }
        }
    }

    /// Drops the prompt without recording it in the history.
    pub fn clear(&mut self) {
        self.text.clear();
        self.cursor = 0;
        self.browsing = None;
    }

    pub fn insert_char(&mut self, character: char) {
        self.text.insert(self.cursor, character);
        self.cursor += character.len_utf8();
    }

    /// Inserts text at the cursor, made safe to edit and to draw.
    ///
    /// Pasted text arrives here whole, so this is the one place foreign content
    /// is normalised: every line ending becomes `\n`, tabs become spaces so
    /// wrapping and cursor columns agree with what is on screen, and any other
    /// control character is dropped rather than shown as a hole in the prompt.
    pub fn insert_str(&mut self, text: &str) {
        let mut cleaned = String::with_capacity(text.len());
        let mut characters = text.chars().peekable();
        while let Some(character) = characters.next() {
            match character {
                '\r' => {
                    characters.next_if_eq(&'\n');
                    cleaned.push('\n');
                }
                '\n' => cleaned.push('\n'),
                '\t' => cleaned.push_str("    "),
                other if other.is_control() => {}
                other => cleaned.push(other),
            }
        }
        self.text.insert_str(self.cursor, &cleaned);
        self.cursor += cleaned.len();
    }

    pub fn replace_range(&mut self, range: std::ops::Range<usize>, replacement: &str) -> bool {
        if range.start > range.end
            || range.end > self.text.len()
            || !self.text.is_char_boundary(range.start)
            || !self.text.is_char_boundary(range.end)
        {
            return false;
        }
        self.text.replace_range(range.clone(), replacement);
        self.cursor = range.start + replacement.len();
        true
    }

    pub fn backspace(&mut self) {
        if let Some(previous) = self.prev_boundary(self.cursor) {
            self.text.replace_range(previous..self.cursor, "");
            self.cursor = previous;
        }
    }

    pub fn delete_forward(&mut self) {
        if let Some(next) = self.next_boundary(self.cursor) {
            self.text.replace_range(self.cursor..next, "");
        }
    }

    pub fn delete_word_back(&mut self) {
        let target = self.word_start();
        self.text.replace_range(target..self.cursor, "");
        self.cursor = target;
    }

    pub fn delete_word_forward(&mut self) {
        let target = self.word_end();
        self.text.replace_range(self.cursor..target, "");
    }

    /// `ctrl+u` / `cmd+backspace`: erase from the cursor to the line start,
    /// or erase the preceding newline when already at the line start.
    pub fn delete_to_line_start(&mut self) {
        let (start, _) = self.line_bounds(self.cursor);
        if start == self.cursor {
            self.backspace();
            return;
        }
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
    }

    /// `ctrl+k`: erase from the cursor to the line end.
    pub fn delete_to_line_end(&mut self) {
        let (_, end) = self.line_bounds(self.cursor);
        self.text.replace_range(self.cursor..end, "");
    }

    pub fn move_left(&mut self) {
        if let Some(previous) = self.prev_boundary(self.cursor) {
            self.cursor = previous;
        }
    }

    pub fn move_right(&mut self) {
        if let Some(next) = self.next_boundary(self.cursor) {
            self.cursor = next;
        }
    }

    pub fn move_word_left(&mut self) {
        self.cursor = self.word_start();
    }

    pub fn move_word_right(&mut self) {
        self.cursor = self.word_end();
    }

    pub fn move_line_start(&mut self) {
        self.cursor = self.line_bounds(self.cursor).0;
    }

    pub fn move_line_end(&mut self) {
        self.cursor = self.line_bounds(self.cursor).1;
    }

    pub fn has_history(&self) -> bool {
        !self.history.is_empty()
    }

    /// Recalls the previous prompt, parking any unsent draft.
    pub fn history_prev(&mut self) {
        if self.history.is_empty() {
            return;
        }
        let index = match self.browsing {
            None => {
                self.stashed = self.text.clone();
                self.history.len() - 1
            }
            Some(0) => 0,
            Some(index) => index - 1,
        };
        self.browsing = Some(index);
        self.set_text(self.history[index].clone());
    }

    /// Walks back towards the parked draft.
    pub fn history_next(&mut self) {
        let Some(index) = self.browsing else {
            return;
        };
        if index + 1 >= self.history.len() {
            self.browsing = None;
            let stashed = std::mem::take(&mut self.stashed);
            self.set_text(stashed);
            return;
        }
        self.browsing = Some(index + 1);
        self.set_text(self.history[index + 1].clone());
    }

    fn set_text(&mut self, text: String) {
        self.text = text;
        self.cursor = self.text.len();
    }

    /// Byte range of the line containing `at`, excluding the newline.
    fn line_bounds(&self, at: usize) -> (usize, usize) {
        let start = self.text[..at].rfind('\n').map_or(0, |newline| newline + 1);
        let end = self.text[at..]
            .find('\n')
            .map_or(self.text.len(), |newline| at + newline);
        (start, end)
    }

    fn prev_boundary(&self, at: usize) -> Option<usize> {
        self.text[..at]
            .char_indices()
            .next_back()
            .map(|(index, _)| index)
    }

    fn next_boundary(&self, at: usize) -> Option<usize> {
        self.text[at..]
            .chars()
            .next()
            .map(|character| at + character.len_utf8())
    }

    /// Start of the word before the cursor: skip separators, then word bytes.
    fn word_start(&self) -> usize {
        let mut index = self.cursor;
        while let Some(previous) = self.prev_boundary(index) {
            if is_word(self.text[previous..].chars().next().unwrap_or(' ')) {
                break;
            }
            index = previous;
        }
        while let Some(previous) = self.prev_boundary(index) {
            if !is_word(self.text[previous..].chars().next().unwrap_or(' ')) {
                break;
            }
            index = previous;
        }
        index
    }

    /// End of the word after the cursor.
    fn word_end(&self) -> usize {
        let mut index = self.cursor;
        while let Some(character) = self.text[index..].chars().next() {
            if is_word(character) {
                break;
            }
            index += character.len_utf8();
        }
        while let Some(character) = self.text[index..].chars().next() {
            if !is_word(character) {
                break;
            }
            index += character.len_utf8();
        }
        index
    }
}

fn is_printable_ascii(byte: u8) -> bool {
    (0x20..=0x7e).contains(&byte)
}

fn display_width(text: &str) -> usize {
    if text.bytes().all(is_printable_ascii) {
        text.len()
    } else {
        text.width()
    }
}

/// Appends byte ranges of one logical line's display rows (shifted by
/// `line_start`) into `out`, breaking after spaces when possible and mid-word
/// only when a word cannot fit on a row of its own.
fn push_segments(line: &str, width: usize, line_start: usize, out: &mut Vec<(usize, usize)>) {
    if line.bytes().all(is_printable_ascii) {
        if line.len() <= width {
            out.push((line_start, line_start + line.len()));
            return;
        }
        let bytes = line.as_bytes();
        let mut start = 0;
        let mut used = 0;
        let mut last_break = None;
        for (index, &byte) in bytes.iter().enumerate() {
            if used + 1 > width {
                let cut = last_break.filter(|cut| *cut > start).unwrap_or(index);
                if cut > start {
                    out.push((line_start + start, line_start + cut));
                    start = cut;
                    used = index - start;
                } else {
                    used = 0;
                }
                last_break = None;
            }
            used += 1;
            if byte == b' ' {
                last_break = Some(index + 1);
            }
        }
        out.push((line_start + start, line_start + line.len()));
        return;
    }

    let mut start = 0;
    let mut used = 0;
    let mut last_break = None;
    for (index, character) in line.char_indices() {
        let advance = line[index..index + character.len_utf8()].width();
        if used + advance > width {
            let cut = last_break.filter(|cut| *cut > start).unwrap_or(index);
            if cut > start {
                out.push((line_start + start, line_start + cut));
                start = cut;
                used = line[start..index].width();
            } else {
                // One character wider than the whole row: let it stand alone.
                used = 0;
            }
            last_break = None;
        }
        used += advance;
        if character == ' ' {
            last_break = Some(index + character.len_utf8());
        }
    }
    out.push((line_start + start, line_start + line.len()));
}

#[cfg(test)]
fn segments(line: &str, width: usize) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    push_segments(line, width, 0, &mut out);
    out
}

fn is_word(character: char) -> bool {
    character.is_alphanumeric() || character == '_'
}

/// Byte offset of the `column`-th character, clamped to the end of `line`.
fn char_offset(line: &str, column: usize) -> usize {
    line.char_indices()
        .nth(column)
        .map_or(line.len(), |(index, _)| index)
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::disallowed_methods,
    clippy::disallowed_macros
)]
mod tests {
    use super::Editor;

    fn editor(text: &str) -> Editor {
        let mut editor = Editor::default();
        editor.insert_str(text);
        editor
    }

    #[test]
    fn deletes_the_word_before_the_cursor() {
        let mut editor = editor("cargo test --all");
        editor.delete_word_back();
        assert_eq!(editor.text(), "cargo test --");
    }

    #[test]
    fn deletes_to_the_start_of_the_current_line_only() {
        let mut editor = editor("first\nsecond");
        editor.delete_to_line_start();
        assert_eq!(editor.text(), "first\n");
    }

    #[test]
    fn deleting_to_line_start_can_continue_through_previous_lines() {
        let mut editor = editor("café\n\nsecond");
        for expected in ["café\n\n", "café\n", "café", "", ""] {
            editor.delete_to_line_start();
            assert_eq!(editor.text(), expected);
            assert_eq!(editor.cursor(), expected.len());
        }
    }

    #[test]
    fn deleting_at_line_start_preserves_text_after_the_cursor() {
        let mut editor = editor("café\nsecond");
        editor.move_line_start();
        editor.delete_to_line_start();
        assert_eq!(editor.text(), "cafésecond");
        assert_eq!(editor.cursor(), "café".len());
        editor.delete_to_line_start();
        assert_eq!(editor.text(), "second");
        assert_eq!(editor.cursor(), 0);
    }

    #[test]
    fn keeps_the_column_when_moving_between_lines() {
        let mut editor = editor("abcdef\nxy\nlonger");
        assert!(editor.move_row_up(40));
        assert!(editor.move_row_up(40));
        assert_eq!(editor.wrapped(40).1, (0, 2));
        assert!(editor.move_row_down(40));
        assert_eq!(editor.wrapped(40).1, (1, 2));
    }

    #[test]
    fn moves_between_wrapped_rows_before_reaching_history() {
        let mut editor = editor("one two three four");
        assert!(editor.move_row_up(8));
        assert_eq!(editor.wrapped(8).1, (1, 4));
        assert!(editor.move_row_up(8));
        assert!(!editor.move_row_up(8));
    }

    #[test]
    fn normalises_pasted_text() {
        let editor = editor("one\r\ntwo\rthree\tfour\u{7}");
        assert_eq!(editor.text(), "one\ntwo\nthree    four");
    }

    #[test]
    fn browses_history_and_restores_the_parked_draft() {
        let mut editor = editor("build it");
        editor.submit();
        editor.insert_str("draft");
        editor.history_prev();
        assert_eq!(editor.text(), "build it");
        editor.history_next();
        assert_eq!(editor.text(), "draft");
    }

    #[test]
    fn soft_wraps_the_prompt_and_follows_the_cursor() {
        let mut editor = editor("hello world again");
        let (rows, cursor) = editor.wrapped(8);
        assert_eq!(rows, ["hello ", "world ", "again"]);
        assert_eq!(cursor, (2, 5));
        editor.move_line_start();
        assert_eq!(editor.wrapped(8).1, (0, 0));
    }

    #[test]
    fn puts_the_cursor_on_the_next_row_at_a_soft_break() {
        let mut editor = editor("hello world");
        for _ in 0..5 {
            editor.move_left();
        }
        assert_eq!(editor.wrapped(8).1, (1, 0));
    }

    #[test]
    fn wraps_words_wider_than_the_row() {
        let editor = editor("supercalifragilistic");
        assert_eq!(editor.wrapped(6).0, ["superc", "alifra", "gilist", "ic"]);
    }

    #[test]
    fn counts_wrapped_rows_for_the_prompt_box() {
        let editor = editor("one two three four five");
        assert_eq!(editor.display_rows(10), 3);
        assert_eq!(editor.display_rows(80), 1);
    }

    #[test]
    fn locates_an_offset_across_wrapped_unicode_rows() {
        let editor = editor("ok\n界e\u{301} @src");
        let offset = editor.text().find('@').unwrap();
        assert_eq!(editor.display_position(offset, 20), Some((1, 4)));
        assert_eq!(editor.display_position(offset, 4), Some((2, 0)));
    }

    #[test]
    fn display_position_rejects_invalid_byte_offsets() {
        let editor = editor("界");
        assert_eq!(editor.display_position(1, 4), None);
        assert_eq!(editor.display_position(2, 4), None);
        assert_eq!(editor.display_position(4, 4), None);
        assert_eq!(editor.display_position(usize::MAX, 4), None);
        assert_eq!(editor.display_position(0, 4), Some((0, 0)));
        assert_eq!(editor.display_position(3, 4), Some((0, 2)));
        assert_eq!(editor.display_position(3, 2), Some((1, 0)));
    }

    #[test]
    fn display_position_accepts_empty_prompt_and_zero_width() {
        assert_eq!(editor("").display_position(0, 0), Some((0, 0)));
        assert_eq!(editor("a").display_position(1, 0), Some((1, 0)));
    }

    #[test]
    fn opens_a_fresh_row_when_the_cursor_fills_the_last_one() {
        let editor = editor("abcd");
        assert_eq!(
            editor.wrapped(4),
            (vec!["abcd".into(), String::new()], (1, 0))
        );
    }

    #[test]
    fn moves_across_multibyte_characters() {
        let mut editor = editor("héllo");
        editor.move_line_start();
        editor.move_right();
        editor.delete_forward();
        assert_eq!(editor.text(), "hllo");
    }

    #[test]
    fn replaces_a_multibyte_range_and_moves_the_cursor() {
        let mut editor = editor("pick @caf\u{e9} now");
        assert!(editor.replace_range(5..11, "@src/caf\u{e9}.rs"));
        assert_eq!(editor.text(), "pick @src/caf\u{e9}.rs now");
        assert_eq!(editor.cursor(), 18);
    }

    #[test]
    fn rejects_invalid_replacement_boundaries() {
        let mut editor = editor("caf\u{e9}");
        assert!(!editor.replace_range(0..4, "x"));
        assert_eq!(editor.text(), "caf\u{e9}");
        assert_eq!(editor.cursor(), 5);
    }

    #[test]
    fn replaces_the_command_token_and_preserves_following_text() {
        let mut editor = editor("/mødel trailing text");
        assert!(editor.replace_command_token("/model"));
        assert_eq!(editor.text(), "/model trailing text");
        assert_eq!(editor.cursor(), 6);
        editor.insert_char('!');
        assert_eq!(editor.text(), "/model! trailing text");
    }

    #[test]
    fn refuses_to_replace_a_non_command_prompt() {
        let mut editor = editor("hello");
        assert!(!editor.replace_command_token("/model"));
        assert_eq!(editor.text(), "hello");
    }

    #[test]
    fn segments_match_string_width_for_tabs() {
        use unicode_width::UnicodeWidthStr;
        let line = "a\tb";
        let rows = super::segments(line, 2);
        assert!(
            rows.iter()
                .all(|&(start, end)| line[start..end].width() <= 2)
        );
    }

    #[test]
    fn ascii_fast_path_wrapping_matches_multiline_and_narrow_widths() {
        let mut ed = Editor::default();
        ed.insert_str("  alpha   superlongtoken beta\nshort\n");
        for width in [1, 3, 7, 12, 80] {
            let (ranges, cursor) = ed.row_ranges_with_cursor(width);
            assert!(!ranges.is_empty());
            assert!(cursor.0 < ranges.len());
            let mut joined = String::new();
            let mut prev_end = 0;
            for &(start, end) in &ranges {
                assert!(start <= end);
                assert!(end <= ed.text().len());
                assert!(end - start <= width);
                if start > prev_end {
                    assert_eq!(&ed.text()[prev_end..start], "\n");
                    joined.push('\n');
                }
                joined.push_str(&ed.text()[start..end]);
                prev_end = end;
            }
            assert_eq!(joined, ed.text(), "mismatch at width {width}");
        }
    }
}
