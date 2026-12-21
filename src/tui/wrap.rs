//! Word wrapping that keeps styles and hangs continuations under their gutter.
//!
//! The transcript scrolls by line, so the client needs to know exactly how
//! many display lines it has. Wrapping here rather than inside `Paragraph`
//! makes the count exact and lets a wrapped bullet or tool row line up under
//! its own indent instead of resetting to column zero.

use ratatui::{
    buffer::CellWidth,
    style::Style,
    text::{Line, Span},
};
use unicode_segmentation::UnicodeSegmentation;

#[derive(Clone, Debug)]
pub struct LinkedSpan {
    pub span: Span<'static>,
    pub url: Option<String>,
    /// Complete Markdown image syntax; consumed before word wrapping.
    pub image_end: bool,
}

#[derive(Clone, Debug)]
pub struct LinkedLine {
    pub spans: Vec<LinkedSpan>,
    leading_gutter: Option<bool>,
}

impl LinkedLine {
    pub fn new(spans: Vec<LinkedSpan>) -> Self {
        Self {
            spans,
            leading_gutter: Some(false),
        }
    }

    pub fn plain(line: Line<'static>) -> Self {
        Self {
            spans: line
                .spans
                .into_iter()
                .map(|span| LinkedSpan {
                    span,
                    url: None,
                    image_end: false,
                })
                .collect(),
            leading_gutter: None,
        }
    }

    pub fn with_leading_gutter(mut self) -> Self {
        self.leading_gutter = Some(true);
        self
    }

    /// Continue a split logical line without mistaking its first prose span for
    /// the original gutter. The split's separating whitespace is replaced by
    /// the original content indent, just as at a normal word-wrap boundary.
    pub fn continuation(&self, mut spans: Vec<LinkedSpan>) -> Self {
        if self.leading_gutter == Some(true) {
            for span in &mut spans {
                let content = span.span.content.trim_start().to_string();
                let has_content = !content.is_empty();
                span.span.content = content.into();
                if has_content {
                    break;
                }
            }
            spans.insert(
                0,
                LinkedSpan {
                    span: Span::raw(
                        " ".repeat(hanging_indent_linked(&self.spans, self.leading_gutter)),
                    ),
                    url: None,
                    image_end: false,
                },
            );
        }
        Self {
            spans,
            leading_gutter: self.leading_gutter,
        }
    }

    #[cfg(test)]
    pub fn line(&self) -> Line<'static> {
        Line::from(
            self.spans
                .iter()
                .map(|span| span.span.clone())
                .collect::<Vec<_>>(),
        )
    }

    fn width(&self) -> usize {
        self.spans
            .iter()
            .map(|span| display_width(span.span.content.as_ref()))
            .sum()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkHit {
    pub start: usize,
    pub end: usize,
    pub url: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowLinks(Option<std::sync::Arc<[LinkHit]>>);

impl RowLinks {
    pub fn from_vec(hits: Vec<LinkHit>) -> Self {
        if hits.is_empty() {
            Self(None)
        } else {
            Self(Some(hits.into()))
        }
    }
}

impl std::ops::Deref for RowLinks {
    type Target = [LinkHit];

    fn deref(&self) -> &[LinkHit] {
        self.0.as_deref().unwrap_or(&[])
    }
}

impl AsRef<[LinkHit]> for RowLinks {
    fn as_ref(&self) -> &[LinkHit] {
        self
    }
}

impl From<Vec<LinkHit>> for RowLinks {
    fn from(hits: Vec<LinkHit>) -> Self {
        Self::from_vec(hits)
    }
}

impl<'a> IntoIterator for &'a RowLinks {
    type Item = &'a LinkHit;
    type IntoIter = std::slice::Iter<'a, LinkHit>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub type WrappedLinkedRow<T> = (Line<'static>, T, RowLinks, String);

/// Wraps lines whose spans carry exact link identity, retaining that identity
/// in the hit ranges for every display row produced. The final tuple field is
/// source whitespace removed before that row, so copy can restore word wraps
/// without inserting spaces into hard-wrapped tokens.
pub fn wrap_linked_tagged<T: Clone>(
    lines: &[(LinkedLine, T)],
    width: usize,
) -> Vec<WrappedLinkedRow<T>> {
    wrap_linked_tagged_measured(lines, width, 0).0
}

/// Owned counterpart to [`wrap_linked_tagged`] that moves spans and tags
/// directly without cloning when lines fit within `width`.
pub fn wrap_linked_tagged_owned<T: Clone>(
    lines: impl IntoIterator<Item = (LinkedLine, T)>,
    width: usize,
) -> Vec<WrappedLinkedRow<T>> {
    wrap_linked_tagged_owned_measured(lines, width, 0).0
}

/// Returns a `Cow<'static, str>` of `count` ASCII spaces without heap
/// allocation for common indentation, padding, and bar-gap widths.
pub(super) fn spaces(count: usize) -> std::borrow::Cow<'static, str> {
    const SPACES: &str = "                                                                                                                                ";
    if count <= SPACES.len() {
        std::borrow::Cow::Borrowed(&SPACES[..count])
    } else {
        std::borrow::Cow::Owned(" ".repeat(count))
    }
}

/// Owned counterpart to [`wrap_linked_tagged_measured`].
pub fn wrap_linked_tagged_owned_measured<T: Clone>(
    lines: impl IntoIterator<Item = (LinkedLine, T)>,
    width: usize,
    prefix_lines: usize,
) -> (Vec<WrappedLinkedRow<T>>, usize, usize) {
    if width == 0 {
        return (Vec::new(), 0, 0);
    }
    let iter = lines.into_iter();
    let mut wrapped = Vec::with_capacity(iter.size_hint().0);
    let mut max_line_width = 0;
    let mut prefix_max_line_width = 0;
    for (index, (line, tag)) in iter.enumerate() {
        let line_width = line.width();
        max_line_width = max_line_width.max(line_width);
        if index < prefix_lines {
            prefix_max_line_width = prefix_max_line_width.max(line_width);
        }
        if line_width <= width {
            let (line, hits) = linked_flush(line.spans);
            wrapped.push((line, tag, RowLinks::from_vec(hits), String::new()));
            continue;
        }
        let mut pending: Option<(Line<'static>, Vec<LinkHit>, String)> = None;
        wrap_linked_line_with_width(&line, line_width, width, |row, hits, separator| {
            if let Some((prev_line, prev_hits, prev_sep)) = pending.replace((row, hits, separator))
            {
                wrapped.push((
                    prev_line,
                    tag.clone(),
                    RowLinks::from_vec(prev_hits),
                    prev_sep,
                ));
            }
        });
        if let Some((last_line, last_hits, last_sep)) = pending {
            wrapped.push((last_line, tag, RowLinks::from_vec(last_hits), last_sep));
        }
    }
    (wrapped, max_line_width, prefix_max_line_width)
}

/// Wraps `lines` to `width` while returning `(rows, max_line_width, prefix_max_line_width)`
/// from a single display-width measurement pass over each logical line.
pub fn wrap_linked_tagged_measured<T: Clone>(
    lines: &[(LinkedLine, T)],
    width: usize,
    prefix_lines: usize,
) -> (Vec<WrappedLinkedRow<T>>, usize, usize) {
    if width == 0 {
        return (Vec::new(), 0, 0);
    }
    let mut wrapped = Vec::with_capacity(lines.len());
    let mut max_line_width = 0;
    let mut prefix_max_line_width = 0;
    for (index, (line, tag)) in lines.iter().enumerate() {
        let line_width = line.width();
        max_line_width = max_line_width.max(line_width);
        if index < prefix_lines {
            prefix_max_line_width = prefix_max_line_width.max(line_width);
        }
        if line_width <= width {
            let (line, hits) = linked_flush_ref(&line.spans);
            wrapped.push((line, tag.clone(), RowLinks::from_vec(hits), String::new()));
            continue;
        }
        wrap_linked_line_with_width(line, line_width, width, |row, hits, separator| {
            wrapped.push((row, tag.clone(), RowLinks::from_vec(hits), separator));
        });
    }
    (wrapped, max_line_width, prefix_max_line_width)
}

struct WrapState<F> {
    width: usize,
    indent: usize,
    preserve_gutter: bool,
    emitted_rows: usize,
    spans: Vec<LinkedSpan>,
    separator: String,
    used: usize,
    emit: F,
}

impl<F: FnMut(Line<'static>, Vec<LinkHit>, String)> WrapState<F> {
    fn emit_row(&mut self) {
        let before = std::mem::take(&mut self.separator);
        let trailing = trim_linked_and_emit(
            &mut self.emitted_rows,
            &mut self.spans,
            before,
            self.preserve_gutter,
            &mut self.emit,
        );
        self.separator.push_str(&trailing);
    }

    fn push_indent(&mut self) {
        if self.indent > 0 {
            self.spans.push(LinkedSpan {
                span: Span::raw(spaces(self.indent)),
                url: None,
                image_end: false,
            });
            self.used = self.indent;
        }
    }

    fn push_chunk(&mut self, chunk: &str, style: Style, url: Option<&str>, is_gutter: bool) {
        push_linked_chunk(
            &mut self.spans,
            chunk,
            style,
            url,
            is_gutter,
            self.preserve_gutter && self.emitted_rows == 0,
        );
    }

    fn process_chunk(
        &mut self,
        chunk: &str,
        blank: bool,
        style: Style,
        url: Option<&str>,
        is_gutter: bool,
    ) {
        let chunk_width = display_width(chunk);
        if blank && self.spans.is_empty() && self.emitted_rows > 0 {
            self.separator.push_str(chunk);
            return;
        }
        if self.used + chunk_width > self.width && self.used > self.indent {
            self.emit_row();
            self.used = 0;
            if blank {
                self.separator.push_str(chunk);
                return;
            }
            self.push_indent();
        }
        if self.spans.is_empty() && self.emitted_rows > 0 && !blank {
            self.push_indent();
        }
        if self.used + chunk_width <= self.width {
            self.used += chunk_width;
            self.push_chunk(chunk, style, url, is_gutter);
            return;
        }
        let mut run = String::new();
        for grapheme in chunk.graphemes(true) {
            let grapheme_width = display_width(grapheme);
            if self.used + grapheme_width > self.width
                && (!run.is_empty() || !self.spans.is_empty())
            {
                if !run.is_empty() {
                    let piece = std::mem::take(&mut run);
                    push_linked_owned(
                        &mut self.spans,
                        piece,
                        style,
                        url,
                        is_gutter,
                        self.preserve_gutter && self.emitted_rows == 0,
                    );
                }
                self.emit_row();
                self.used = 0;
                self.push_indent();
            }
            self.used += grapheme_width;
            run.push_str(grapheme);
        }
        if !run.is_empty() {
            push_linked_owned(
                &mut self.spans,
                run,
                style,
                url,
                is_gutter,
                self.preserve_gutter && self.emitted_rows == 0,
            );
        }
    }

    fn process_ascii_span(&mut self, text: &str, style: Style, url: Option<&str>) {
        // Every byte is 1-column wide, whitespace is strictly `b' '`, and
        // adjacent slices always coalesce. Accumulate contiguous chunks
        // that fit on the current row and flush once per wrap or span end.
        let bytes = text.as_bytes();
        let mut pos = 0;
        let mut run: Option<(usize, usize)> = None;
        while pos < bytes.len() {
            let blank = bytes[pos] == b' ';
            let chunk_start = pos;
            pos += 1;
            while pos < bytes.len() && (bytes[pos] == b' ') == blank {
                pos += 1;
            }
            let chunk_len = pos - chunk_start;
            if blank && run.is_none() && self.spans.is_empty() && self.emitted_rows > 0 {
                self.separator.push_str(&text[chunk_start..pos]);
                continue;
            }
            if self.used + chunk_len > self.width && self.used > self.indent {
                if let Some((rs, re)) = run.take() {
                    self.push_chunk(&text[rs..re], style, url, false);
                }
                self.emit_row();
                self.used = 0;
                if blank {
                    self.separator.push_str(&text[chunk_start..pos]);
                    continue;
                }
                self.push_indent();
            }
            if run.is_none() && self.spans.is_empty() && self.emitted_rows > 0 && !blank {
                self.push_indent();
            }
            if self.used + chunk_len <= self.width {
                self.used += chunk_len;
                match &mut run {
                    Some((_, end)) => *end = pos,
                    None => run = Some((chunk_start, pos)),
                }
                continue;
            }
            if let Some((rs, re)) = run.take() {
                self.push_chunk(&text[rs..re], style, url, false);
            }
            let mut offset = chunk_start;
            while offset < pos {
                let avail = self.width.saturating_sub(self.used);
                if avail == 0 && !self.spans.is_empty() {
                    self.emit_row();
                    self.used = 0;
                    self.push_indent();
                    continue;
                }
                let take = avail.max(1).min(pos - offset);
                self.push_chunk(&text[offset..offset + take], style, url, false);
                self.used += take;
                offset += take;
                if offset < pos {
                    self.emit_row();
                    self.used = 0;
                    self.push_indent();
                }
            }
        }
        if let Some((rs, re)) = run {
            self.push_chunk(&text[rs..re], style, url, false);
        }
    }

    fn finish(mut self) {
        if !self.spans.is_empty() {
            let separator = std::mem::take(&mut self.separator);
            trim_linked_and_emit(
                &mut self.emitted_rows,
                &mut self.spans,
                separator,
                self.preserve_gutter,
                &mut self.emit,
            );
        }
    }
}

/// Takes the pending spans as a line, without the trailing space that the
/// wrap point left behind.
fn wrap_linked_line_with_width(
    line: &LinkedLine,
    line_width: usize,
    width: usize,
    mut emit: impl FnMut(Line<'static>, Vec<LinkHit>, String),
) {
    if line_width <= width {
        let (row, hits) = linked_flush_ref(&line.spans);
        emit(row, hits, String::new());
        return;
    }
    let indent = hanging_indent_linked(&line.spans, line.leading_gutter).min(width / 2);
    let preserve_gutter = line.leading_gutter == Some(true);
    let mut state = WrapState {
        width,
        indent,
        preserve_gutter,
        emitted_rows: 0,
        spans: Vec::new(),
        separator: String::new(),
        used: 0,
        emit,
    };

    for (index, linked) in line.spans.iter().enumerate() {
        let style = linked.span.style;
        let url = linked.url.as_deref();
        let text = linked.span.content.as_ref();
        if index == 0 && preserve_gutter {
            state.process_chunk(text, text.trim().is_empty(), style, url, true);
            continue;
        }
        if text.bytes().all(is_printable_ascii) {
            state.process_ascii_span(text, style, url);
            continue;
        }
        for_each_str_chunk(text, |chunk, blank| {
            state.process_chunk(chunk, blank, style, url, false);
        });
    }
    state.finish();
}

fn is_printable_ascii(byte: u8) -> bool {
    (0x20..=0x7e).contains(&byte)
}

fn can_coalesce_boundary(left: &str, right: &str) -> bool {
    left.as_bytes()
        .last()
        .copied()
        .is_some_and(is_printable_ascii)
        && right
            .as_bytes()
            .first()
            .copied()
            .is_some_and(is_printable_ascii)
}

fn display_width(text: &str) -> usize {
    if text.bytes().all(is_printable_ascii) {
        text.len()
    } else {
        UnicodeSegmentation::graphemes(text, true)
            .filter(|symbol| !symbol.contains(char::is_control))
            .map(|symbol| usize::from(symbol.cell_width()))
            .sum()
    }
}

fn push_linked_chunk(
    spans: &mut Vec<LinkedSpan>,
    chunk: &str,
    style: Style,
    url: Option<&str>,
    is_gutter: bool,
    keep_first_gutter: bool,
) {
    let block_coalesce = is_gutter || (keep_first_gutter && spans.len() == 1);
    if !block_coalesce
        && let Some(last) = spans.last_mut()
        && last.span.style == style
        && last.url.as_deref() == url
        && !last.image_end
        && can_coalesce_boundary(last.span.content.as_ref(), chunk)
    {
        last.span.content.to_mut().push_str(chunk);
    } else {
        spans.push(LinkedSpan {
            span: Span::styled(chunk.to_owned(), style),
            url: url.map(str::to_owned),
            image_end: false,
        });
    }
}

fn push_linked_owned(
    spans: &mut Vec<LinkedSpan>,
    chunk: String,
    style: Style,
    url: Option<&str>,
    is_gutter: bool,
    keep_first_gutter: bool,
) {
    let block_coalesce = is_gutter || (keep_first_gutter && spans.len() == 1);
    if !block_coalesce
        && let Some(last) = spans.last_mut()
        && last.span.style == style
        && last.url.as_deref() == url
        && !last.image_end
        && can_coalesce_boundary(last.span.content.as_ref(), &chunk)
    {
        last.span.content.to_mut().push_str(&chunk);
    } else {
        spans.push(LinkedSpan {
            span: Span::styled(chunk, style),
            url: url.map(str::to_owned),
            image_end: false,
        });
    }
}

fn trim_linked_and_emit(
    emitted_rows: &mut usize,
    spans: &mut Vec<LinkedSpan>,
    separator: String,
    preserve_gutter: bool,
    emit: &mut impl FnMut(Line<'static>, Vec<LinkHit>, String),
) -> String {
    let mut extra_trailing = Vec::new();
    while let Some(span) = spans.pop_if(|span| span.span.content.trim().is_empty()) {
        extra_trailing.push(span.span.content.into_owned());
    }
    let mut trailing = String::new();
    let protect_gutter = preserve_gutter && *emitted_rows == 0 && spans.len() == 1;
    if !protect_gutter && let Some(last) = spans.last_mut() {
        let trimmed_len = last.span.content.trim_end().len();
        if trimmed_len < last.span.content.len() {
            trailing.push_str(&last.span.content[trimmed_len..]);
            last.span.content.to_mut().truncate(trimmed_len);
        }
    }
    for piece in extra_trailing.into_iter().rev() {
        trailing.push_str(&piece);
    }
    let hits = linked_hits(spans);
    let row = Line::from(spans.drain(..).map(|span| span.span).collect::<Vec<_>>());
    *emitted_rows += 1;
    emit(row, hits, separator);
    trailing
}

fn linked_hits(spans: &[LinkedSpan]) -> Vec<LinkHit> {
    if !spans.iter().any(|linked| linked.url.is_some()) {
        return Vec::new();
    }
    let mut hits: Vec<LinkHit> = Vec::new();
    let mut column = 0;
    for linked in spans {
        let span_width = display_width(linked.span.content.as_ref());
        if let Some(url) = &linked.url {
            if let Some(hit) = hits.last_mut()
                && hit.end == column
                && hit.url == *url
            {
                hit.end += span_width;
            } else {
                hits.push(LinkHit {
                    start: column,
                    end: column + span_width,
                    url: url.clone(),
                });
            }
        }
        column += span_width;
    }
    hits
}

fn linked_flush(spans: Vec<LinkedSpan>) -> (Line<'static>, Vec<LinkHit>) {
    let hits = linked_hits(&spans);
    let line = Line::from(spans.into_iter().map(|span| span.span).collect::<Vec<_>>());
    (line, hits)
}

fn linked_flush_ref(spans: &[LinkedSpan]) -> (Line<'static>, Vec<LinkHit>) {
    let hits = linked_hits(spans);
    let line = Line::from(
        spans
            .iter()
            .map(|span| span.span.clone())
            .collect::<Vec<_>>(),
    );
    (line, hits)
}

fn for_each_str_chunk(text: &str, mut f: impl FnMut(&str, bool)) {
    let mut start = 0;
    let mut blank: Option<bool> = None;
    for (index, character) in text.char_indices() {
        let is_blank = character.is_whitespace();
        if let Some(previous) = blank
            && previous != is_blank
        {
            f(&text[start..index], previous);
            start = index;
        }
        blank = Some(is_blank);
    }
    if let Some(previous) = blank {
        f(&text[start..], previous);
    }
}

fn leading_whitespace_width(spans: &[LinkedSpan]) -> usize {
    let mut width = 0;
    for linked in spans {
        let text = linked.span.content.as_ref();
        let trimmed = text.trim_start();
        let ws_len = text.len() - trimmed.len();
        if ws_len > 0 {
            width += display_width(&text[..ws_len]);
        }
        if !trimmed.is_empty() {
            break;
        }
    }
    width
}

/// Continuation indent: the line's own leading whitespace, plus the width of a
/// leading gutter span such as `› ` or `✓ ` so wrapped text stays aligned.
fn hanging_indent_linked(spans: &[LinkedSpan], leading_gutter: Option<bool>) -> usize {
    let leading = leading_whitespace_width(spans);
    let gutter_span = match leading_gutter {
        Some(true) => spans.first(),
        Some(false) => None,
        None => spans.first().filter(|span| {
            span.span.content.ends_with(' ') && display_width(span.span.content.as_ref()) <= 8
        }),
    };
    let Some(gutter_span) = gutter_span else {
        return leading;
    };
    let gutter = display_width(gutter_span.span.content.as_ref());
    let content_indent = if gutter_span.span.content.trim().is_empty() {
        0
    } else {
        leading_whitespace_width(&spans[1..])
    };
    leading.max(gutter + content_indent)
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
    use ratatui::text::{Line, Span};

    use super::{LinkHit, LinkedLine, RowLinks, wrap_linked_tagged};

    fn wrap(lines: &[Line<'static>], width: usize) -> Vec<Line<'static>> {
        let linked = lines
            .iter()
            .cloned()
            .map(|line| {
                let has_gutter = line.spans.len() > 1
                    && line
                        .spans
                        .first()
                        .is_some_and(|span| !span.content.trim().is_empty());
                let line = LinkedLine::plain(line);
                (
                    if has_gutter {
                        line.with_leading_gutter()
                    } else {
                        line
                    },
                    (),
                )
            })
            .collect::<Vec<_>>();
        wrap_linked_tagged(&linked, width)
            .into_iter()
            .map(|(line, (), _, _)| line)
            .collect()
    }

    fn text(lines: &[Line<'static>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn breaks_on_word_boundaries() {
        let lines = wrap(&[Line::from("one two three four")], 9);
        assert_eq!(text(&lines), ["one two", "three", "four"]);
    }

    #[test]
    fn hangs_continuations_under_the_gutter() {
        let line = Line::from(vec![Span::raw("› "), Span::raw("alpha beta gamma")]);
        assert_eq!(text(&wrap(&[line], 10)), ["› alpha", "  beta", "  gamma"]);
    }

    #[test]
    fn preserves_content_indent_after_a_visible_gutter() {
        let line = Line::from(vec![Span::raw("│ "), Span::raw("  alpha beta")]);
        assert_eq!(
            text(&wrap(std::slice::from_ref(&line), 10)),
            ["│   alpha", "    beta"]
        );

        let linked = wrap_linked_tagged(&[(LinkedLine::plain(line).with_leading_gutter(), ())], 10);
        let linked_lines = linked
            .into_iter()
            .map(|(line, (), _, _)| line)
            .collect::<Vec<_>>();
        assert_eq!(text(&linked_lines), ["│   alpha", "    beta"]);
    }

    #[test]
    fn fills_the_first_row_before_splitting_an_oversized_first_token() {
        let line = Line::from(vec![Span::raw("│ "), Span::raw("  abcdefghijk")]);
        assert_eq!(
            text(&wrap(std::slice::from_ref(&line), 10)),
            ["│   abcdef", "    ghijk"]
        );

        let linked = wrap_linked_tagged(&[(LinkedLine::plain(line).with_leading_gutter(), ())], 10);
        let linked_lines = linked
            .into_iter()
            .map(|(line, (), _, _)| line)
            .collect::<Vec<_>>();
        assert_eq!(text(&linked_lines), ["│   abcdef", "    ghijk"]);
    }

    #[test]
    fn preserves_a_leading_margin_when_the_line_wraps() {
        let line = Line::from(vec![Span::raw("  "), Span::raw("alpha beta gamma")]);
        assert_eq!(
            text(&wrap(std::slice::from_ref(&line), 10)),
            ["  alpha", "  beta", "  gamma"]
        );

        let linked = wrap_linked_tagged(&[(LinkedLine::plain(line), ())], 10);
        let linked_lines = linked
            .into_iter()
            .map(|(line, (), _, _)| line)
            .collect::<Vec<_>>();
        assert_eq!(text(&linked_lines), ["  alpha", "  beta", "  gamma"]);
    }

    #[test]
    fn restores_the_margin_when_whitespace_causes_the_wrap() {
        let line = Line::from(vec![Span::raw("› "), Span::raw("alpha beta")]);
        assert_eq!(text(&wrap(&[line], 7)), ["› alpha", "  beta"]);
    }

    #[test]
    fn splits_tokens_wider_than_the_line() {
        assert_eq!(
            text(&wrap(&[Line::from("abcdefghij")], 4)),
            ["abcd", "efgh", "ij"]
        );
    }

    #[test]
    fn leaves_short_lines_alone() {
        let lines = wrap(&[Line::from("short")], 40);
        assert_eq!(lines.len(), 1);
    }

    #[test]
    fn hard_wrapping_measures_grapheme_clusters_matching_emitted_spans() {
        let line = LinkedLine::new(vec![super::LinkedSpan {
            span: Span::raw("aaaaaa❤️"),
            url: Some("https://example.com".into()),
            image_end: false,
        }]);
        let rows = wrap_linked_tagged(&[(line, ())], 7);
        let texts: Vec<String> = rows
            .iter()
            .map(|(line, (), _, _)| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect::<String>()
            })
            .collect();
        assert_eq!(texts, ["aaaaaa", "❤️"]);
        for (line, (), links, _) in &rows {
            assert!(line.width() <= 7);
            for link in links {
                assert!(link.end <= 7);
            }
        }
    }

    #[test]
    fn coalesces_adjacent_uniform_spans_and_preserves_copy_separators() {
        let line = LinkedLine::plain(Line::from("alpha beta gamma delta epsilon"));
        let rows = wrap_linked_tagged(&[(line, ())], 12);
        let texts: Vec<String> = rows
            .iter()
            .map(|(line, (), _, _)| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect();
        assert_eq!(texts, ["alpha beta", "gamma delta", "epsilon"]);
        for (line, (), _, _) in &rows {
            assert_eq!(line.spans.len(), 1);
        }
        let separators: Vec<&str> = rows.iter().map(|(_, (), _, sep)| sep.as_str()).collect();
        assert_eq!(separators, ["", " ", " "]);
    }

    #[test]
    fn display_width_matches_rendered_cell_width_across_ascii_control_and_unicode() {
        use ratatui::buffer::CellWidth;
        use unicode_segmentation::UnicodeSegmentation;
        for byte in 0u8..=0x7f {
            let bytes = [byte];
            let text = std::str::from_utf8(&bytes).unwrap();
            let expected = usize::from(!byte.is_ascii_control());
            assert_eq!(super::display_width(text), expected, "byte={byte:#x}");
        }
        for sample in [
            "",
            "hello world!",
            "café",
            "界",
            "a\u{0301}",
            "❤️",
            "a\tb\nc",
            "\u{ff76}\u{ff9e}",
            "123456789012345\u{ff76}\u{ff9e}\u{ff76}\u{ff9e}界",
        ] {
            let expected: usize = UnicodeSegmentation::graphemes(sample, true)
                .filter(|symbol| !symbol.contains(char::is_control))
                .map(|symbol| usize::from(symbol.cell_width()))
                .sum();
            assert_eq!(super::display_width(sample), expected, "sample={sample:?}");
        }
        assert_eq!(super::display_width("\u{ff76}\u{ff9e}"), 2);
    }

    #[test]
    fn preserves_unicode_span_boundaries_that_would_change_width_when_merged() {
        use unicode_width::UnicodeWidthStr;
        let line = LinkedLine::plain(Line::from(vec![
            Span::raw("\u{2764}"),
            Span::raw("\u{fe0f}"),
            Span::raw(" abcd tail"),
        ]));
        let rows = wrap_linked_tagged(&[(line, ())], 6);
        let first_width: usize = rows[0]
            .0
            .spans
            .iter()
            .map(|span| UnicodeWidthStr::width(span.content.as_ref()))
            .sum();
        assert_eq!(first_width, 6);
        assert!(rows[0].0.spans.len() >= 2);
        let joined_first: String = rows[0]
            .0
            .spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect();
        assert_eq!(joined_first, "\u{2764}\u{fe0f} abcd");
    }

    #[test]
    fn owned_wrapping_matches_borrowed_wrapping_across_unwrapped_wrapped_and_linked_lines() {
        use super::{LinkedSpan, wrap_linked_tagged_measured, wrap_linked_tagged_owned_measured};
        let input = vec![
            (
                LinkedLine::plain(Line::from("short unwrapped line")),
                "tag-0".to_string(),
            ),
            (
                LinkedLine::new(vec![
                    LinkedSpan {
                        span: Span::raw("prefix "),
                        url: None,
                        image_end: false,
                    },
                    LinkedSpan {
                        span: Span::raw("click"),
                        url: Some("https://example.com".into()),
                        image_end: false,
                    },
                    LinkedSpan {
                        span: Span::raw(" here"),
                        url: Some("https://example.com".into()),
                        image_end: false,
                    },
                ]),
                "tag-1".to_string(),
            ),
            (
                LinkedLine::plain(Line::from(
                    "• bullet with enough prose to wrap across lines",
                ))
                .with_leading_gutter(),
                "tag-2".to_string(),
            ),
            (
                LinkedLine::plain(Line::from("café 界 wide unicode line that wraps")),
                "tag-3".to_string(),
            ),
        ];
        for width in [0, 8, 18, 80] {
            let borrowed = wrap_linked_tagged_measured(&input, width, 2);
            let owned = wrap_linked_tagged_owned_measured(input.clone(), width, 2);
            assert_eq!(borrowed, owned, "mismatch at width {width}");
        }
    }

    #[test]
    fn ascii_fast_path_preserves_multi_space_separators_and_oversized_tokens() {
        let line = LinkedLine::plain(Line::from(vec![
            Span::raw("• "),
            Span::raw("  alpha   superlongtoken  beta"),
        ]))
        .with_leading_gutter();
        for width in [1, 4, 7, 10, 14] {
            let indent = " ".repeat(4usize.min(width / 2));
            let rows = wrap_linked_tagged(&[(line.clone(), ())], width);
            let mut rebuilt = String::new();
            for (index, (row, (), _, sep)) in rows.iter().enumerate() {
                assert!(row.width() <= width.max(2), "row overflow at width {width}");
                let text: String = row.spans.iter().map(|s| s.content.as_ref()).collect();
                if index > 0 {
                    rebuilt.push_str(sep);
                    let trimmed = text
                        .strip_prefix(&indent)
                        .expect("continuation row keeps hanging indent");
                    rebuilt.push_str(trimmed);
                } else {
                    rebuilt.push_str(&text);
                }
            }
            assert_eq!(
                rebuilt, "•   alpha   superlongtoken  beta",
                "round-trip mismatch at width {width}"
            );
        }
    }

    #[test]
    fn row_links_shares_storage_on_clone_and_avoids_allocation_when_empty() {
        let empty = RowLinks::from_vec(Vec::new());
        assert!(empty.is_empty());
        assert_eq!(empty, RowLinks::default());

        let populated = RowLinks::from_vec(vec![LinkHit {
            start: 1,
            end: 5,
            url: "https://example.com".into(),
        }]);
        let cloned = populated.clone();
        assert_eq!(populated, cloned);
        assert!(std::ptr::eq(populated.as_ptr(), cloned.as_ptr()));
    }
}
