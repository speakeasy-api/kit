//! Scope-based code colors: terminal palette only, never a bundled RGB theme.

use std::{borrow::Cow, collections::HashMap, sync::OnceLock};

use ratatui::{style::Style, text::Span};
use syntect::parsing::{ParseState, Scope, ScopeStack, SyntaxReference, SyntaxSet};

use super::super::theme;

// Bound input to the regex parser, not display/copy content. Once a line cannot
// be parsed, abandon that fence: resuming would use an invalid multiline state.
pub(super) const DOCUMENT_BUDGET: usize = 128 * 1024;
const LINE_LIMIT: usize = 4096;

fn syntaxes() -> &'static SyntaxSet {
    static SYNTAXES: OnceLock<SyntaxSet> = OnceLock::new();
    SYNTAXES.get_or_init(two_face::syntax::extra_newlines)
}

/// O(1) lowercase token -> syntax index matching `SyntaxSet::find_syntax_by_token`
/// precedence (extension matches override name matches, later syntaxes override
/// earlier ones) plus the explicit TypeScript/TSX aliases.
fn syntax_index() -> &'static HashMap<String, &'static SyntaxReference> {
    static INDEX: OnceLock<HashMap<String, &'static SyntaxReference>> = OnceLock::new();
    INDEX.get_or_init(|| {
        let set = syntaxes();
        let mut map = HashMap::with_capacity(set.syntaxes().len() * 3);
        for syntax in set.syntaxes() {
            map.insert(syntax.name.to_ascii_lowercase(), syntax);
        }
        for syntax in set.syntaxes() {
            for extension in &syntax.file_extensions {
                map.insert(extension.to_ascii_lowercase(), syntax);
            }
        }
        if let Some(ts) = set.find_syntax_by_name("TypeScript") {
            map.insert("ts".to_owned(), ts);
            map.insert("typescript".to_owned(), ts);
        }
        if let Some(tsx) = set.find_syntax_by_extension("tsx") {
            map.insert("tsx".to_owned(), tsx);
        }
        map
    })
}

pub(super) struct CodeSyntax {
    parser: Option<ParseState>,
    scopes: ScopeStack,
    // Reused across lines to feed syntect's newline-aware grammar without
    // allocating a `format!("{raw}\n")` String for every code line.
    scratch: String,
}

impl Clone for CodeSyntax {
    fn clone(&self) -> Self {
        Self {
            parser: self.parser.clone(),
            scopes: self.scopes.clone(),
            scratch: String::new(),
        }
    }
}

impl CodeSyntax {
    pub(super) fn plain() -> Self {
        Self {
            parser: None,
            scopes: ScopeStack::new(),
            scratch: String::new(),
        }
    }

    pub(super) fn new(info: &str) -> Self {
        let raw = info.split_whitespace().next().unwrap_or("");
        if raw.is_empty() {
            return Self::plain();
        }
        let token = if raw.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(raw.to_ascii_lowercase())
        } else {
            Cow::Borrowed(raw)
        };
        if matches!(token.as_ref(), "text" | "txt" | "plain" | "plaintext") {
            return Self::plain();
        }
        let syntax = syntax_index().get(token.as_ref()).copied();
        Self {
            parser: syntax.map(ParseState::new),
            scopes: ScopeStack::new(),
            scratch: String::new(),
        }
    }

    pub(super) fn line(&mut self, raw: &str, budget: &mut usize) -> Vec<Span<'static>> {
        let plain = || vec![Span::styled(expand_tabs(raw).into_owned(), theme::code())];
        if raw.len() > LINE_LIMIT || raw.len() + 1 > *budget {
            self.parser = None;
        }
        let Some(parser) = self.parser.as_mut() else {
            return plain();
        };
        *budget -= raw.len() + 1;
        // The newline-aware grammar must see line endings, including the current
        // unterminated streaming line. Its synthetic newline is never displayed.
        self.scratch.clear();
        self.scratch.reserve(raw.len() + 1);
        self.scratch.push_str(raw);
        self.scratch.push('\n');
        let Ok(operations) = parser.parse_line(&self.scratch, syntaxes()) else {
            self.parser = None;
            return plain();
        };
        let mut spans = Vec::new();
        let mut start = 0;
        for (offset, operation) in operations {
            let end = offset.min(raw.len());
            if end > start {
                push_span(&mut spans, &raw[start..end], scope_style(&self.scopes));
            }
            if self.scopes.apply(&operation).is_err() {
                self.parser = None;
                return plain();
            }
            start = end;
        }
        if start < raw.len() {
            push_span(&mut spans, &raw[start..], scope_style(&self.scopes));
        }
        if spans.is_empty() { plain() } else { spans }
    }
}

fn expand_tabs(text: &str) -> std::borrow::Cow<'_, str> {
    let Some(first_tab) = text.find('\t') else {
        return std::borrow::Cow::Borrowed(text);
    };
    let mut expanded = String::with_capacity(text.len() + 3);
    expanded.push_str(&text[..first_tab]);
    for ch in text[first_tab..].chars() {
        if ch == '\t' {
            expanded.push_str("    ");
        } else {
            expanded.push(ch);
        }
    }
    std::borrow::Cow::Owned(expanded)
}

fn push_span(spans: &mut Vec<Span<'static>>, text: &str, style: Style) {
    let expanded = expand_tabs(text);
    if let Some(last) = spans.last_mut()
        && last.style == style
    {
        last.content.to_mut().push_str(&expanded);
    } else {
        spans.push(Span::styled(expanded.into_owned(), style));
    }
}

fn scope_style(stack: &ScopeStack) -> Style {
    static STYLES: OnceLock<Vec<(Scope, Style)>> = OnceLock::new();
    let styles = STYLES.get_or_init(|| {
        [
            ("comment", theme::dim()),
            ("string", theme::code().fg(theme::success_color())),
            ("constant", theme::code().fg(theme::warn_color())),
            ("keyword", theme::bold(theme::accent_color())),
            ("storage", theme::bold(theme::accent_color())),
            ("entity.name.function", theme::accent()),
            ("entity.name.type", theme::code().fg(theme::user_color())),
            ("support", theme::code().fg(theme::user_color())),
            ("variable.language", theme::accent()),
            ("invalid", theme::code().fg(theme::error_color())),
        ]
        .into_iter()
        .filter_map(|(name, style)| Scope::new(name).ok().map(|scope| (scope, style)))
        .collect()
    });
    stack
        .as_slice()
        .iter()
        .rev()
        .find_map(|scope| {
            styles
                .iter()
                .find(|(prefix, _)| prefix.is_prefix_of(*scope))
                .map(|(_, style)| *style)
        })
        .unwrap_or_else(theme::code)
}

#[cfg(test)]
#[allow(clippy::disallowed_macros)]
mod tests {
    use super::*;

    #[test]
    fn exhausted_budget_preserves_text_and_disables_current_fence() {
        let mut syntax = CodeSyntax::new("ts");
        let mut budget = "/*\n".len();
        let comment = syntax.line("/*", &mut budget);
        assert!(comment.iter().all(|span| span.style == theme::dim()));
        let fallback = syntax.line("*/ const 界 = 1;", &mut budget);
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].content, "*/ const 界 = 1;");
        assert_eq!(fallback[0].style, theme::code());
        // Even replenishing a caller's budget cannot resume a skipped state.
        let mut replenished = DOCUMENT_BUDGET;
        let later = syntax.line("const plain = 2;", &mut replenished);
        assert!(later.iter().all(|span| span.style == theme::code()));
    }

    #[test]
    fn syntax_index_matches_syntect_token_lookup_precedence() {
        let set = syntaxes();
        let index = syntax_index();
        let reference = |raw: &str| {
            let token = raw.to_ascii_lowercase();
            match token.as_str() {
                "ts" | "typescript" => set.find_syntax_by_name("TypeScript"),
                "tsx" => set.find_syntax_by_extension("tsx"),
                _ => set.find_syntax_by_token(&token),
            }
        };
        for syntax in set.syntaxes() {
            for candidate in std::iter::once(syntax.name.as_str())
                .chain(syntax.file_extensions.iter().map(String::as_str))
            {
                let key = candidate.to_ascii_lowercase();
                assert_eq!(
                    index.get(key.as_str()).map(|s| s.name.as_str()),
                    reference(candidate).map(|s| s.name.as_str()),
                    "mismatch for token {candidate:?}"
                );
            }
        }
        for plain in [
            "",
            "   ",
            "text",
            "TXT",
            "plain",
            "PlainText",
            "unknown_xyz",
        ] {
            assert!(
                CodeSyntax::new(plain).parser.is_none(),
                "expected plain for {plain:?}"
            );
        }
        assert!(CodeSyntax::new("RUST extra").parser.is_some());
    }
}
