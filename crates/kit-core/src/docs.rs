//! Deterministic full-text search over the documentation bundled with this Kit build.
//!
//! The index accepts an arbitrary document slice so the same search layer can
//! back a future `kit docs` command and focused tests.

use std::{cmp::Reverse, collections::HashMap, fmt, sync::OnceLock};

use serde::Serialize;

const MAX_QUERY_CHARS: usize = 512;
const MAX_MATCHES: usize = 5;
const MAX_MATCH_CHARS: usize = 1_800;
const MAX_TOTAL_CHARS: usize = 7_000;
const MAX_METADATA_CHARS: usize = 256;

const BUNDLED_DOCUMENTS: &[(&str, &str)] = include!(concat!(env!("OUT_DIR"), "/bundled_docs.rs"));

#[derive(Clone, Copy, Debug)]
pub struct Document<'a> {
    pub path: &'a str,
    pub content: &'a str,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct SearchResponse {
    pub query: String,
    pub version: &'static str,
    pub matches: Vec<SearchMatch>,
    pub truncated: bool,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct SearchMatch {
    pub path: String,
    pub title: String,
    pub section: String,
    pub score: usize,
    pub content: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SearchError {
    EmptyQuery,
    QueryTooLong,
}

impl fmt::Display for SearchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EmptyQuery => "query must contain non-whitespace text",
            Self::QueryTooLong => "query must be at most 512 characters",
        })
    }
}

#[derive(Debug)]
struct Chunk<'a> {
    path: &'a str,
    title: String,
    title_lower: String,
    section: String,
    section_lower: String,
    content: String,
    content_lower: String,
    ordinal: usize,
}

#[derive(Debug)]
struct Scored<'a> {
    chunk: &'a Chunk<'a>,
    score: usize,
}

pub struct SearchIndex<'a> {
    chunks: Vec<Chunk<'a>>,
    trigrams: HashMap<[u8; 3], Vec<u32>>,
}

fn index_trigrams(trigrams: &mut HashMap<[u8; 3], Vec<u32>>, text: &str, chunk_idx: u32) {
    for window in text.as_bytes().windows(3) {
        let key = [window[0], window[1], window[2]];
        let list = trigrams.entry(key).or_default();
        if list.last() != Some(&chunk_idx) {
            list.push(chunk_idx);
        }
    }
}

impl<'a> SearchIndex<'a> {
    pub fn new(documents: &[Document<'a>]) -> Self {
        let chunks: Vec<Chunk<'a>> = documents
            .iter()
            .flat_map(|document| chunks(document))
            .collect();
        let mut trigrams: HashMap<[u8; 3], Vec<u32>> = HashMap::new();
        for (idx, chunk) in chunks.iter().enumerate() {
            let chunk_idx = idx as u32;
            index_trigrams(&mut trigrams, &chunk.title_lower, chunk_idx);
            index_trigrams(&mut trigrams, &chunk.section_lower, chunk_idx);
            index_trigrams(&mut trigrams, &chunk.content_lower, chunk_idx);
        }
        for list in trigrams.values_mut() {
            list.shrink_to_fit();
        }
        Self { chunks, trigrams }
    }

    fn rarest_pair(&self, needle: &str) -> (&[u32], Option<&[u32]>) {
        let mut first: Option<([u8; 3], &[u32])> = None;
        let mut second: Option<([u8; 3], &[u32])> = None;
        for window in needle.as_bytes().windows(3) {
            let key = [window[0], window[1], window[2]];
            let Some(list) = self.trigrams.get(&key) else {
                return (&[], None);
            };
            let slice = list.as_slice();
            match first {
                None => first = Some((key, slice)),
                Some((fk, _)) if fk == key => {}
                Some((fk, fs)) if slice.len() < fs.len() => {
                    second = Some((fk, fs));
                    first = Some((key, slice));
                }
                Some(_) => {
                    if second.is_none_or(|(sk, ss)| sk != key && slice.len() < ss.len()) {
                        second = Some((key, slice));
                    }
                }
            }
        }
        match first {
            Some((_, fs)) => (fs, second.map(|(_, ss)| ss)),
            None => (&[], None),
        }
    }

    fn visit_candidates(&self, needle: &str, mut visit: impl FnMut(usize)) {
        if needle.len() < 3 {
            for idx in 0..self.chunks.len() {
                visit(idx);
            }
            return;
        }
        let (a, second) = self.rarest_pair(needle);
        match second {
            None => {
                for &idx in a {
                    visit(idx as usize);
                }
            }
            Some(b) => {
                let (mut i, mut j) = (0, 0);
                while i < a.len() && j < b.len() {
                    match a[i].cmp(&b[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            visit(a[i] as usize);
                            i += 1;
                            j += 1;
                        }
                    }
                }
            }
        }
    }

    pub fn search(&self, query: &str) -> Result<SearchResponse, SearchError> {
        let query = validate_query(query)?;
        Ok(self.search_validated(query))
    }

    fn search_validated(&self, query: &str) -> SearchResponse {
        let normalized = if query.is_ascii() {
            query.to_ascii_lowercase()
        } else {
            query.to_lowercase()
        };
        let owned_tokens = if query.is_ascii() {
            Vec::new()
        } else {
            tokenize(query)
        };
        let terms: Vec<&str> = if query.is_ascii() {
            let mut filtered: Vec<&str> = normalized
                .split(|ch: char| !ch.is_ascii_alphanumeric())
                .filter(|term| !term.is_empty() && !is_stopword(term))
                .collect();
            if filtered.is_empty() {
                filtered = normalized
                    .split(|ch: char| !ch.is_ascii_alphanumeric())
                    .filter(|term| !term.is_empty())
                    .collect();
            }
            filtered.sort_unstable();
            filtered.dedup();
            filtered
        } else {
            let mut filtered: Vec<&str> = owned_tokens
                .iter()
                .map(String::as_str)
                .filter(|term| !is_stopword(term))
                .collect();
            if filtered.is_empty() {
                filtered = owned_tokens.iter().map(String::as_str).collect();
            }
            filtered.sort_unstable();
            filtered.dedup();
            filtered
        };

        let chunk_count = self.chunks.len();
        let mut scores = vec![0usize; chunk_count];
        let mut content_hits = vec![0u32; chunk_count];

        for &term in &terms {
            self.visit_candidates(term, |idx| {
                let chunk = &self.chunks[idx];
                let mut delta = usize::from(chunk.title_lower.contains(term)) * 20
                    + usize::from(chunk.section_lower.contains(term)) * 12;
                let hits = chunk.content_lower.matches(term).take(8).count();
                if hits > 0 {
                    content_hits[idx] += 1;
                    delta += hits * 2;
                }
                scores[idx] += delta;
            });
        }

        let term_count = terms.len() as u32;
        let all_terms_in_normalized =
            !terms.is_empty() && terms.iter().all(|term| normalized.contains(*term));
        if all_terms_in_normalized {
            for idx in 0..chunk_count {
                if content_hits[idx] == term_count {
                    scores[idx] += 25;
                    if self.chunks[idx].content_lower.contains(&normalized) {
                        scores[idx] += 100;
                    }
                }
            }
        } else {
            if !terms.is_empty() {
                for idx in 0..chunk_count {
                    if content_hits[idx] == term_count {
                        scores[idx] += 25;
                    }
                }
            }
            self.visit_candidates(&normalized, |idx| {
                if self.chunks[idx].content_lower.contains(&normalized) {
                    scores[idx] += 100;
                }
            });
        }

        let mut scored = scores
            .into_iter()
            .enumerate()
            .filter_map(|(idx, score)| {
                (score > 0).then_some(Scored {
                    chunk: &self.chunks[idx],
                    score,
                })
            })
            .collect::<Vec<_>>();
        scored.sort_by_key(|item| {
            (
                Reverse(item.score),
                item.chunk.path,
                item.chunk.section.as_str(),
                item.chunk.ordinal,
            )
        });

        let available = scored.len();
        let mut used = 0;
        let mut matches = Vec::new();
        let mut content_truncated = false;
        for item in scored.into_iter().take(MAX_MATCHES) {
            let remaining = MAX_TOTAL_CHARS.saturating_sub(used);
            if remaining == 0 {
                content_truncated = true;
                break;
            }
            let limit = remaining.min(MAX_MATCH_CHARS);
            let (content, shortened) = excerpt(
                &item.chunk.content,
                &item.chunk.content_lower,
                &normalized,
                &terms,
                limit,
            );
            let (path, path_shortened) = truncate(item.chunk.path, MAX_METADATA_CHARS);
            let (title, title_shortened) = truncate(&item.chunk.title, MAX_METADATA_CHARS);
            let (section, section_shortened) = truncate(&item.chunk.section, MAX_METADATA_CHARS);
            used += content.chars().count();
            content_truncated |=
                shortened || path_shortened || title_shortened || section_shortened;
            matches.push(SearchMatch {
                path,
                title,
                section,
                score: item.score,
                content,
            });
        }
        let truncated = content_truncated || available > matches.len();
        SearchResponse {
            query: query.to_owned(),
            version: env!("CARGO_PKG_VERSION"),
            matches,
            truncated,
        }
    }
}

fn validate_query(query: &str) -> Result<&str, SearchError> {
    let query = query.trim();
    if query.is_empty() {
        return Err(SearchError::EmptyQuery);
    }
    if query.chars().count() > MAX_QUERY_CHARS {
        return Err(SearchError::QueryTooLong);
    }
    Ok(query)
}

pub fn bundled_search(query: &str) -> Result<SearchResponse, SearchError> {
    let query = validate_query(query)?;
    static INDEX: OnceLock<SearchIndex<'static>> = OnceLock::new();
    let index = INDEX.get_or_init(|| {
        let documents = BUNDLED_DOCUMENTS
            .iter()
            .map(|&(path, content)| Document { path, content })
            .collect::<Vec<_>>();
        SearchIndex::new(&documents)
    });
    Ok(index.search_validated(query))
}

fn chunks<'a>(document: &Document<'a>) -> Vec<Chunk<'a>> {
    let title = document
        .content
        .lines()
        .find_map(|line| line.strip_prefix("# "))
        .unwrap_or(document.path)
        .trim()
        .to_owned();
    let mut result = Vec::new();
    let mut section = title.clone();
    let mut body = String::new();
    let mut ordinal = 0;
    for line in document.content.lines() {
        let heading = line
            .strip_prefix("## ")
            .or_else(|| line.strip_prefix("### "));
        if let Some(heading) = heading {
            push_chunk(&mut result, document.path, &title, &section, &body, ordinal);
            ordinal += 1;
            section = heading.trim().to_owned();
            body.clear();
        }
        body.push_str(line);
        body.push('\n');
    }
    push_chunk(&mut result, document.path, &title, &section, &body, ordinal);
    result
}

fn push_chunk<'a>(
    chunks: &mut Vec<Chunk<'a>>,
    path: &'a str,
    title: &str,
    section: &str,
    body: &str,
    ordinal: usize,
) {
    let content = body.trim();
    if !content.is_empty() {
        chunks.push(Chunk {
            path,
            title: title.to_owned(),
            title_lower: title.to_lowercase(),
            section: section.to_owned(),
            section_lower: section.to_lowercase(),
            content: content.to_owned(),
            content_lower: content.to_lowercase(),
            ordinal,
        });
    }
}

#[cfg(test)]
fn score(chunk: &Chunk<'_>, query: &str, terms: &std::collections::BTreeSet<String>) -> usize {
    let mut score = usize::from(chunk.content_lower.contains(query)) * 100;
    let mut all_in_content = !terms.is_empty();
    for term in terms {
        score += usize::from(chunk.title_lower.contains(term.as_str())) * 20;
        score += usize::from(chunk.section_lower.contains(term.as_str())) * 12;
        let hits = chunk.content_lower.matches(term.as_str()).take(8).count();
        if hits == 0 {
            all_in_content = false;
        }
        score += hits * 2;
    }
    if all_in_content {
        score += 25;
    }
    score
}

fn tokenize(value: &str) -> Vec<String> {
    value
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn is_stopword(term: &str) -> bool {
    matches!(
        term,
        "a" | "an"
            | "and"
            | "are"
            | "do"
            | "for"
            | "how"
            | "i"
            | "in"
            | "is"
            | "it"
            | "of"
            | "on"
            | "or"
            | "the"
            | "to"
            | "what"
            | "with"
    )
}

fn excerpt(
    value: &str,
    normalized: &str,
    query: &str,
    terms: &[&str],
    limit: usize,
) -> (String, bool) {
    if limit == 0 {
        return (String::new(), !value.is_empty());
    }
    if value.len() <= limit {
        return (value.to_owned(), false);
    }
    let char_len = value.chars().count();
    if limit <= 2 && char_len > limit {
        return ("…".to_owned(), true);
    }
    if char_len <= limit {
        return (value.to_owned(), false);
    }

    let match_byte = normalized
        .find(query)
        .or_else(|| terms.iter().filter_map(|term| normalized.find(*term)).min());
    let match_character = match_byte
        .map(|byte| normalized[..byte].chars().count())
        .unwrap_or_default();
    let payload = limit.saturating_sub(2);
    let start = match_character
        .saturating_sub(payload / 3)
        .min(char_len.saturating_sub(payload));
    let end = (start + payload).min(char_len);

    let mut indices = value.char_indices().map(|(byte, _)| byte);
    let start_byte = indices.nth(start).unwrap_or(value.len());
    let end_byte = if end <= start {
        start_byte
    } else {
        indices.nth(end - start - 1).unwrap_or(value.len())
    };
    let mut result = String::with_capacity((end_byte - start_byte) + 6);
    if start > 0 {
        result.push('…');
    }
    result.push_str(&value[start_byte..end_byte]);
    if end < char_len {
        result.push('…');
    }
    (result, true)
}

fn truncate(value: &str, limit: usize) -> (String, bool) {
    if value.chars().count() <= limit {
        return (value.to_owned(), false);
    }
    let keep = limit.saturating_sub(1);
    let mut shortened = value.chars().take(keep).collect::<String>();
    shortened.push('…');
    (shortened, true)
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
    use super::*;

    const DOCUMENTS: &[Document<'_>] = &[
        Document {
            path: "docs/user/mcp.md",
            content: "# MCP setup\n\nAll configured servers start connecting in the background at startup using stored credentials only. The config reloads before tool_search and auth, and tool_search waits for any servers that are still uninitialized before searching every connected server's tools globally; the exact query mcp returns a compact server-status list and reports any cap-driven tail omission. Remote Streamable HTTP servers infer OAuth from a WWW-Authenticate Bearer challenge, so an explicit auth block is optional and only supplies client or scope overrides. Stdio servers do not use OAuth.\n\n## OAuth failures\n\nIf a server reports authentication_required, call auth and open the returned URL. The originating ACP session resumes when the callback completes. One-shot prompt preserves authentication_required status but cannot launch interactive authentication.",
        },
        Document {
            path: "docs/user/sessions.md",
            content: "# Sessions\n\nResume a persisted session by id.\n\n## Stale locks\n\nUse force only after checking no other Kit process owns the session.",
        },
    ];

    #[test]
    fn ranks_relevant_sections_deterministically() {
        let index = SearchIndex::new(DOCUMENTS);
        let first = index.search("Kit stale session lock").unwrap();
        let second = index.search("Kit stale session lock").unwrap();
        assert_eq!(first, second);
        assert_eq!(first.matches[0].path, "docs/user/sessions.md");
        assert_eq!(first.matches[0].section, "Stale locks");
    }

    #[test]
    fn rejects_unbounded_or_empty_queries() {
        let index = SearchIndex::new(DOCUMENTS);
        assert_eq!(index.search("  "), Err(SearchError::EmptyQuery));
        assert_eq!(
            index.search(&"x".repeat(MAX_QUERY_CHARS + 1)),
            Err(SearchError::QueryTooLong)
        );
    }

    #[test]
    fn bounds_match_count_and_content() {
        let long = format!("# Needle\n\n{}", "needle content ".repeat(1_000));
        let documents = vec![
            Document {
                path: "docs/user/large.md",
                content: &long,
            };
            MAX_MATCHES + 3
        ];
        let result = SearchIndex::new(&documents).search("needle").unwrap();
        assert!(!result.matches.is_empty());
        assert!(result.matches.len() <= MAX_MATCHES);
        assert!(
            result
                .matches
                .iter()
                .all(|item| item.content.chars().count() <= MAX_MATCH_CHARS)
        );
        assert!(
            result
                .matches
                .iter()
                .map(|item| item.content.chars().count())
                .sum::<usize>()
                <= MAX_TOTAL_CHARS
        );
        assert!(result.truncated);
    }

    #[test]
    fn excerpts_include_matches_near_the_end_of_long_sections() {
        let content = format!("# Long section\n\n{}needle answer", "prefix ".repeat(1_000));
        let documents = [Document {
            path: "docs/user/long.md",
            content: &content,
        }];
        let result = SearchIndex::new(&documents)
            .search("needle answer")
            .unwrap();
        assert!(result.matches[0].content.contains("needle answer"));
        assert!(result.matches[0].content.starts_with('…'));
    }

    #[test]
    fn bounds_result_metadata() {
        let heading = "x".repeat(MAX_METADATA_CHARS + 100);
        let content = format!("# {heading}\n\nneedle");
        let documents = [Document {
            path: &heading,
            content: &content,
        }];
        let result = SearchIndex::new(&documents).search("needle").unwrap();
        let item = &result.matches[0];
        assert!(item.path.chars().count() <= MAX_METADATA_CHARS);
        assert!(item.title.chars().count() <= MAX_METADATA_CHARS);
        assert!(item.section.chars().count() <= MAX_METADATA_CHARS);
        assert!(result.truncated);
    }

    #[test]
    fn bundled_corpus_searches_task_guides_and_protocol_references() {
        let reference = bundled_search("Acp-Connection-Id").unwrap();
        assert!(reference.matches.iter().any(|item| {
            item.path == "docs/reference/gateway-protocol.md"
                && item.content.contains("Acp-Connection-Id")
        }));
        let result = bundled_search("MCP OAuth credential store").unwrap();
        assert_eq!(result.version, env!("CARGO_PKG_VERSION"));
        assert!(
            result
                .matches
                .iter()
                .any(|item| item.path == "docs/user/mcp.md")
        );
    }

    #[test]
    fn excerpt_handles_multibyte_utf8_boundaries_and_small_limits() {
        let content = format!(
            "{}café 日本語 needle 🚀{}",
            "αβγ ".repeat(40),
            "δεζ ".repeat(40)
        );
        let lower = content.to_lowercase();
        let terms = ["needle"];
        for limit in [0, 1, 2, 3, 16, 40, content.chars().count()] {
            let (out, truncated) = excerpt(&content, &lower, "needle", &terms, limit);
            assert!(out.chars().count() <= limit, "limit={limit} out={out:?}");
            if limit == 0 {
                assert!(out.is_empty() && truncated);
            } else if limit == content.chars().count() {
                assert_eq!(out, content);
                assert!(!truncated);
            } else {
                assert!(truncated);
            }
        }
    }

    #[test]
    fn bundled_search_rejects_empty_and_oversized_queries() {
        assert_eq!(bundled_search("   "), Err(SearchError::EmptyQuery));
        assert_eq!(
            bundled_search(&"x".repeat(MAX_QUERY_CHARS + 1)),
            Err(SearchError::QueryTooLong)
        );
    }

    #[test]
    fn trigram_index_matches_reference_scoring_across_edge_cases() {
        let mut docs: Vec<Document<'_>> = BUNDLED_DOCUMENTS
            .iter()
            .map(|&(path, content)| Document { path, content })
            .collect();
        docs.push(Document {
            path: "docs/user/unicode.md",
            content: "# İstanbul CAFÉ\n\n## ΌΣ & ---\n\nContains aaaa, xy, and İstanbul café ός --- markers.",
        });
        let index = SearchIndex::new(&docs);
        for query in [
            "how to configure mcp oauth server",
            "resume persisted session stale lock force",
            "the and or",
            "xy",
            "---",
            "aaaa",
            "İstanbul CAFÉ ΌΣ",
            "nonexistent_xyzzy_token",
            "tool_search",
        ] {
            let actual = index.search(query).unwrap();
            let trimmed = validate_query(query).unwrap();
            let normalized = trimmed.to_lowercase();
            let mut terms = tokenize(trimmed)
                .into_iter()
                .filter(|term| !is_stopword(term))
                .collect::<std::collections::BTreeSet<_>>();
            if terms.is_empty() {
                terms.extend(tokenize(trimmed));
            }
            let mut expected = index
                .chunks
                .iter()
                .filter_map(|chunk| {
                    let s = score(chunk, &normalized, &terms);
                    (s > 0).then_some((chunk, s))
                })
                .collect::<Vec<_>>();
            expected.sort_by_key(|(chunk, s)| {
                (
                    Reverse(*s),
                    chunk.path,
                    chunk.section.as_str(),
                    chunk.ordinal,
                )
            });
            let expected_top: Vec<_> = expected
                .iter()
                .take(MAX_MATCHES)
                .map(|(chunk, s)| (chunk.path, chunk.section.as_str(), *s))
                .collect();
            let actual_top: Vec<_> = actual
                .matches
                .iter()
                .map(|m| (m.path.as_str(), m.section.as_str(), m.score))
                .collect();
            assert_eq!(actual_top, expected_top, "query={query:?}");
        }
    }
}
