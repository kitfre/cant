use super::INTENTS;
use std::cmp::Reverse;

// Substrings must match independently of surrounding word boundaries. Unlike
// str::to_lowercase, scalar lowercase never turns Σ into a contextual final ς.
fn key(text: &str) -> String {
    text.chars()
        .flat_map(char::to_lowercase)
        .map(|c| if c == 'ς' { 'σ' } else { c })
        .collect()
}

/// Best first, with ties broken by the caller's stable name order.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Rank {
    Exact,
    Folded,
    Intent,
    Namespace(usize),
    Prefix,
    Name,
    Words(Reverse<usize>, usize),
    Literal,
}

pub struct SearchQuery<'a> {
    exact: &'a str,
    literal: String,
    words: Vec<String>,
}

impl<'a> SearchQuery<'a> {
    pub fn new(query: &'a str) -> Self {
        let exact = query.trim();
        let literal = key(exact);
        // Expand only short prose, never symbols. Don't truncate a long query
        // to a more permissive prefix or run an unbounded scan per term.
        let mut words = Vec::new();
        if literal.len() <= 256
            && literal.contains(char::is_whitespace)
            && literal
                .chars()
                .all(|c| c.is_alphanumeric() || c.is_whitespace())
        {
            for word in literal.split_whitespace() {
                if matches!(
                    word,
                    "a" | "an" | "the" | "of" | "to" | "for" | "in" | "on" | "with"
                ) {
                    continue;
                }
                if words.len() == 8 {
                    words.clear();
                    break;
                }
                words.push(word.to_owned());
            }
        }
        Self {
            exact,
            literal,
            words,
        }
    }

    /// Supply only searchable names. The host path identifies a visible row's
    /// entry point; it never contributes extra searchable spellings.
    pub fn rank<const N: usize>(
        &self,
        names: [&str; N],
        doc: &str,
        signature: &str,
        host_path: Option<&[String]>,
    ) -> Option<Rank> {
        let q = self.literal.as_str();
        if q.is_empty() {
            return Some(Rank::Literal);
        }
        if names.contains(&self.exact) {
            return Some(Rank::Exact);
        }
        let names = names.map(key);
        // Guard against repeatedly preparing a needle larger than the field.
        let contains = |s: &str| s.len() >= q.len() && s.contains(q);
        if names.iter().any(|name| name == q) {
            return Some(Rank::Folded);
        }
        let intent =
            host_path.and_then(|path| INTENTS.iter().position(|(_, target)| path == target));
        if intent.is_some_and(|i| INTENTS[i].0.eq_ignore_ascii_case(q)) {
            return Some(Rank::Intent);
        }
        // Break namespace and word ties with the same ordered entry points.
        let priority = intent.unwrap_or(usize::MAX);
        if names.iter().any(|name| {
            name.strip_prefix(q)
                .is_some_and(|s| s.starts_with(['/', '.']))
        }) {
            return Some(Rank::Namespace(priority));
        }
        if names.iter().any(|name| name.starts_with(q)) {
            return Some(Rank::Prefix);
        }
        if names.iter().any(|name| contains(name)) {
            return Some(Rank::Name);
        }
        let doc = key(doc);
        let mut hits = 0;
        if !self.words.is_empty()
            && self.words.iter().all(|word| {
                if names.iter().any(|name| name.contains(word)) {
                    hits += 1;
                    true
                } else {
                    doc.contains(word)
                }
            })
        {
            return Some(Rank::Words(Reverse(hits), priority));
        }
        (contains(&doc) || contains(&key(signature))).then_some(Rank::Literal)
    }
}

#[test]
fn prose_does_not_broaden_symbols_or_unbounded_queries() {
    let rank =
        |query, doc| SearchQuery::new(query).rank(["tools/get"], doc, "(tools/get :id)", None);
    assert!(rank("get THE record", "Record lookup").is_some());
    assert_eq!(rank("get :id", ""), Some(Rank::Literal));
    for literal in [
        "get :other",
        "a the",
        "get one two three four five six seven eight",
    ] {
        assert_eq!(
            rank(literal, "one two three four five six seven other"),
            None
        );
        assert_eq!(rank(literal, literal), Some(Rank::Literal));
    }
}

#[test]
fn only_visible_host_paths_supply_intent_not_extra_names() {
    let path = ["system".into(), "exec".into()];
    let rank = |query, path| SearchQuery::new(query).rank(["system/run"], "", "", path);
    assert_eq!(rank("run commands", Some(&path[..])), Some(Rank::Intent));
    assert_eq!(rank("run commands", None), None);
    assert_eq!(rank("system.exec", Some(&path[..])), None);
}

#[test]
fn exact_spelling_wins_case_ties() {
    let query = SearchQuery::new("pty/start");
    let rank = |name| query.rank([name], "", "", None).unwrap();
    assert!(rank("pty/start") < rank("PTY/START"));
}
