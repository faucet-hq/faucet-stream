//! Deciding whether the absent-field marker can be observed by a query.
//!
//! A heterogeneous page gets a `__faucet_absent` column so a key missing from
//! a record is dropped again on output instead of becoming an explicit
//! `null`. The marker is a real column of `batch`, so any expression that
//! consumes a whole row or all columns would see it (`to_json(b)`,
//! `hash(b)`, `b = other`, `struct_pack(*)` ...), and some of those return a
//! wrong value rather than an error. [`marker_unobservable`] is a small
//! fail-closed lexer: it says `true` only for query shapes where the marker
//! provably stays out of every computed value. Anything unusual, including
//! any lexing anomaly, answers `false` (no marker, explicit nulls).

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    /// Unquoted identifier or keyword, lower-cased.
    Word(String),
    /// A quoted identifier, lower-cased.
    Quoted(String),
    Num,
    Str,
    Punct(char),
}

/// Tokenise `q`; `None` on an unterminated quote or comment.
fn lex(q: &str) -> Option<Vec<Tok>> {
    let c: Vec<char> = q.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        if ch.is_whitespace() {
            i += 1;
        } else if ch == '-' && c.get(i + 1) == Some(&'-') {
            while i < c.len() && c[i] != '\n' {
                i += 1;
            }
        } else if ch == '/' && c.get(i + 1) == Some(&'*') {
            i += 2;
            loop {
                if i + 1 >= c.len() {
                    return None;
                }
                if c[i] == '*' && c[i + 1] == '/' {
                    i += 2;
                    break;
                }
                i += 1;
            }
        } else if ch == '\'' || ch == '"' {
            let quote = ch;
            let mut text = String::new();
            i += 1;
            loop {
                let cur = *c.get(i)?;
                if cur == quote {
                    if c.get(i + 1) == Some(&quote) {
                        text.push(quote);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                text.push(cur);
                i += 1;
            }
            out.push(if quote == '\'' {
                Tok::Str
            } else {
                Tok::Quoted(text.to_lowercase())
            });
        } else if ch == '$' && c.get(i + 1) == Some(&'$') {
            // A dollar-quoted string.
            i += 2;
            loop {
                if i + 1 >= c.len() {
                    return None;
                }
                if c[i] == '$' && c[i + 1] == '$' {
                    i += 2;
                    break;
                }
                i += 1;
            }
            out.push(Tok::Str);
        } else if ch.is_alphabetic() || ch == '_' {
            let start = i;
            while i < c.len() && (c[i].is_alphanumeric() || c[i] == '_' || c[i] == '$') {
                i += 1;
            }
            out.push(Tok::Word(
                c[start..i].iter().collect::<String>().to_lowercase(),
            ));
        } else if ch.is_ascii_digit() {
            while i < c.len() && (c[i].is_ascii_alphanumeric() || c[i] == '.' || c[i] == '_') {
                i += 1;
            }
            out.push(Tok::Num);
        } else {
            out.push(Tok::Punct(ch));
            i += 1;
        }
    }
    Some(out)
}

const FORBIDDEN: &[&str] = &[
    "with",
    "values",
    "union",
    "intersect",
    "except",
    "distinct",
    "group",
    "pivot",
    "unpivot",
    "columns",
    "lateral",
    "qualify",
    "summarize",
    "describe",
];

/// Words that follow a table reference and so are never its alias.
const NOT_ALIAS: &[&str] = &[
    "where",
    "join",
    "inner",
    "left",
    "right",
    "full",
    "cross",
    "natural",
    "on",
    "using",
    "order",
    "limit",
    "offset",
    "having",
    "window",
    "select",
    "from",
    "as",
    "union",
    "asof",
    "positional",
    "semi",
    "anti",
    "outer",
    "tablesample",
    "sample",
];

fn word(t: Option<&Tok>) -> Option<&str> {
    match t {
        Some(Tok::Word(w)) => Some(w.as_str()),
        _ => None,
    }
}

fn name(t: &Tok) -> Option<&str> {
    match t {
        Tok::Word(w) | Tok::Quoted(w) => Some(w.as_str()),
        _ => None,
    }
}

/// Whether the absent-field marker cannot change any value `query` computes,
/// so marking is safe. Pure; computed once at compile time.
pub(crate) fn marker_unobservable(query: &str) -> bool {
    let Some(toks) = lex(query) else {
        return false;
    };
    // Rule 1: one select, no set operation, CTE, subquery-forming or
    // whole-row keyword.
    let selects = toks
        .iter()
        .filter(|t| matches!(t, Tok::Word(w) if w == "select"))
        .count();
    if selects != 1 {
        return false;
    }
    if toks
        .iter()
        .any(|t| matches!(t, Tok::Word(w) if FORBIDDEN.contains(&w.as_str())))
    {
        return false;
    }
    // `ORDER BY ALL` orders by every column, the marker included.
    if toks.windows(3).any(|w| {
        matches!(&w[0], Tok::Word(a) if a == "order")
            && matches!(&w[1], Tok::Word(b) if b == "by")
            && matches!(&w[2], Tok::Word(c) if c == "all")
    }) {
        return false;
    }

    // Rule 2: every `*`.
    let mut depth: i32 = 0;
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth -= 1,
            Tok::Punct('*') => {
                let prev = i.checked_sub(1).and_then(|p| toks.get(p));
                let next = toks.get(i + 1);
                let ok = match prev {
                    // `select *`, `a, *`, `b.*` at the top level.
                    Some(Tok::Word(w)) if w == "select" => depth == 0,
                    Some(Tok::Punct(',' | '.')) => depth == 0,
                    // `count(*)`.
                    Some(Tok::Punct('(')) => {
                        matches!(next, Some(Tok::Punct(')')))
                            && matches!(
                                i.checked_sub(2).and_then(|p| toks.get(p)),
                                Some(Tok::Word(w)) if w == "count" || w == "count_star"
                            )
                    }
                    // Multiplication.
                    Some(Tok::Word(_) | Tok::Quoted(_) | Tok::Num | Tok::Str) => true,
                    Some(Tok::Punct(')')) => true,
                    _ => false,
                };
                if !ok {
                    return false;
                }
            }
            _ => {}
        }
    }
    if depth != 0 {
        return false;
    }

    // Rule 2b: `batch` is declared only as `FROM batch` / `JOIN batch`
    // (unqualified, with an optional alias). A schema-qualified `main.batch x`
    // or a comma-joined `FROM batch b1, batch b2` is a shape whose aliases the
    // scan below would miss, so the whole query fails closed.
    let first_from = toks
        .iter()
        .position(|t| matches!(t, Tok::Word(w) if w == "from"));
    for (i, t) in toks.iter().enumerate() {
        if name(t) != Some("batch") {
            continue;
        }
        let prev = i.checked_sub(1).and_then(|p| toks.get(p));
        if matches!(prev, Some(Tok::Punct('.'))) {
            return false;
        }
        if matches!(prev, Some(Tok::Punct(','))) && first_from.is_some_and(|f| i > f) {
            return false;
        }
    }

    // Rule 3: aliases of `batch`.
    let mut aliases: Vec<String> = vec!["batch".to_string()];
    for i in 0..toks.len() {
        let after_from = matches!(word(toks.get(i)), Some("from" | "join"));
        if after_from
            && toks.get(i + 1).and_then(name) == Some("batch")
            && !matches!(toks.get(i + 2), Some(Tok::Punct('.')))
        {
            let mut j = i + 2;
            if word(toks.get(j)) == Some("as") {
                j += 1;
            }
            if let Some(t) = toks.get(j)
                && let Some(n) = name(t)
                && !(matches!(t, Tok::Word(_)) && NOT_ALIAS.contains(&n))
            {
                aliases.push(n.to_string());
            }
        }
    }
    depth = 0;
    for (i, t) in toks.iter().enumerate() {
        match t {
            Tok::Punct('(') => depth += 1,
            Tok::Punct(')') => depth -= 1,
            _ => {}
        }
        let Some(n) = name(t) else { continue };
        if !aliases.iter().any(|a| a == n) {
            continue;
        }
        let prev = i.checked_sub(1).and_then(|p| toks.get(p));
        let next = toks.get(i + 1);
        // `b.col` / `b.*`.
        if matches!(next, Some(Tok::Punct('.'))) {
            continue;
        }
        // Declaration: `from batch`, `join batch`, `batch b`, `batch as b`.
        if matches!(word(prev), Some("from" | "join")) && n == "batch" {
            continue;
        }
        let declared_alias = (i >= 1 && toks.get(i - 1).and_then(name) == Some("batch"))
            || (i >= 2
                && word(toks.get(i - 1)) == Some("as")
                && toks.get(i - 2).and_then(name) == Some("batch"));
        if declared_alias && !matches!(prev, Some(Tok::Punct('.'))) {
            continue;
        }
        // A top-level select item that is exactly the alias: a struct, cleaned
        // structurally on output.
        let item_start =
            matches!(word(prev), Some("select")) || matches!(prev, Some(Tok::Punct(',')));
        let item_end =
            matches!(next, Some(Tok::Punct(','))) || matches!(word(next), Some("from" | "as"));
        if depth == 0 && item_start && item_end {
            continue;
        }
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::marker_unobservable as ok;

    #[test]
    fn safe_shapes_keep_the_marker() {
        for q in [
            "SELECT * FROM batch",
            "select * from batch",
            "SELECT a, b FROM batch WHERE a > 1 ORDER BY a",
            "SELECT b.* FROM batch b JOIN ref r ON b.id = r.id",
            "SELECT b FROM batch b",
            "SELECT *, a*2 AS d FROM batch",
            "SELECT count(*) FROM batch",
            "SELECT a * b FROM batch",
            "SELECT id, 'select * from x' AS s FROM batch -- to_json(batch)",
            "SELECT /* group by */ id FROM batch",
        ] {
            assert!(ok(q), "{q}");
        }
    }

    #[test]
    fn comma_joined_and_schema_qualified_batch_lose_it() {
        for q in [
            "SELECT to_json(b2) FROM batch b1, batch b2",
            "SELECT hash(x) FROM main.batch x",
            "SELECT * FROM batch b1, batch b2",
            "SELECT * FROM memory.main.batch",
            "SELECT * FROM batch, batch AS other",
        ] {
            assert!(!ok(q), "{q}");
        }
        // A select item called `batch` before the FROM list is unaffected.
        assert!(ok("SELECT a, batch FROM batch"));
    }

    #[test]
    fn whole_row_and_compound_shapes_lose_it() {
        for q in [
            "SELECT to_json(b) FROM batch b",
            "SELECT b::VARCHAR FROM batch b ORDER BY b",
            "SELECT md5(CAST(b AS VARCHAR)) FROM batch b",
            "SELECT hash(b) FROM batch b",
            "SELECT hash(batch) FROM batch",
            "SELECT concat_ws(',', *COLUMNS(*)) FROM batch",
            "SELECT struct_pack(b.*) FROM batch b",
            "SELECT struct_pack(*) FROM batch",
            "WITH t AS (SELECT * FROM batch) SELECT to_json(t) FROM t",
            "SELECT (SELECT max(a) FROM batch) FROM batch",
            "SELECT * FROM batch ORDER BY ALL",
            "SELECT DISTINCT a FROM batch",
            "SELECT a FROM batch GROUP BY a",
            "SELECT * FROM batch UNION ALL SELECT * FROM other",
            "SELECT count(b) FROM batch b",
            "SELECT b = other FROM batch b",
            "SELECT 'unterminated FROM batch",
            "SELECT * FROM batch /* open",
            "FROM batch",
        ] {
            assert!(!ok(q), "{q}");
        }
    }

    #[test]
    fn words_inside_literals_and_comments_do_not_confuse_the_lexer() {
        assert!(ok(
            "SELECT 'union distinct group' AS s, \"group\" FROM batch"
        ));
    }
}
