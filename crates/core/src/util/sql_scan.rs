//! A small SQL scanner for the places a connector rewrites or inspects a
//! user's query text: it splits the text into code, string literals, quoted
//! identifiers and comments per dialect, so a token inside a literal or a
//! comment is neither replaced nor mistaken for a predicate, and a trailing
//! `;` or `-- comment` does not break a query wrapped as a derived table.
//!
//! An unterminated literal or comment is left as code: the database then
//! reports the syntax error, exactly as it does for the unwrapped query.

use std::ops::Range;

/// The quoting and comment rules of one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lex {
    /// `'…'` (`E'…'` with backslash escapes), `"…"` identifiers, `$tag$…$tag$`,
    /// `--`, nested `/* */`.
    Postgres,
    /// `'…'` and `"…"` strings with backslash escapes, backtick identifiers,
    /// `-- ` (needs a following blank), `#`, `/* */`.
    Mysql,
    /// `'…'`, `"…"` and `[…]` identifiers, `--`, nested `/* */`.
    Mssql,
    /// `'…'`, `"…"`, backtick and `[…]` identifiers, `--`, `/* */`.
    Sqlite,
    /// `'…'`, `"…"` identifiers, `--`, `/* */`: for text of unknown dialect.
    Generic,
    /// `'…'` with backslash escapes, `"…"` and backtick identifiers (backslash
    /// escapes too), `$$…$$` / `$tag$…$tag$` heredoc strings, `--`, `#`,
    /// `#!`, non-nested `/* */`.
    ClickHouse,
    /// `'…'` (doubled-quote escape), `q'<d>…<d>'` alternative quoting,
    /// `"…"` identifiers, `--`, `/* */`. A trailing SQL*Plus `/` line is
    /// dropped by [`trim_statement`].
    Oracle,
    /// GoogleSQL (Spanner): `'…'` and `"…"` are both literals with backslash
    /// escapes, triple-quoted `'''…'''` / `"""…"""`, backtick identifiers,
    /// `--`, `#`, `/* */`.
    GoogleSql,
    /// `'…'` with backslash escapes, `"…"` identifiers, `--`, `/* */`
    /// (no dollar quoting).
    Redshift,
    /// Databricks / Spark SQL: `'…'` and `"…"` are both literals with
    /// backslash escapes, backtick identifiers, `--`, nested `/* */`.
    Databricks,
}

impl Lex {
    /// `\` escapes the next byte inside a `'…'` literal.
    const fn backslash_strings(self) -> bool {
        matches!(
            self,
            Lex::Mysql | Lex::ClickHouse | Lex::GoogleSql | Lex::Redshift | Lex::Databricks
        )
    }

    /// `"…"` is a string literal (otherwise a quoted identifier).
    const fn dq_is_literal(self) -> bool {
        matches!(self, Lex::Mysql | Lex::GoogleSql | Lex::Databricks)
    }

    /// `\` escapes the next byte inside `"…"`.
    const fn dq_backslash(self) -> bool {
        matches!(
            self,
            Lex::Mysql | Lex::ClickHouse | Lex::GoogleSql | Lex::Databricks
        )
    }

    /// `#` starts a line comment.
    const fn hash_comments(self) -> bool {
        matches!(self, Lex::Mysql | Lex::ClickHouse | Lex::GoogleSql)
    }

    /// `--` needs a following blank to start a comment.
    const fn dash_needs_blank(self) -> bool {
        matches!(self, Lex::Mysql)
    }

    /// `` `…` `` quotes an identifier.
    const fn backtick_ident(self) -> bool {
        matches!(
            self,
            Lex::Mysql | Lex::Sqlite | Lex::ClickHouse | Lex::GoogleSql | Lex::Databricks
        )
    }

    /// `/* */` comments nest.
    const fn nested_comments(self) -> bool {
        matches!(self, Lex::Postgres | Lex::Mssql | Lex::Databricks)
    }

    /// `$tag$…$tag$` strings.
    const fn dollar_strings(self) -> bool {
        matches!(self, Lex::Postgres | Lex::ClickHouse)
    }
}

/// What a stretch of query text is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// SQL proper.
    Code,
    /// A string literal.
    Literal,
    /// A quoted identifier.
    Ident,
    /// A comment.
    Comment,
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80
}

/// Work a scan may waste on constructs that never terminate, relative to the
/// text length. An unterminated literal or comment is a syntax error for the
/// database (it consumes the rest of the text), so how the remainder is
/// labelled cannot change whether the query runs; the bound keeps the scan
/// linear on text made of thousands of false openers. Eight full failed walks
/// are allowed before it engages, so no realistic query reaches it.
const WASTE_FACTOR: usize = 8;
const WASTE_SLACK: usize = 4096;

/// Split `q` into spans that cover it exactly, in order.
pub fn scan(q: &str, lex: Lex) -> Vec<(Range<usize>, Kind)> {
    let b = q.as_bytes();
    let mut spans: Vec<(Range<usize>, Kind)> = Vec::new();
    let mut code_start = 0usize;
    let mut i = 0usize;
    let mut wasted = 0usize;
    let budget = b
        .len()
        .saturating_mul(WASTE_FACTOR)
        .saturating_add(WASTE_SLACK);
    let push = |spans: &mut Vec<(Range<usize>, Kind)>,
                code_start: &mut usize,
                r: Range<usize>,
                k: Kind| {
        if *code_start < r.start {
            spans.push((*code_start..r.start, Kind::Code));
        }
        *code_start = r.end;
        spans.push((r, k));
    };
    while i < b.len() {
        let c = b[i];
        let found: Option<(usize, Kind)> = match c {
            b'-' if b.get(i + 1) == Some(&b'-')
                && (!lex.dash_needs_blank()
                    || b.get(i + 2)
                        .is_none_or(|n| n.is_ascii_whitespace() || n.is_ascii_control())) =>
            {
                let end = b[i..]
                    .iter()
                    .position(|x| *x == b'\n')
                    .map_or(b.len(), |p| i + p);
                Some((end, Kind::Comment))
            }
            b'#' if lex.hash_comments() => {
                let end = b[i..]
                    .iter()
                    .position(|x| *x == b'\n')
                    .map_or(b.len(), |p| i + p);
                Some((end, Kind::Comment))
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                block_comment(b, i, lex.nested_comments()).map(|e| (e, Kind::Comment))
            }
            b'\'' | b'"' if lex == Lex::GoogleSql && triple(b, i) => {
                triple_quoted(b, i).map(|e| (e, Kind::Literal))
            }
            b'\'' if lex == Lex::Oracle && oracle_q(b, i).is_some() => {
                oracle_q(b, i).map(|e| (e, Kind::Literal))
            }
            b'\'' => {
                let backslash = lex.backslash_strings()
                    || (lex == Lex::Postgres
                        && i > 0
                        && matches!(b[i - 1], b'e' | b'E')
                        && (i < 2 || !is_ident_byte(b[i - 2])));
                quoted(b, i, b'\'', backslash).map(|e| (e, Kind::Literal))
            }
            b'"' => {
                let kind = if lex.dq_is_literal() {
                    Kind::Literal
                } else {
                    Kind::Ident
                };
                let backslash = lex.dq_backslash();
                quoted(b, i, b'"', backslash).map(|e| (e, kind))
            }
            b'`' if lex.backtick_ident() => quoted(b, i, b'`', false).map(|e| (e, Kind::Ident)),
            b'[' if matches!(lex, Lex::Mssql | Lex::Sqlite) => {
                bracketed(b, i).map(|e| (e, Kind::Ident))
            }
            b'$' if lex.dollar_strings() && (i == 0 || !is_ident_byte(b[i - 1])) => {
                dollar_quoted(q, i, &mut wasted).map(|e| (e, Kind::Literal))
            }
            _ => None,
        };
        match found {
            Some((end, kind)) => {
                push(&mut spans, &mut code_start, i..end, kind);
                i = end;
            }
            None => {
                // An opener that walked to the end of the text without
                // finding its close wasted that walk.
                let walked = match c {
                    b'/' if b.get(i + 1) == Some(&b'*') => true,
                    b'\'' | b'"' => true,
                    b'`' => lex.backtick_ident(),
                    b'[' => matches!(lex, Lex::Mssql | Lex::Sqlite),
                    _ => false,
                };
                if walked {
                    wasted = wasted.saturating_add(b.len() - i);
                }
                if wasted > budget {
                    tracing::debug!(
                        bytes = b.len(),
                        "sql_scan: work budget reached, remainder treated as code"
                    );
                    break;
                }
                i += 1;
            }
        }
    }
    if code_start < b.len() {
        spans.push((code_start..b.len(), Kind::Code));
    }
    spans
}

fn triple(b: &[u8], i: usize) -> bool {
    b.get(i + 1) == Some(&b[i]) && b.get(i + 2) == Some(&b[i])
}

/// End of a `'''…'''` / `"""…"""` literal (backslash escapes the next byte).
fn triple_quoted(b: &[u8], start: usize) -> Option<usize> {
    let q = b[start];
    let mut i = start + 3;
    while i < b.len() {
        if b[i] == b'\\' {
            i += 2;
        } else if b[i] == q && triple(b, i) {
            return Some(i + 3);
        } else {
            i += 1;
        }
    }
    None
}

/// End of an Oracle `q'<d>…<d>'` literal whose `'` sits at `start`: the `q`
/// (or `nq`) must not be the tail of a longer word.
fn oracle_q(b: &[u8], start: usize) -> Option<usize> {
    let q_at = |k: usize| b.get(k).is_some_and(|c| matches!(c, b'q' | b'Q'));
    let prefix = if start >= 1 && q_at(start - 1) {
        start - 1
    } else {
        return None;
    };
    let word_start = if prefix >= 1 && matches!(b[prefix - 1], b'n' | b'N') {
        prefix - 1
    } else {
        prefix
    };
    if word_start >= 1 && is_ident_byte(b[word_start - 1]) {
        return None;
    }
    let open = *b.get(start + 1)?;
    if open.is_ascii_whitespace() {
        return None;
    }
    let close = match open {
        b'[' => b']',
        b'(' => b')',
        b'{' => b'}',
        b'<' => b'>',
        c => c,
    };
    let mut i = start + 2;
    while i + 1 < b.len() {
        if b[i] == close && b[i + 1] == b'\'' {
            return Some(i + 2);
        }
        i += 1;
    }
    None
}

fn block_comment(b: &[u8], start: usize, nested: bool) -> Option<usize> {
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < b.len() {
        if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return Some(i);
            }
        } else if nested && b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    None
}

/// End of the `quote`-delimited text starting at `start` (a doubled quote is
/// an escaped one; `backslash` also escapes the next byte).
fn quoted(b: &[u8], start: usize, quote: u8, backslash: bool) -> Option<usize> {
    let mut i = start + 1;
    while i < b.len() {
        match b[i] {
            b'\\' if backslash => i += 2,
            c if c == quote && b.get(i + 1) == Some(&quote) => i += 2,
            c if c == quote => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

fn bracketed(b: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    while i < b.len() {
        if b[i] == b']' {
            if b.get(i + 1) == Some(&b']') {
                i += 2;
                continue;
            }
            return Some(i + 1);
        }
        i += 1;
    }
    None
}

fn dollar_quoted(q: &str, start: usize, wasted: &mut usize) -> Option<usize> {
    let b = q.as_bytes();
    let mut j = start + 1;
    while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
        j += 1;
    }
    if b.get(j) != Some(&b'$') || (j > start + 1 && b[start + 1].is_ascii_digit()) {
        return None;
    }
    let tag = &q[start..=j];
    let end = q[j + 1..].find(tag).map(|p| j + 1 + p + tag.len());
    if end.is_none() {
        *wasted = wasted.saturating_add(q.len() - j);
    }
    end
}

/// `q` with every literal, quoted identifier and comment blanked to spaces
/// (same byte length, so indices still line up).
pub fn mask_non_code(q: &str, lex: Lex) -> String {
    let mut out = String::with_capacity(q.len());
    for (range, kind) in scan(q, lex) {
        if kind == Kind::Code {
            out.push_str(&q[range]);
        } else {
            out.extend(std::iter::repeat_n(' ', range.len()));
        }
    }
    out
}

/// Replace each occurrence of `token` that sits in code (and, when the token
/// ends in an identifier character, is not the prefix of a longer word) with
/// `replacement(n)` for the n-th replacement (0-based). Returns the new text
/// and how many were replaced.
pub fn replace_code_token(
    q: &str,
    token: &str,
    lex: Lex,
    mut replacement: impl FnMut(usize) -> String,
) -> (String, usize) {
    if token.is_empty() {
        return (q.to_owned(), 0);
    }
    let word_end = token.as_bytes().last().is_some_and(|b| is_ident_byte(*b));
    let mut out = String::with_capacity(q.len());
    let mut count = 0usize;
    for (range, kind) in scan(q, lex) {
        let text = &q[range];
        if kind != Kind::Code {
            out.push_str(text);
            continue;
        }
        let mut at = 0usize;
        while let Some(p) = text[at..].find(token) {
            let start = at + p;
            let end = start + token.len();
            let boundary = !word_end
                || text
                    .as_bytes()
                    .get(end)
                    .is_none_or(|b| !is_ident_byte(*b) && *b != b'$');
            out.push_str(&text[at..start]);
            if boundary {
                out.push_str(&replacement(count));
                count += 1;
            } else {
                out.push_str(token);
            }
            at = end;
        }
        out.push_str(&text[at..]);
    }
    (out, count)
}

/// `q` without trailing whitespace, `;` and comments, so it can be embedded as
/// a derived table or a subquery.
pub fn trim_statement(q: &str, lex: Lex) -> &str {
    let mut end = q.len();
    let spans = scan(q, lex);
    for (range, kind) in spans.iter().rev() {
        if range.start >= end {
            continue;
        }
        let slice = &q[range.start..end.min(range.end)];
        match kind {
            Kind::Comment => end = range.start,
            Kind::Code => {
                let mut kept = slice.trim_end_matches(|c: char| c.is_whitespace() || c == ';');
                if lex == Lex::Oracle {
                    kept = strip_sqlplus_slash(kept);
                }
                end = range.start + kept.len();
                if !kept.is_empty() {
                    break;
                }
            }
            _ => break,
        }
    }
    &q[..end]
}

/// Drop a final SQL*Plus terminator (a line holding only `/`) and the blanks
/// and `;` before it.
fn strip_sqlplus_slash(kept: &str) -> &str {
    let (head, last) = match kept.rfind('\n') {
        Some(p) => (&kept[..p], &kept[p + 1..]),
        None => ("", kept),
    };
    if last.trim() == "/" && (kept.contains('\n') || kept.trim() == "/") {
        head.trim_end_matches(|c: char| c.is_whitespace() || c == ';')
    } else {
        kept
    }
}

/// [`trim_statement`] plus a newline, for a query embedded before a closing
/// parenthesis.
pub fn terminate_for_subquery(q: &str, lex: Lex) -> String {
    format!("{}\n", trim_statement(q, lex))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spans_cover_the_text_and_classify_it() {
        let q = "select 'a--b', \"c\" -- tail\n, 1 /* x /* y */ z */ from t";
        let spans = scan(q, Lex::Postgres);
        assert_eq!(spans.iter().map(|(r, _)| r.len()).sum::<usize>(), q.len());
        assert!(
            spans
                .iter()
                .any(|(r, k)| *k == Kind::Literal && &q[r.clone()] == "'a--b'")
        );
        assert!(
            spans
                .iter()
                .any(|(r, k)| *k == Kind::Ident && &q[r.clone()] == "\"c\"")
        );
        assert!(
            spans
                .iter()
                .any(|(r, k)| *k == Kind::Comment && &q[r.clone()] == "-- tail")
        );
        // nested comment is one span for postgres, ends early for mysql
        assert!(
            spans
                .iter()
                .any(|(r, k)| *k == Kind::Comment && q[r.clone()].ends_with("z */"))
        );
    }

    #[test]
    fn dialect_quoting_rules() {
        assert_eq!(mask_non_code("a 'it''s' b", Lex::Postgres), "a         b");
        // backslash escapes: mysql and E-strings only
        assert!(mask_non_code(r"x 'a\'b' y", Lex::Mysql).ends_with(" y"));
        let e = mask_non_code(r"E'a\'b' z", Lex::Postgres);
        assert!(e.ends_with(" z") && !e.contains('b'), "{e}");
        assert!(mask_non_code(r"'a\' z", Lex::Postgres).contains('z'));
        // dollar quoting
        assert_eq!(
            mask_non_code("a $t$ 'x $t$ b", Lex::Postgres),
            format!("a {} b", " ".repeat(10))
        );
        // mysql `--` needs a blank; `#` is a comment
        assert!(mask_non_code("a--b", Lex::Mysql).contains("--b"));
        assert_eq!(mask_non_code("a # c\nb", Lex::Mysql), "a    \nb");
        // brackets
        assert_eq!(mask_non_code("[a]]b] c", Lex::Mssql), "       c");
        // unterminated is left as code
        assert_eq!(mask_non_code("a 'b", Lex::Postgres), "a 'b");
    }

    #[test]
    fn tokens_in_literals_and_comments_are_left_alone() {
        let (out, n) = replace_code_token(
            "where a > @bookmark and b = '@bookmark' -- @bookmark\n and c < @bookmark_old and d > @bookmark",
            "@bookmark",
            Lex::Mssql,
            |i| format!("@P{i}"),
        );
        assert_eq!(n, 2);
        assert!(out.contains("a > @P0") && out.contains("d > @P1"), "{out}");
        assert!(
            out.contains("'@bookmark'") && out.contains("@bookmark_old"),
            "{out}"
        );
    }

    #[test]
    fn a_non_word_token_is_replaced_without_a_boundary_check() {
        let (out, n) = replace_code_token(
            "a >= ${bookmark}x '${bookmark}'",
            "${bookmark}",
            Lex::Postgres,
            |_| "$1".into(),
        );
        assert_eq!((out.as_str(), n), ("a >= $1x '${bookmark}'", 1));
    }

    #[test]
    fn trailing_semicolons_and_comments_are_trimmed() {
        for lex in [
            Lex::Postgres,
            Lex::Mysql,
            Lex::Mssql,
            Lex::Sqlite,
            Lex::Generic,
        ] {
            assert_eq!(trim_statement("select 1 ; -- done\n", lex), "select 1");
            assert_eq!(trim_statement("select 1;;  ", lex), "select 1");
            assert_eq!(
                trim_statement("select '-- not a comment'", lex),
                "select '-- not a comment'"
            );
            assert_eq!(trim_statement("select 1 /* c */;", lex), "select 1");
        }
        assert_eq!(
            terminate_for_subquery("select 1 -- c", Lex::Mysql),
            "select 1\n"
        );
    }

    #[test]
    fn mysql_double_quotes_are_literals_and_others_identifiers() {
        let q = "select \"a\\\"b\", 1";
        let my = scan(q, Lex::Mysql);
        assert!(my.iter().any(|(_, k)| *k == Kind::Literal));
        let pg = scan("select \"a\"", Lex::Postgres);
        assert!(pg.iter().any(|(_, k)| *k == Kind::Ident));
    }

    #[test]
    fn unterminated_block_comment_is_code() {
        let spans = scan("select /* open", Lex::Postgres);
        assert!(spans.iter().all(|(_, k)| *k == Kind::Code));
        // The unterminated outer opener stays code; the closed inner comment
        // after it is still a comment.
        let q = "select /* a /* b */";
        let spans = scan(q, Lex::Postgres);
        assert_eq!(
            spans
                .iter()
                .map(|(r, k)| (&q[r.clone()], *k))
                .collect::<Vec<_>>(),
            vec![("select /* a ", Kind::Code), ("/* b */", Kind::Comment)]
        );
    }

    #[test]
    fn empty_token_replaces_nothing() {
        let (out, n) = replace_code_token("select ?", "", Lex::Postgres, |_| "x".into());
        assert_eq!((out.as_str(), n), ("select ?", 0));
    }

    #[test]
    fn trim_statement_skips_spans_past_the_end() {
        assert_eq!(
            trim_statement("select 1 ; -- c\n;", Lex::Postgres),
            "select 1"
        );
        assert_eq!(trim_statement("select 'a'", Lex::Postgres), "select 'a'");
        assert_eq!(trim_statement("", Lex::Postgres), "");
    }

    #[test]
    fn a_bracketed_identifier_ends_at_a_single_bracket_and_an_unclosed_one_is_not_one() {
        let spans = scan("select [a]]b] from t", Lex::Mssql);
        assert!(
            spans
                .iter()
                .any(|(r, k)| *k == Kind::Ident && r.start == 7 && r.end == 13),
            "{spans:?}"
        );
        let open = "select [never closed";
        assert!(
            scan(open, Lex::Mssql)
                .iter()
                .all(|(_, k)| *k != Kind::Ident),
            "an unterminated bracket is plain code"
        );
    }

    fn literals(q: &str, lex: Lex) -> Vec<&str> {
        scan(q, lex)
            .into_iter()
            .filter(|(_, k)| *k == Kind::Literal)
            .map(|(r, _)| &q[r])
            .collect()
    }

    #[test]
    fn clickhouse_lexing() {
        let l = Lex::ClickHouse;
        assert_eq!(literals(r"select 'a\'--;@bookmark' from t", l).len(), 1);
        assert_eq!(literals("select $$a'b;--$$, $t$x$$y$t$", l).len(), 2);
        assert_eq!(trim_statement("select 1 --c\n", l), "select 1");
        assert_eq!(trim_statement("select 1 # c", l), "select 1");
        assert_eq!(trim_statement("select 1; /* c */ ;", l), "select 1");
        let spans = scan(r#"select "a\"b", `c` from t"#, l);
        assert_eq!(spans.iter().filter(|(_, k)| *k == Kind::Ident).count(), 2);
        // unterminated stays code
        assert!(
            scan("select 'oops", l)
                .iter()
                .all(|(_, k)| *k != Kind::Literal)
        );
    }

    #[test]
    fn oracle_lexing() {
        let l = Lex::Oracle;
        assert_eq!(
            literals("select q'[it's; -- x]' from dual", l),
            vec!["'[it's; -- x]'"]
        );
        assert_eq!(literals("select 'it''s --' from dual", l).len(), 1);
        // a word ending in q is not an alternative quote
        assert_eq!(literals("select seq'x' from dual", l), vec!["'x'"]);
        assert_eq!(literals("select nq'!a'b!' from dual", l).len(), 1);
        assert_eq!(
            trim_statement("select 1 from dual\n/\n", l),
            "select 1 from dual"
        );
        assert_eq!(
            trim_statement("select 1 from dual;\n/", l),
            "select 1 from dual"
        );
        assert_eq!(
            trim_statement("select 1 from dual -- c", l),
            "select 1 from dual"
        );
        // a division is not a terminator
        assert_eq!(
            trim_statement("select 4 /\n 2 from dual", l),
            "select 4 /\n 2 from dual"
        );
    }

    #[test]
    fn googlesql_lexing() {
        let l = Lex::GoogleSql;
        assert_eq!(literals("select \"a;--\", 'b\\'c' from t", l).len(), 2);
        assert_eq!(
            literals("select '''a'--'b''', \"\"\"x\"y\"\"\" from t", l).len(),
            2
        );
        assert_eq!(trim_statement("select 1 # c", l), "select 1");
        assert_eq!(trim_statement("select 1 -- c", l), "select 1");
        let spans = scan("select `a--b` from t", l);
        assert!(spans.iter().any(|(_, k)| *k == Kind::Ident));
    }

    #[test]
    fn redshift_lexing() {
        let l = Lex::Redshift;
        assert_eq!(literals(r"select 'a\'${bookmark}' from t", l).len(), 1);
        // no dollar quoting
        assert!(literals("select $$a$$", l).is_empty());
        assert_eq!(trim_statement("select 1 -- c", l), "select 1");
    }

    #[test]
    fn replace_code_token_respects_the_new_dialects() {
        let (o, n) = replace_code_token(
            "select '@bookmark', @bookmark, @bookmark_old -- @bookmark",
            "@bookmark",
            Lex::ClickHouse,
            |_| "X".into(),
        );
        assert_eq!(n, 1);
        assert_eq!(o, "select '@bookmark', X, @bookmark_old -- @bookmark");
    }

    #[test]
    fn databricks_lexing() {
        let l = Lex::Databricks;
        assert_eq!(literals("select 'a\\'--', \"b;\" from t", l).len(), 2);
        assert_eq!(trim_statement("select 1 -- c", l), "select 1");
        // `#` is not a comment in Spark SQL
        assert_eq!(trim_statement("select 1 # 2", l), "select 1 # 2");
        assert_eq!(trim_statement("select 1 /* a /* b */ c */", l), "select 1");
    }
}
