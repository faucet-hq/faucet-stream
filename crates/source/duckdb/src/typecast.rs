//! Rewriting a DuckDB type so every leaf Arrow cannot carry exactly becomes
//! `VARCHAR` (R221).
//!
//! DuckDB's Arrow export has no unsigned 128-bit type and exports `BIT`,
//! `BIGNUM` and `TIMETZ` lossily, and it does so for the same types *inside*
//! `STRUCT` / `LIST` / `MAP` / `UNION` / array children. The projection casts a
//! column with `CAST(col AS <target>)`, where `<target>` is the column's type
//! with each lossy leaf replaced by `VARCHAR`; DuckDB performs the nested
//! casts. `HUGEINT` is lossy only when nested (±(2^127-1) exceeds Arrow's
//! `Decimal128(38, 0)`); a top-level `HUGEINT` keeps its own exact path.

/// Leaves whose Arrow export is lossy at any depth.
const LOSSY: &[&str] = &[
    "UHUGEINT",
    "BIT",
    "BITSTRING",
    "BIGNUM",
    "VARINT",
    "TIMETZ",
    "TIME WITH TIME ZONE",
];

/// `duck_type` with each lossy leaf replaced by `VARCHAR`: `Ok(None)` when
/// nothing needs casting, `Ok(Some(target))` otherwise, and `Err` when the text
/// is not a type this parser understands.
pub fn text_cast_target(duck_type: &str) -> Result<Option<String>, String> {
    let mut p = Parser {
        s: duck_type,
        pos: 0,
    };
    let (out, changed) = p.parse_type(0)?;
    p.skip_ws();
    if p.pos != p.s.len() {
        return Err(format!("unexpected text at offset {}", p.pos));
    }
    Ok(changed.then_some(out))
}

struct Parser<'a> {
    s: &'a str,
    pos: usize,
}

impl Parser<'_> {
    fn rest(&self) -> &str {
        &self.s[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn skip_ws(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.bump();
        }
    }

    fn expect(&mut self, c: char) -> Result<(), String> {
        self.skip_ws();
        if self.bump() == Some(c) {
            Ok(())
        } else {
            Err(format!("expected '{c}' at offset {}", self.pos))
        }
    }

    /// A type: base name, optional `(...)`, then any `[]` / `[N]` suffixes.
    /// `depth` > 0 means the type is a child of another one.
    fn parse_type(&mut self, depth: usize) -> Result<(String, bool), String> {
        if depth > 64 {
            return Err("type nested too deeply".into());
        }
        self.skip_ws();
        let start = self.pos;
        while let Some(c) = self.peek() {
            if matches!(c, '(' | '[' | ',' | ')') {
                break;
            }
            self.bump();
        }
        let base = self.s[start..self.pos].trim().to_string();
        if base.is_empty() {
            return Err(format!("missing type name at offset {start}"));
        }
        let upper = base.to_ascii_uppercase();
        let mut changed = false;
        let mut out;
        let has_args = self.peek() == Some('(');
        if has_args {
            self.bump();
            out = format!("{base}(");
            match upper.as_str() {
                "STRUCT" | "UNION" => {
                    let mut first = true;
                    loop {
                        self.skip_ws();
                        if self.peek() == Some(')') {
                            break;
                        }
                        if !first {
                            self.expect(',')?;
                            out.push_str(", ");
                        }
                        first = false;
                        let name = self.parse_field_name()?;
                        let (ty, c) = self.parse_type(depth + 1)?;
                        changed |= c;
                        out.push_str(&format!("{name} {ty}"));
                    }
                }
                "MAP" => {
                    let (k, ck) = self.parse_type(depth + 1)?;
                    self.expect(',')?;
                    let (v, cv) = self.parse_type(depth + 1)?;
                    changed |= ck | cv;
                    out.push_str(&format!("{k}, {v}"));
                }
                "ENUM" => out.push_str(&self.copy_balanced()?),
                _ => out.push_str(&self.copy_balanced()?),
            }
            self.expect(')')?;
            out.push(')');
        } else {
            out = base.clone();
        }
        let mut suffixed = false;
        while self.peek() == Some('[') {
            suffixed = true;
            let from = self.pos;
            while self.peek().is_some_and(|c| c != ']') {
                self.bump();
            }
            if self.bump() != Some(']') {
                return Err(format!("unterminated '[' at offset {from}"));
            }
            out.push_str(&self.s[from..self.pos]);
        }
        let nested = depth > 0 || suffixed;
        if !has_args && (LOSSY.contains(&upper.as_str()) || (nested && upper == "HUGEINT")) {
            out = format!("VARCHAR{}", &out[base.len()..]);
            changed = true;
        }
        Ok((out, changed))
    }

    /// A struct / union field name: `"quoted"` (with `""` escapes) or a bare
    /// word. Returned as written.
    fn parse_field_name(&mut self) -> Result<String, String> {
        self.skip_ws();
        let start = self.pos;
        if self.peek() == Some('"') {
            self.bump();
            loop {
                match self.bump() {
                    Some('"') if self.peek() == Some('"') => {
                        self.bump();
                    }
                    Some('"') => break,
                    Some(_) => {}
                    None => return Err("unterminated quoted field name".into()),
                }
            }
        } else {
            while self.peek().is_some_and(|c| !c.is_whitespace()) {
                self.bump();
            }
        }
        if self.pos == start {
            return Err(format!("missing field name at offset {start}"));
        }
        Ok(self.s[start..self.pos].to_string())
    }

    /// Copy balanced text up to (not including) the closing `)`, honouring
    /// single-quoted strings.
    fn copy_balanced(&mut self) -> Result<String, String> {
        let start = self.pos;
        let mut depth = 0usize;
        while let Some(c) = self.peek() {
            match c {
                '\'' => {
                    self.bump();
                    loop {
                        match self.bump() {
                            Some('\'') if self.peek() == Some('\'') => {
                                self.bump();
                            }
                            Some('\'') => break,
                            Some(_) => {}
                            None => return Err("unterminated string".into()),
                        }
                    }
                    continue;
                }
                '(' => depth += 1,
                ')' if depth == 0 => break,
                ')' => depth -= 1,
                _ => {}
            }
            self.bump();
        }
        Ok(self.s[start..self.pos].to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(t: &str) -> Option<String> {
        text_cast_target(t).unwrap()
    }

    #[test]
    fn scalars_are_cast_only_when_lossy() {
        assert_eq!(target("UHUGEINT").as_deref(), Some("VARCHAR"));
        assert_eq!(target("TIME WITH TIME ZONE").as_deref(), Some("VARCHAR"));
        assert_eq!(target("bit").as_deref(), Some("VARCHAR"));
        assert_eq!(target("INTEGER"), None);
        assert_eq!(target("DECIMAL(18,3)"), None);
        assert_eq!(target("TIMESTAMP WITH TIME ZONE"), None);
        // a top-level HUGEINT keeps its own exact path
        assert_eq!(target("HUGEINT"), None);
    }

    #[test]
    fn nested_leaves_are_replaced_in_place() {
        assert_eq!(
            target("STRUCT(a UHUGEINT, b INTEGER)").as_deref(),
            Some("STRUCT(a VARCHAR, b INTEGER)")
        );
        assert_eq!(target("UHUGEINT[]").as_deref(), Some("VARCHAR[]"));
        assert_eq!(target("TIMETZ[3]").as_deref(), Some("VARCHAR[3]"));
        assert_eq!(target("HUGEINT[]").as_deref(), Some("VARCHAR[]"));
        assert_eq!(
            target("MAP(VARCHAR, STRUCT(t TIME WITH TIME ZONE))").as_deref(),
            Some("MAP(VARCHAR, STRUCT(t VARCHAR))")
        );
        assert_eq!(
            target("UNION(x BIGNUM, y INTEGER)[]").as_deref(),
            Some("UNION(x VARCHAR, y INTEGER)[]")
        );
        assert_eq!(
            target("STRUCT(\"a b\" STRUCT(c HUGEINT))").as_deref(),
            Some("STRUCT(\"a b\" STRUCT(c VARCHAR))")
        );
    }

    #[test]
    fn field_names_that_look_like_types_are_not_cast() {
        assert_eq!(target("STRUCT(\"bit\" INTEGER)"), None);
        assert_eq!(target("STRUCT(bit INTEGER, uhugeint VARCHAR)"), None);
        assert_eq!(
            target("STRUCT(\"uhugeint\" UHUGEINT)").as_deref(),
            Some("STRUCT(\"uhugeint\" VARCHAR)")
        );
        assert_eq!(target("ENUM('bit', 'timetz')"), None);
    }

    #[test]
    fn unparsable_text_is_an_error() {
        assert!(text_cast_target("STRUCT(a").is_err());
        assert!(text_cast_target("MAP(VARCHAR)").is_err());
        assert!(text_cast_target("").is_err());
        assert!(text_cast_target("INTEGER)").is_err());
    }

    #[test]
    fn generated_nesting_never_panics_and_replaces_exactly_the_lossy_leaves() {
        // Deterministic pseudo-random type texts built from the grammar.
        let leaves = [
            "INTEGER",
            "VARCHAR",
            "UHUGEINT",
            "BIT",
            "TIMETZ",
            "HUGEINT",
            "DECIMAL(10,2)",
        ];
        let mut seed = 0x2545F4914F6CDD1Du64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        fn build(depth: usize, next: &mut impl FnMut() -> u64, leaves: &[&str]) -> String {
            let pick = next() as usize;
            if depth == 0 {
                return leaves[pick % leaves.len()].to_string();
            }
            match pick % 5 {
                0 => format!("{}[]", build(depth - 1, next, leaves)),
                1 => format!(
                    "STRUCT(f1 {}, f2 {})",
                    build(depth - 1, next, leaves),
                    build(depth - 1, next, leaves)
                ),
                2 => format!("MAP(VARCHAR, {})", build(depth - 1, next, leaves)),
                3 => format!("UNION(u1 {}, u2 INTEGER)", build(depth - 1, next, leaves)),
                _ => build(depth - 1, next, leaves),
            }
        }
        for _ in 0..500 {
            let ty = build(3, &mut next, &leaves);
            let got = text_cast_target(&ty).unwrap_or_else(|e| panic!("{ty}: {e}"));
            let upper = ty.to_ascii_uppercase();
            let lossy = ["UHUGEINT", "BIT", "TIMETZ"].iter().any(|l| {
                upper.match_indices(l).any(|(i, _)| {
                    let before = upper[..i].chars().next_back();
                    let after = upper[i + l.len()..].chars().next();
                    !before.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
                        && !after.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
                })
            }) || ty != "HUGEINT"
                && upper.contains("HUGEINT")
                && upper.replace("UHUGEINT", "").contains("HUGEINT");
            match got {
                Some(t) => {
                    assert!(lossy, "{ty} -> {t}");
                    assert!(!t.to_ascii_uppercase().contains("UHUGEINT"), "{t}");
                    assert!(!t.to_ascii_uppercase().contains("TIMETZ"), "{t}");
                }
                None => assert!(!lossy, "{ty} was left unchanged"),
            }
        }
    }

    #[test]
    fn malformed_types_are_refused_with_a_reason() {
        let deep = format!("{}INTEGER{}", "STRUCT(a ".repeat(70), ")".repeat(70));
        assert!(text_cast_target(&deep).is_err());
        assert!(
            text_cast_target("INTEGER[")
                .unwrap_err()
                .contains("unterminated '['")
        );
        assert!(
            text_cast_target("STRUCT(\"abc")
                .unwrap_err()
                .contains("unterminated quoted")
        );
        assert!(text_cast_target("STRUCT(\"a\"\"b\" INTEGER)").is_ok());
        assert!(text_cast_target("STRUCT( )").is_ok());
        assert!(text_cast_target("ENUM('a''b', 'c')").is_ok());
        assert!(
            text_cast_target("ENUM('a")
                .unwrap_err()
                .contains("unterminated string")
        );
        assert!(text_cast_target("DECIMAL(10, (2))").is_ok());
        assert!(text_cast_target("").is_err());
        assert!(text_cast_target("INTEGER)").is_err());
    }

    #[test]
    fn a_nested_hugeint_is_cast_but_a_top_level_one_is_not() {
        assert_eq!(target("HUGEINT"), None);
        assert_eq!(target("HUGEINT[]").as_deref(), Some("VARCHAR[]"));
        assert_eq!(target("HUGEINT[3]").as_deref(), Some("VARCHAR[3]"));
    }
}
