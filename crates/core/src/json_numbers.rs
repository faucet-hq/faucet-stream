//! Exact handling of numbers inside JSON text read from a database column.
//!
//! A `serde_json::Value` holds every non-integer (and every integer beyond
//! `u64`/`i64`) as an `f64`, so a JSON document with a number of more than
//! about 17 significant digits would silently lose digits on the way through.
//! [`parse_json_exact`] checks every number token of the *source text* and
//! either refuses the document or keeps such a number as an exact string,
//! per [`JsonBigNumbers`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What to do with a number inside a JSON / JSONB column that a 64-bit float
/// cannot hold exactly.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum JsonBigNumbers {
    /// Fail the read with an error naming the column (default): no silent
    /// rounding.
    #[default]
    Fail,
    /// Emit that number as a JSON string holding its exact digits.
    String,
}

/// An inexact number found in a JSON document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InexactNumber {
    /// The number's text as it appears in the document.
    pub text: String,
}

impl InexactNumber {
    /// The leading digits, for an error message.
    pub fn preview(&self) -> String {
        let mut p: String = self.text.chars().take(24).collect();
        if self.text.chars().count() > 24 {
            p.push('…');
        }
        p
    }
}

/// `(negative, significant digits, exponent)` with `value = digits × 10^exp`,
/// digits stripped of leading and trailing zeros (`("", 0)` for zero).
/// The allocating form of [`Normal`], kept as the reference the tests compare
/// it with.
#[cfg(test)]
fn normalize(text: &str) -> Option<(bool, String, i64)> {
    let (neg, rest) = match text.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, text),
    };
    let (mantissa, exp) = match rest.find(['e', 'E']) {
        Some(i) => (&rest[..i], rest[i + 1..].parse::<i64>().ok()?),
        None => (rest, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut digits = format!("{int}{frac}");
    let mut exp = exp.checked_sub(frac.len() as i64)?;
    let trimmed = digits.trim_start_matches('0').len();
    digits.drain(..digits.len() - trimmed);
    while digits.ends_with('0') {
        digits.pop();
        exp += 1;
    }
    if digits.is_empty() {
        return Some((false, String::new(), 0));
    }
    Some((neg, digits, exp))
}

/// [`normalize`] without building a string: the significant digits of a
/// number as two slices of its text (integer part, fraction part) with the
/// leading zeros skipped and the trailing zeros cut, so two numbers compare by
/// walking their digits.
struct Normal<'a> {
    negative: bool,
    int: &'a [u8],
    frac: &'a [u8],
    /// Digits to skip at the start of `int` ++ `frac`.
    lead: usize,
    /// Digits of `int` ++ `frac` after the leading zeros and before the
    /// trailing zeros.
    len: usize,
    exp: i64,
}

impl<'a> Normal<'a> {
    /// Exactly the inputs [`normalize`] accepts, with the same value.
    fn of(text: &'a str) -> Option<Self> {
        let (negative, rest) = match text.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, text),
        };
        let (mantissa, exp) = match rest.find(['e', 'E']) {
            Some(i) => (&rest[..i], rest[i + 1..].parse::<i64>().ok()?),
            None => (rest, 0),
        };
        let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if int.is_empty() || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
            return None;
        }
        let exp = exp.checked_sub(frac.len() as i64)?;
        let (int, frac) = (int.as_bytes(), frac.as_bytes());
        let total = int.len() + frac.len();
        let digit = |i: usize| {
            if i < int.len() {
                int[i]
            } else {
                frac[i - int.len()]
            }
        };
        let mut lead = 0;
        while lead < total && digit(lead) == b'0' {
            lead += 1;
        }
        if lead == total {
            // Zero: no sign, no exponent.
            return Some(Self {
                negative: false,
                int: &[],
                frac: &[],
                lead: 0,
                len: 0,
                exp: 0,
            });
        }
        let mut end = total;
        while digit(end - 1) == b'0' {
            end -= 1;
        }
        Some(Self {
            negative,
            int,
            frac,
            lead,
            len: end - lead,
            exp: exp + (total - end) as i64,
        })
    }

    fn digits(&self) -> impl Iterator<Item = u8> + '_ {
        self.int
            .iter()
            .chain(self.frac)
            .copied()
            .skip(self.lead)
            .take(self.len)
    }

    fn same_value(&self, other: &Self) -> bool {
        self.negative == other.negative
            && self.exp == other.exp
            && self.len == other.len
            && self.digits().eq(other.digits())
    }
}

/// A fixed stack buffer that implements [`std::fmt::Write`].
struct Stack {
    buf: [u8; 48],
    len: usize,
}

impl std::fmt::Write for Stack {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        self.buf
            .get_mut(self.len..end)
            .ok_or(std::fmt::Error)?
            .copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// Whether the number `text` survives conversion to a JSON `Value` exactly:
/// an `i64` / `u64`, or an `f64` whose shortest form has the same value.
///
/// The value is the one `serde_json` itself produces, not `str::parse`'s:
/// without its `float_roundtrip` feature serde_json rounds some 16–17 digit
/// numbers one ULP away from the correctly rounded float (#862 M-008).
pub fn is_exact(text: &str) -> bool {
    if short_plain_decimal(text) {
        return true;
    }
    if text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok() {
        return true;
    }
    let Ok(Value::Number(n)) = serde_json::from_str::<Value>(text) else {
        return false;
    };
    // The text `n.to_string()` gives, written to the stack; a number whose
    // text does not fit (none does for an `f64`) takes the allocating path.
    let mut shown = Stack {
        buf: [0; 48],
        len: 0,
    };
    let Some(exact) = Normal::of(text) else {
        return false;
    };
    let fitted = std::fmt::write(&mut shown, format_args!("{n}"))
        .ok()
        .and_then(|()| std::str::from_utf8(&shown.buf[..shown.len]).ok());
    match fitted {
        Some(t) => Normal::of(t).is_some_and(|m| exact.same_value(&m)),
        None => Normal::of(&n.to_string()).is_some_and(|m| exact.same_value(&m)),
    }
}

/// `-?d+(.d+)?` with at most 15 digits: every such decimal round-trips through
/// an `f64`, so the common case skips the parse.
fn short_plain_decimal(text: &str) -> bool {
    let body = text.strip_prefix('-').unwrap_or(text);
    let (int, frac) = body.split_once('.').unwrap_or((body, "1"));
    !int.is_empty()
        && !frac.is_empty()
        && int.len() + frac.len() <= 15
        && int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
}

/// Calls `found` with the byte range of every number token in JSON `text`
/// (outside strings), in order.
fn for_each_number_token(text: &str, mut found: impl FnMut(std::ops::Range<usize>)) {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && matches!(bytes[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                found(start..i);
            }
            _ => i += 1,
        }
    }
}

/// Byte ranges of the number tokens in JSON `text` (outside strings).
#[cfg(test)]
fn number_tokens(text: &str) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    for_each_number_token(text, |r| out.push(r));
    out
}

/// Parse JSON `text`, applying `mode` to every number a `Value` cannot hold
/// exactly. Returns the value and the inexact numbers found; under
/// [`JsonBigNumbers::Fail`] a document with any is an `Err` carrying them.
pub fn parse_json_exact(
    text: &str,
    mode: JsonBigNumbers,
) -> Result<(Value, Vec<InexactNumber>), JsonNumberError> {
    let mut inexact: Vec<std::ops::Range<usize>> = Vec::new();
    for_each_number_token(text, |r| {
        if !is_exact(&text[r.clone()]) {
            inexact.push(r);
        }
    });
    if inexact.is_empty() {
        return serde_json::from_str(text)
            .map(|v| (v, Vec::new()))
            .map_err(|e| JsonNumberError::Invalid(e.to_string()));
    }
    let found: Vec<InexactNumber> = inexact
        .iter()
        .map(|r| InexactNumber {
            text: text[r.clone()].to_string(),
        })
        .collect();
    if mode == JsonBigNumbers::Fail {
        return Err(JsonNumberError::Inexact(found));
    }
    let mut rewritten = String::with_capacity(text.len() + 2 * inexact.len());
    let mut last = 0;
    for r in &inexact {
        rewritten.push_str(&text[last..r.start]);
        rewritten.push('"');
        rewritten.push_str(&text[r.clone()]);
        rewritten.push('"');
        last = r.end;
    }
    rewritten.push_str(&text[last..]);
    serde_json::from_str(&rewritten)
        .map(|v| (v, found))
        .map_err(|e| JsonNumberError::Invalid(e.to_string()))
}

/// Why [`parse_json_exact`] refused a document.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JsonNumberError {
    /// Numbers a `Value` cannot hold exactly, under [`JsonBigNumbers::Fail`].
    #[error(
        "{} number(s) cannot be held exactly, first {}",
        .0.len(),
        .0.first().map(InexactNumber::preview).unwrap_or_default()
    )]
    Inexact(Vec<InexactNumber>),
    /// The text is not valid JSON.
    #[error("invalid JSON: {0}")]
    Invalid(String),
}

impl std::fmt::Display for InexactNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} cannot be held exactly", self.preview())
    }
}

impl std::error::Error for InexactNumber {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `is_exact` as it was before the digit comparison stopped allocating.
    fn is_exact_reference(text: &str) -> bool {
        if short_plain_decimal(text) {
            return true;
        }
        if text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok() {
            return true;
        }
        let Ok(Value::Number(n)) = serde_json::from_str::<Value>(text) else {
            return false;
        };
        let exact = normalize(text);
        exact.is_some() && exact == normalize(&n.to_string())
    }

    /// G-CORE-A-L10: the non-allocating exactness check answers as the
    /// allocating one for random decimal, exponent and malformed tokens, and
    /// `Normal` agrees with `normalize` on value.
    #[test]
    fn the_stack_comparison_equals_the_allocating_reference() {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        let digits = |n: &mut dyn FnMut() -> usize, len: usize| -> String {
            (0..len)
                .map(|_| char::from(b'0' + (n() % 10) as u8))
                .collect()
        };
        let mut checked = 0;
        for _ in 0..60_000 {
            let mut t = String::new();
            if next() % 4 == 0 {
                t.push('-');
            }
            let il = 1 + next() % 12;
            t.push_str(&digits(&mut next, il));
            if next() % 2 == 0 {
                t.push('.');
                let fl = next() % 14;
                t.push_str(&digits(&mut next, fl));
                if next() % 5 == 0 {
                    t.push_str("0000");
                }
            }
            match next() % 6 {
                0 => {
                    t.push(if next() % 2 == 0 { 'e' } else { 'E' });
                    match next() % 3 {
                        0 => t.push('-'),
                        1 => t.push('+'),
                        _ => {}
                    }
                    let el = 1 + next() % 3;
                    t.push_str(&digits(&mut next, el));
                }
                1 if next() % 7 == 0 => t.push('x'),
                _ => {}
            }
            assert_eq!(is_exact(&t), is_exact_reference(&t), "{t}");
            match (Normal::of(&t), normalize(&t)) {
                (None, None) => {}
                (Some(n), Some((neg, d, e))) => {
                    assert_eq!(n.negative, neg, "{t}");
                    assert_eq!(n.exp, e, "{t}");
                    assert_eq!(String::from_utf8(n.digits().collect()).unwrap(), d, "{t}");
                }
                (a, b) => panic!("{t}: {:?} vs {b:?}", a.is_some()),
            }
            checked += 1;
        }
        assert_eq!(checked, 60_000);
        for t in [
            "",
            "-",
            ".",
            "1.",
            ".5",
            "1e",
            "1e+",
            "0e5",
            "-0.0",
            "-0e-3",
            "00.100",
            "1E400",
            "9007199254740993",
            "9007199254740993.0",
            "0.1000000000000000055511151231257827",
            "1.7976931348623157e308",
            "5e-324",
            "4.9e-324",
        ] {
            assert_eq!(is_exact(t), is_exact_reference(t), "{t:?}");
        }
    }

    /// The token walk finds the same ranges through the callback as through
    /// the collected list the parser used to build, strings skipped.
    #[test]
    fn number_tokens_skip_strings() {
        let text = r#"{"a": 1.5, "b": "2 3", "c": [-4e+2, 5]}"#;
        let got: Vec<&str> = number_tokens(text).into_iter().map(|r| &text[r]).collect();
        assert_eq!(got, ["1.5", "-4e+2", "5"]);
    }

    #[test]
    fn errors_render_a_message() {
        let n = InexactNumber {
            text: "123456789012345678901234567890".into(),
        };
        assert_eq!(
            n.to_string(),
            "123456789012345678901234… cannot be held exactly"
        );
        let e = JsonNumberError::Inexact(vec![n.clone(), n]);
        assert!(
            e.to_string()
                .starts_with("2 number(s) cannot be held exactly, first 1234"),
            "{e}"
        );
        assert_eq!(
            JsonNumberError::Invalid("eof".into()).to_string(),
            "invalid JSON: eof"
        );
        let _: &dyn std::error::Error = &e;
    }

    #[test]
    fn exactness_follows_the_float_serde_json_produces() {
        for text in [
            "1.0715660391465826e-75",
            "-1.81996730402717e-179",
            "-1.603964615428183e143",
            "-9.643915712060552e-234",
            "1.5860846119992697e-265",
            "2.2250738585072011e-308",
        ] {
            let parsed = parse_json_exact(text, JsonBigNumbers::String).unwrap().0;
            match &parsed {
                Value::Number(n) => {
                    assert!(is_exact(text), "{text}");
                    assert_eq!(normalize(&n.to_string()), normalize(text), "{text}");
                }
                Value::String(s) => {
                    assert!(!is_exact(text), "{text}");
                    assert_eq!(s, text);
                }
                other => panic!("{text} parsed to {other}"),
            }
        }
    }

    #[test]
    fn exactness_compares_decimal_values() {
        for exact in [
            "0",
            "-0",
            "1",
            "1.50",
            "0.1",
            "1e2",
            "1E-2",
            "9007199254740993",
            "18446744073709551615",
            "-9223372036854775808",
            "123.456",
            "1e300",
        ] {
            assert!(is_exact(exact), "{exact}");
        }
        for inexact in [
            "12345678901234567890.123",
            "18446744073709551616",
            "0.12345678901234567891",
            "1e400",
            "-",
        ] {
            assert!(!is_exact(inexact), "{inexact}");
        }
        assert!(short_plain_decimal("-123456789.12345"));
        assert!(!short_plain_decimal("1234567890.123456"));
        assert!(!short_plain_decimal("1."));
        assert!(!short_plain_decimal("-"));
        assert!(!short_plain_decimal("1e5"));
        assert_eq!(normalize("1.2e"), None);
        assert_eq!(normalize("."), None);
        assert_eq!(normalize("0.000"), Some((false, String::new(), 0)));
        assert_eq!(normalize("-1.50"), Some((true, "15".to_string(), -1)));
    }

    #[test]
    fn documents_fail_or_keep_big_numbers_as_strings() {
        let doc = r#"{"a": 12345678901234567890.123, "s": "9.99999999999999999999 in a string", "b": [1, 2.5], "e": "\"q\\" }"#;
        let failed = parse_json_exact(doc, JsonBigNumbers::Fail);
        assert!(matches!(
            &failed,
            Err(JsonNumberError::Inexact(found))
                if found.len() == 1 && found[0].preview() == "12345678901234567890.123"
        ));
        let (v, found) = parse_json_exact(doc, JsonBigNumbers::String).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(v["a"], json!("12345678901234567890.123"));
        assert_eq!(v["b"], json!([1, 2.5]));
        let (v, found) = parse_json_exact("[1.5]", JsonBigNumbers::Fail).unwrap();
        assert!(found.is_empty());
        assert_eq!(v, json!([1.5]));
        assert!(matches!(
            parse_json_exact("{", JsonBigNumbers::Fail),
            Err(JsonNumberError::Invalid(_))
        ));
        assert!(matches!(
            parse_json_exact("[1e400,", JsonBigNumbers::String),
            Err(JsonNumberError::Invalid(_))
        ));
        let long = InexactNumber {
            text: "1".repeat(30),
        };
        assert!(long.preview().ends_with('…'));
    }
}
