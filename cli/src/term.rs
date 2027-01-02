//! Text that came from somewhere else (a hub catalog, a feed sender) made safe
//! to print on an operator's terminal (#1190 CLI-CMD-L8, GAP1-L1).

use std::borrow::Cow;

/// Whether `c` could move the cursor, recolour, retitle or reorder the
/// terminal's output: a control character other than a line break or tab, a C1
/// control (U+0080..U+009F, which includes U+0085 NEL and the 8-bit CSI), the
/// Unicode line and paragraph separators, and the bidirectional overrides and
/// isolates.
fn is_unsafe(c: char) -> bool {
    (c.is_control() && c != '\n' && c != '\t')
        || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
}

/// `s` with every [`is_unsafe`] character replaced by a space. Borrowed when
/// nothing needed replacing. `--json` output is never passed through this: it
/// is escaped by the serializer and must stay byte-exact.
pub fn safe(s: &str) -> Cow<'_, str> {
    if !s.chars().any(is_unsafe) {
        return Cow::Borrowed(s);
    }
    Cow::Owned(
        s.chars()
            .map(|c| if is_unsafe(c) { ' ' } else { c })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::safe;

    #[test]
    fn escape_sequences_c1_separators_and_bidi_overrides_are_replaced() {
        assert_eq!(safe("ok\nline\ttab"), "ok\nline\ttab");
        assert!(matches!(safe("plain"), std::borrow::Cow::Borrowed(_)));
        assert_eq!(safe("a\x1b]0;title\x07b"), "a ]0;title b");
        assert_eq!(safe("a\u{9b}31mb"), "a 31mb");
        assert_eq!(safe("a\u{85}b\u{2028}c\u{2029}d"), "a b c d");
        assert_eq!(safe("a\u{202E}cba\u{2066}x"), "a cba x");
        assert_eq!(safe("cr\roverwrite"), "cr overwrite");
    }
}
