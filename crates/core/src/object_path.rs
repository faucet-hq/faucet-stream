//! The one way to turn an object key or prefix from a config into the
//! [`object_store::path::Path`] the store client is given.
//!
//! `Path::from(&str)` **percent-encodes** `%`, `#`, `[`, `~`, `?`, `*` and
//! other characters, and the store client then encodes the result again, so
//! the key on the wire is not the key that was configured (`a%b` becomes
//! `a%25b`): an object written under one name is looked up under another and
//! a listing of a prefix containing such a character lists a different (often
//! empty) directory, so a read reports success with zero rows. `Path::parse`
//! keeps those characters raw, which is what the store expects.
//!
//! Every connector that hands a user-derived key or prefix to an object store
//! goes through [`object_path`]; `crates/core/tests/object_path_scan.rs` fails on a
//! `Path::from(` of a non-literal anywhere else.

use object_store::path::Path;

/// `key` as the store's path, keeping every character raw.
///
/// A key `Path::parse` refuses (an empty segment such as `a//b`, a `.` or
/// `..` segment, or a control character) falls back to the encoding
/// constructor, which is what every caller used before: it cannot round-trip
/// the raw key, but such keys are not addressable through `object_store`
/// anyway. It never errors.
///
/// ```
/// let p = faucet_core::object_path("dir/a%b#c[1]~?.parquet");
/// assert_eq!(p.as_ref(), "dir/a%b#c[1]~?.parquet");
/// ```
pub fn object_path(key: &str) -> Path {
    Path::parse(key).unwrap_or_else(|_| Path::from(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn special_characters_round_trip_raw() {
        for key in ["a%b/c#d[e]~?*", "dir/a b.csv", "p/100%/x", "d/é/ü.json"] {
            assert_eq!(object_path(key).as_ref(), key, "{key}");
        }
        // The encoding constructor is what made these keys unreachable.
        assert_ne!(Path::from("a%b").as_ref(), "a%b");
    }

    #[test]
    fn a_key_parse_refuses_falls_back_instead_of_failing() {
        for key in ["a//b", "a/../b", "./a", "a\u{1}b"] {
            assert_eq!(object_path(key), Path::from(key), "{key:?}");
        }
    }

    #[test]
    fn a_trailing_slash_prefix_and_the_empty_key_are_accepted() {
        assert_eq!(object_path("dir/").as_ref(), "dir");
        assert_eq!(object_path("").as_ref(), "");
    }
}
