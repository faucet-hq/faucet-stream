//! Configuration loading utilities.
//!
//! Helpers for loading any `Deserialize`-able config struct from JSON files
//! or environment variables.
//!
//! # JSON file
//!
//! ```rust,no_run
//! use faucet_core::config::load_json;
//! # #[derive(serde::Deserialize)] struct MyConfig { url: String }
//! let config: MyConfig = load_json("config.json").unwrap();
//! ```
//!
//! # Environment variables
//!
//! ```rust,no_run
//! use faucet_core::config::load_env;
//! # #[derive(serde::Deserialize)] struct MyConfig { url: String }
//! // Reads MYAPP_URL, MYAPP_BATCH_SIZE, etc.
//! let config: MyConfig = load_env("MYAPP").unwrap();
//! ```
//!
//! # `.env` file + environment variables
//!
//! ```rust,no_run
//! use faucet_core::config::load_env_file;
//! # #[derive(serde::Deserialize)] struct MyConfig { url: String }
//! // Loads .env file, then reads MYAPP_URL, MYAPP_BATCH_SIZE, etc.
//! let config: MyConfig = load_env_file(".env", "MYAPP").unwrap();
//! ```

use crate::error::FaucetError;
use serde::de::DeserializeOwned;
use std::path::Path;

mod env;

/// Load a config struct from a JSON file.
///
/// The file contents are read and deserialized into `T`.
pub fn load_json<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<T, FaucetError> {
    let path = path.as_ref();
    let contents = std::fs::read_to_string(path).map_err(|e| {
        FaucetError::Config(format!(
            "failed to read config file '{}': {e}",
            path.display()
        ))
    })?;
    serde_json::from_str(&contents).map_err(|e| {
        FaucetError::Config(format!(
            "failed to parse JSON config from '{}': {e}",
            path.display()
        ))
    })
}

/// Load a config struct from environment variables with a prefix.
///
/// Environment variable names are formed by uppercasing the field name
/// and prepending the prefix with an underscore separator.
/// For example, with prefix `"BQ"` and a field `project_id`, the env
/// var `BQ_PROJECT_ID` is read.
///
/// The struct is read flat: each field is one variable, holding a number,
/// boolean, unit enum variant, string, or a comma-separated list.
pub fn load_env<T: DeserializeOwned>(prefix: &str) -> Result<T, FaucetError> {
    env::from_vars(&format!("{prefix}_"), std::env::vars_os())
        .map_err(|e| FaucetError::Config(format!("failed to load config from env vars: {e}")))
}

/// Refuse a connection-pool size of zero: a pool with no permits waits out
/// its acquire timeout on every checkout, so the run would stall for 30 s
/// before failing with an unhelpful error. Call it from the `validate()` of
/// every pool-backed connector config, naming the connector and the field.
///
/// ```
/// assert!(faucet_core::config::validate_pool_size("postgres", "max_connections", 0).is_err());
/// assert!(faucet_core::config::validate_pool_size("postgres", "max_connections", 1).is_ok());
/// ```
pub fn validate_pool_size(connector: &str, field: &str, size: u32) -> Result<(), FaucetError> {
    if size == 0 {
        return Err(FaucetError::Config(format!(
            "{connector}: `{field}` must be at least 1"
        )));
    }
    Ok(())
}

/// Load a `.env` file into the process environment, then deserialize
/// a config struct from environment variables with a prefix.
///
/// This combines `dotenvy` (for `.env` file loading) with [`load_env`]
/// (for struct deserialization from env vars).
///
/// The `.env` file is loaded first, setting any variables that aren't
/// already set in the environment. Then [`load_env`] is called.
pub fn load_env_file<T: DeserializeOwned>(
    env_path: impl AsRef<Path>,
    prefix: &str,
) -> Result<T, FaucetError> {
    let env_path = env_path.as_ref();
    dotenvy::from_path(env_path).map_err(|e| {
        FaucetError::Config(format!(
            "failed to load .env file '{}': {e}",
            env_path.display()
        ))
    })?;
    load_env(prefix)
}

/// Serde helper module for serializing `Duration` as seconds (u64).
///
/// Use with `#[serde(with = "faucet_core::config::duration_secs")]` on
/// `std::time::Duration` fields.
pub mod duration_secs {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(duration.as_secs())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        let secs = u64::deserialize(deserializer)?;
        Ok(Duration::from_secs(secs))
    }
}

/// Serde helper for optional Duration fields.
pub mod duration_secs_option {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(
        duration: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match duration {
            Some(d) => serializer.serialize_some(&d.as_secs()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        let opt = Option::<u64>::deserialize(deserializer)?;
        Ok(opt.map(Duration::from_secs))
    }
}

/// Serde helper for `reqwest::Method` fields: a string such as `"POST"`. A
/// standard method name is accepted in any case (`post`, `Post`), as the docs
/// show it; a custom extension method keeps the case it was written in.
pub mod http_method {
    use serde::{Deserialize, Deserializer, Serializer};

    const STANDARD: [&str; 9] = [
        "GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "CONNECT", "PATCH", "TRACE",
    ];

    /// Serialize as the method's name.
    pub fn serialize<S: Serializer>(method: &reqwest::Method, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(method.as_str())
    }

    /// Parse a method name, normalising a standard method's case.
    pub fn parse(text: &str) -> Result<reqwest::Method, String> {
        let upper = text.to_ascii_uppercase();
        let name = if STANDARD.contains(&upper.as_str()) {
            upper.as_str()
        } else {
            text
        };
        name.parse::<reqwest::Method>()
            .map_err(|e| format!("invalid HTTP method {text:?}: {e}"))
    }

    /// Deserialize a method name.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<reqwest::Method, D::Error> {
        let s = String::deserialize(d)?;
        parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Serde helper for a single-byte field (a CSV delimiter or quote): an integer
/// `0..=255` or a one-character ASCII string (`";"`, `"\t"`). Serializes as the
/// integer, so a round trip is unchanged.
pub mod byte_char {
    use serde::{Deserialize, Deserializer, Serializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Int(i64),
        Text(String),
    }

    fn to_byte(raw: Raw) -> Result<u8, String> {
        match raw {
            Raw::Int(n) => u8::try_from(n).map_err(|_| format!("{n} is not a byte (0..=255)")),
            Raw::Text(t) => {
                let mut chars = t.chars();
                match (chars.next(), chars.next()) {
                    (Some(c), None) if c.is_ascii() => Ok(c as u8),
                    _ => Err(format!(
                        "{t:?} is not one ASCII character (use a one-character string or a byte 0..=255)"
                    )),
                }
            }
        }
    }

    /// Serialize as the byte's integer value.
    pub fn serialize<S: Serializer>(b: &u8, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u8(*b)
    }

    /// Deserialize an integer or a one-character string.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<u8, D::Error> {
        to_byte(Raw::deserialize(d)?).map_err(serde::de::Error::custom)
    }

    /// [`deserialize`] for an `Option<u8>` field.
    pub fn deserialize_option<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u8>, D::Error> {
        Option::<Raw>::deserialize(d)?
            .map(to_byte)
            .transpose()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
#[allow(unsafe_code)] // tests set process environment variables
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::io::Write;

    #[derive(Debug, Deserialize, PartialEq)]
    struct TestConfig {
        url: String,
        #[serde(default)]
        batch_size: Option<usize>,
    }

    #[test]
    fn load_json_works() {
        let dir = std::env::temp_dir();
        let path = dir.join("faucet_test_config.json");
        let mut f = std::fs::File::create(&path).unwrap();
        write!(f, r#"{{"url": "https://example.com", "batch_size": 100}}"#).unwrap();

        let config: TestConfig = load_json(&path).unwrap();
        assert_eq!(config.url, "https://example.com");
        assert_eq!(config.batch_size, Some(100));

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn load_json_missing_file() {
        let result = load_json::<TestConfig>("/nonexistent/path.json");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("failed to read"));
    }

    #[test]
    fn load_json_invalid_json() {
        let dir = std::env::temp_dir();
        let path = dir.join("faucet_test_bad.json");
        std::fs::write(&path, "not json").unwrap();

        let result = load_json::<TestConfig>(&path);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("failed to parse"));

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn load_json_with_defaults() {
        let dir = std::env::temp_dir();
        let path = dir.join("faucet_test_defaults.json");
        std::fs::write(&path, r#"{"url": "https://example.com"}"#).unwrap();

        let config: TestConfig = load_json(&path).unwrap();
        assert_eq!(config.url, "https://example.com");
        assert_eq!(config.batch_size, None);

        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn duration_secs_roundtrip() {
        use std::time::Duration;

        #[derive(Debug, serde::Serialize, Deserialize, PartialEq)]
        struct D {
            #[serde(with = "super::duration_secs")]
            timeout: Duration,
        }

        let d = D {
            timeout: Duration::from_secs(30),
        };
        let json = serde_json::to_string(&d).unwrap();
        assert_eq!(json, r#"{"timeout":30}"#);

        let parsed: D = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, d);
    }

    // ── load_env ─────────────────────────────────────────────────────────────

    #[derive(Debug, Deserialize, PartialEq)]
    struct EnvConfig {
        url: String,
        #[serde(default)]
        batch_size: Option<usize>,
    }

    #[test]
    fn load_env_reads_prefixed_vars() {
        // SAFETY: the test sets and reads its own uniquely-prefixed vars; no
        // other test uses the FAUCETCFGA_ prefix.
        unsafe {
            std::env::set_var("FAUCETCFGA_URL", "https://env.example.com");
            std::env::set_var("FAUCETCFGA_BATCH_SIZE", "55");
        }
        let config: EnvConfig = load_env("FAUCETCFGA").unwrap();
        assert_eq!(config.url, "https://env.example.com");
        assert_eq!(config.batch_size, Some(55));
        unsafe {
            std::env::remove_var("FAUCETCFGA_URL");
            std::env::remove_var("FAUCETCFGA_BATCH_SIZE");
        }
    }

    #[test]
    fn load_env_missing_required_field_errors() {
        // No FAUCETCFGB_* vars set → the required `url` field cannot be read.
        let result = load_env::<EnvConfig>("FAUCETCFGB");
        assert!(result.is_err());
        match result.unwrap_err() {
            FaucetError::Config(msg) => {
                assert!(msg.contains("failed to load config from env vars"), "{msg}")
            }
            other => panic!("expected Config error, got {other:?}"),
        }
    }

    // ── load_env_file ────────────────────────────────────────────────────────

    #[test]
    fn load_env_file_loads_dotenv_then_reads_vars() {
        let dir = std::env::temp_dir();
        let path = dir.join("faucet_test_loadenvfile.env");
        std::fs::write(
            &path,
            "FAUCETCFGC_URL=https://dotenv.example.com\nFAUCETCFGC_BATCH_SIZE=12\n",
        )
        .unwrap();

        let config: EnvConfig = load_env_file(&path, "FAUCETCFGC").unwrap();
        assert_eq!(config.url, "https://dotenv.example.com");
        assert_eq!(config.batch_size, Some(12));

        std::fs::remove_file(&path).ok();
        unsafe {
            std::env::remove_var("FAUCETCFGC_URL");
            std::env::remove_var("FAUCETCFGC_BATCH_SIZE");
        }
    }

    #[test]
    fn load_env_file_missing_file_errors() {
        let result = load_env_file::<EnvConfig>("/nonexistent/path.env", "FAUCETCFGD");
        assert!(result.is_err());
        match result.unwrap_err() {
            FaucetError::Config(msg) => assert!(msg.contains("failed to load .env file"), "{msg}"),
            other => panic!("expected Config error, got {other:?}"),
        }
    }

    // ── duration_secs_option ─────────────────────────────────────────────────

    #[test]
    fn duration_secs_option_roundtrip_some_and_none() {
        use std::time::Duration;

        #[derive(Debug, serde::Serialize, Deserialize, PartialEq)]
        struct D {
            #[serde(with = "super::duration_secs_option")]
            timeout: Option<Duration>,
        }

        let some = D {
            timeout: Some(Duration::from_secs(45)),
        };
        let json = serde_json::to_string(&some).unwrap();
        assert_eq!(json, r#"{"timeout":45}"#);
        let parsed: D = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, some);

        let none = D { timeout: None };
        let json = serde_json::to_string(&none).unwrap();
        assert_eq!(json, r#"{"timeout":null}"#);
        let parsed: D = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, none);
    }

    #[test]
    fn a_pool_of_zero_is_refused_naming_the_field() {
        let e = validate_pool_size("x", "max_connections", 0).unwrap_err();
        assert!(
            e.to_string()
                .contains("`max_connections` must be at least 1")
        );
        assert!(validate_pool_size("x", "max_connections", 1).is_ok());
    }

    /// Every connector config that declares a pool size validates it: a new
    /// pool-backed source or sink cannot skip the check.
    #[test]
    fn every_pool_backed_connector_validates_its_pool_size() {
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut checked = 0;
        for kind in ["source", "sink"] {
            let Ok(dirs) = std::fs::read_dir(crates.join(kind)) else {
                continue;
            };
            for dir in dirs.flatten() {
                let config = dir.path().join("src/config.rs");
                let Ok(text) = std::fs::read_to_string(&config) else {
                    continue;
                };
                if !text.contains("pub max_connections: u32") {
                    continue;
                }
                checked += 1;
                let mut found = text.contains("validate_pool_size");
                if !found {
                    let mut stack = vec![dir.path().join("src")];
                    while let Some(d) = stack.pop() {
                        for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
                            let p = e.path();
                            if p.is_dir() {
                                stack.push(p);
                            } else if std::fs::read_to_string(&p)
                                .is_ok_and(|t| t.contains("validate_pool_size"))
                            {
                                found = true;
                            }
                        }
                    }
                }
                assert!(
                    found,
                    "{} declares `max_connections` but never validates it",
                    config.display()
                );
            }
        }
        assert!(checked >= 10, "the scan found only {checked} configs");
    }
}

#[cfg(test)]
mod byte_and_method_tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct B {
        #[serde(deserialize_with = "byte_char::deserialize")]
        d: u8,
        #[serde(default, deserialize_with = "byte_char::deserialize_option")]
        o: Option<u8>,
    }

    #[derive(Deserialize)]
    struct M {
        #[serde(with = "http_method")]
        m: reqwest::Method,
    }

    #[test]
    fn byte_char_takes_an_integer_or_one_ascii_character() {
        let b: B = serde_json::from_value(serde_json::json!({"d": ";", "o": "\t"})).unwrap();
        assert_eq!((b.d, b.o), (b';', Some(b'\t')));
        let b: B = serde_json::from_value(serde_json::json!({"d": 59})).unwrap();
        assert_eq!((b.d, b.o), (59, None));
        for bad in [
            serde_json::json!({"d": 256}),
            serde_json::json!({"d": -1}),
            serde_json::json!({"d": ";;"}),
            serde_json::json!({"d": "é"}),
            serde_json::json!({"d": ""}),
        ] {
            assert!(serde_json::from_value::<B>(bad).is_err());
        }
    }

    #[test]
    fn http_method_is_case_insensitive_for_standard_methods_only() {
        for (text, want) in [
            ("post", reqwest::Method::POST),
            ("Patch", reqwest::Method::PATCH),
            ("GET", reqwest::Method::GET),
        ] {
            let m: M = serde_json::from_value(serde_json::json!({"m": text})).unwrap();
            assert_eq!(m.m, want);
        }
        let custom: M = serde_json::from_value(serde_json::json!({"m": "Purge"})).unwrap();
        assert_eq!(custom.m.as_str(), "Purge");
        assert!(serde_json::from_value::<M>(serde_json::json!({"m": "bad method"})).is_err());
    }
}
