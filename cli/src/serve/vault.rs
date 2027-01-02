//! The server's vault key: seals tenant credentials (#709) and the
//! `secret: true` param values of a clustered template run (#956) with
//! AES-256-GCM before they reach the run-history store, and opens them on the
//! instance that runs the pipeline.

use base64::Engine as _;
use faucet_core::encryption::{CompiledEncryption, EncryptionSpec};
use serde_json::Value;

/// Seals and opens connection credentials.
pub struct Vault {
    enc: CompiledEncryption,
    secrets: Vec<String>,
}

impl std::fmt::Debug for Vault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vault").finish_non_exhaustive()
    }
}

impl Vault {
    /// Build from the current key and any previous keys (rotation: previous
    /// keys only open, never seal).
    pub fn new(key: &str, previous: &[String]) -> Result<Self, String> {
        // The key is hashed once into the AES key, with no slow KDF, so its
        // strength is the key material's own (#789 SERVE-44). A previous key
        // only opens existing rows, so rotating away from a short one works.
        if key.len() < MIN_KEY_BYTES {
            return Err(format!(
                "vault key: must be at least {MIN_KEY_BYTES} bytes of random key material \
                 (got {}) — generate one with `openssl rand -hex 32`",
                key.len()
            ));
        }
        let spec = EncryptionSpec {
            key: key.to_string(),
            previous_keys: previous.to_vec(),
            algorithm: Default::default(),
        };
        let secrets = std::iter::once(key.to_string())
            .chain(previous.iter().cloned())
            .collect();
        CompiledEncryption::compile(&spec)
            .map(|enc| Self { enc, secrets })
            .map_err(|e| format!("vault key: {e}"))
    }

    /// Keys for `label` derived from the current key, then each previous key.
    #[cfg(feature = "masking")]
    pub fn derive(&self, label: &str) -> Vec<Vec<u8>> {
        self.secrets
            .iter()
            .map(|s| faucet_core::masking::proof::derive_key(s.as_bytes(), label))
            .collect()
    }

    /// Seal a JSON value as base64 text.
    pub fn seal(&self, value: &Value) -> String {
        let plain = serde_json::to_vec(value).expect("a JSON value always serializes");
        base64::engine::general_purpose::STANDARD.encode(self.enc.encrypt(&plain))
    }

    /// Seal a string.
    pub fn seal_str(&self, s: &str) -> String {
        self.seal(&Value::String(s.to_string()))
    }

    /// Open a sealed value.
    pub fn open(&self, sealed: &str) -> Result<Value, String> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(sealed)
            .map_err(|e| format!("sealed value is not base64: {e}"))?;
        let plain = self
            .enc
            .decrypt(&bytes)
            .map_err(|e| format!("cannot open sealed value (wrong vault key?): {e}"))?;
        serde_json::from_slice(&plain).map_err(|e| format!("sealed value is not JSON: {e}"))
    }

    /// Open a sealed string.
    pub fn open_str(&self, sealed: &str) -> Result<String, String> {
        match self.open(sealed)? {
            Value::String(s) => Ok(s),
            _ => Err("sealed value is not a string".into()),
        }
    }

    /// Seal `value` bound to `context` (e.g. `connection:<tenant>/<name>`):
    /// the context is the ciphertext's associated data, so a sealed row
    /// copied onto another tenant's or connection's record does not open
    /// there (#789 SERVE-44).
    pub fn seal_for(&self, value: &Value, context: &str) -> String {
        let plain = serde_json::to_vec(value).expect("a JSON value always serializes");
        base64::engine::general_purpose::STANDARD
            .encode(self.enc.encrypt_bound(&plain, context.as_bytes()))
    }

    /// Open a value sealed by [`Vault::seal_for`] under `context`. A value
    /// sealed before binding existed (by [`Vault::seal`]) still opens.
    pub fn open_for(&self, sealed: &str, context: &str) -> Result<Value, String> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(sealed)
            .map_err(|e| format!("sealed value is not base64: {e}"))?;
        let plain = self
            .enc
            .decrypt_bound(&bytes, context.as_bytes())
            .map_err(|e| {
                format!(
                    "cannot open sealed value (wrong vault key, or it belongs to another owner \
                     than `{context}`): {e}"
                )
            })?;
        serde_json::from_slice(&plain).map_err(|e| format!("sealed value is not JSON: {e}"))
    }

    /// Seal raw bytes bound to `context`; the result is binary.
    pub fn seal_bytes_for(&self, plain: &[u8], context: &str) -> Vec<u8> {
        self.enc.encrypt_bound(plain, context.as_bytes())
    }

    /// Open bytes sealed by [`Vault::seal_bytes_for`] under `context`.
    pub fn open_bytes_for(&self, sealed: &[u8], context: &str) -> Result<Vec<u8>, String> {
        self.enc
            .decrypt_bound(sealed, context.as_bytes())
            .map_err(|e| {
                format!(
                    "cannot open sealed bytes (wrong vault key, or they belong to another owner \
                     than `{context}`): {e}"
                )
            })
    }

    /// [`Vault::seal_for`] for a string.
    pub fn seal_str_for(&self, s: &str, context: &str) -> String {
        self.seal_for(&Value::String(s.to_string()), context)
    }

    /// [`Vault::open_for`] for a string.
    pub fn open_str_for(&self, sealed: &str, context: &str) -> Result<String, String> {
        match self.open_for(sealed, context)? {
            Value::String(s) => Ok(s),
            _ => Err("sealed value is not a string".into()),
        }
    }

    /// A keyed tag over `data` under `context`: HMAC-SHA256 under a subkey
    /// derived from the current vault key for tagging (never the raw key),
    /// hex, 32 characters. The context and data are separated by a zero byte,
    /// and callers bind fixed-length data.
    pub fn tag(&self, context: &str, data: &str) -> String {
        Self::tag_under(&self.secrets[0], context, data)
    }

    fn tag_under(secret: &str, context: &str, data: &str) -> String {
        let subkey = hmac_sha256(secret.as_bytes(), b"faucet-derive/vault-tag");
        let mut message = Vec::with_capacity(context.len() + data.len() + 1);
        message.extend_from_slice(context.as_bytes());
        message.push(0);
        message.extend_from_slice(data.as_bytes());
        hmac_sha256(&subkey, &message)
            .iter()
            .take(16)
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    /// Whether `tag` is [`tag`](Self::tag) of `data` under the current key or
    /// any previous one (so a rotation keeps in-flight values valid).
    pub fn tag_is_valid(&self, context: &str, data: &str, tag: &str) -> bool {
        self.secrets.iter().any(|s| {
            crate::serve::auth::constant_time_eq(
                Self::tag_under(s, context, data).as_bytes(),
                tag.as_bytes(),
            )
        })
    }

    /// The binding context of a tenant connection's credentials.
    pub fn connection_context(tenant: &str, name: &str) -> String {
        format!("connection:{tenant}/{name}")
    }
}

/// HMAC-SHA256 (RFC 2104) over `message` under `key`.
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    const BLOCK: usize = 64;
    let mut block = [0u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|b| b ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

/// Minimum vault key length, in bytes.
pub const MIN_KEY_BYTES: usize = 32;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const OLD: &str = "0000000000000000000000000000000000000000000000000000000000000001";
    const NEW: &str = "0000000000000000000000000000000000000000000000000000000000000002";

    /// RFC 4231 test case 2 pins the HMAC; the tag is a keyed MAC, not the
    /// bare hash of the key, and a tag made under a previous key stays valid.
    #[test]
    fn the_tag_is_an_hmac_under_a_derived_subkey() {
        use std::fmt::Write as _;
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        let hex = mac.iter().fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        });
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        let v = Vault::new(NEW, &[OLD.into()]).unwrap();
        let tag = v.tag("ctx", "data");
        assert_eq!(tag.len(), 32);
        assert!(v.tag_is_valid("ctx", "data", &tag));
        assert!(!v.tag_is_valid("ctx", "other", &tag));
        assert!(!v.tag_is_valid("other", "data", &tag));
        // The old bare-hash form is not accepted: flows started by a release
        // before this one restart (they live ten minutes).
        use sha2::{Digest, Sha256};
        let bare: String = Sha256::digest(format!("{NEW}\0ctx\0data"))
            .iter()
            .take(16)
            .map(|b| format!("{b:02x}"))
            .collect();
        assert!(!v.tag_is_valid("ctx", "data", &bare));
        let rotated = Vault::new(OLD, &[NEW.into()]).unwrap();
        assert!(rotated.tag_is_valid("ctx", "data", &tag));
    }

    #[test]
    fn bound_values_open_only_under_their_context() {
        let v = Vault::new(NEW, &[]).unwrap();
        let sealed = v.seal_for(&json!({"token": "t"}), "connection:acme/api");
        assert_eq!(
            v.open_for(&sealed, "connection:acme/api").unwrap()["token"],
            "t"
        );
        let err = v.open_for(&sealed, "connection:globex/api").unwrap_err();
        assert!(err.contains("another owner"), "{err}");
        assert!(v.open(&sealed).is_err(), "a bound value needs its context");
        assert!(v.open_for("%%%", "c").unwrap_err().contains("base64"));
        let not_json =
            base64::engine::general_purpose::STANDARD.encode(v.enc.encrypt_bound(b"{", b"c"));
        assert!(v.open_for(&not_json, "c").unwrap_err().contains("not JSON"));
        let rotated = Vault::new(OLD, &[NEW.into()]).unwrap();
        assert_eq!(
            rotated.open_for(&sealed, "connection:acme/api").unwrap()["token"],
            "t"
        );
        // A value sealed before binding still opens.
        let legacy = v.seal(&json!({"token": "old"}));
        assert_eq!(v.open_for(&legacy, "anything").unwrap()["token"], "old");
        let s = v.seal_str_for("pkce", "session:x");
        assert_eq!(v.open_str_for(&s, "session:x").unwrap(), "pkce");
        assert!(v.open_str_for(&v.seal_for(&json!(1), "c"), "c").is_err());
        assert_eq!(
            Vault::connection_context("acme", "api"),
            "connection:acme/api"
        );
    }

    #[test]
    fn round_trips_and_rotates() {
        let old = Vault::new(OLD, &[]).unwrap();
        let sealed = old.seal(&json!({"token": "s3cret"}));
        assert!(!sealed.contains("s3cret"));
        assert_eq!(old.open(&sealed).unwrap()["token"], "s3cret");

        let rotated = Vault::new(NEW, &[OLD.into()]).unwrap();
        assert_eq!(rotated.open(&sealed).unwrap()["token"], "s3cret");
        let resealed = rotated.seal_str("v");
        assert_eq!(rotated.open_str(&resealed).unwrap(), "v");
        assert!(old.open(&resealed).unwrap_err().contains("wrong vault key"));
    }

    #[test]
    fn rejects_bad_input() {
        assert!(Vault::new("", &[]).unwrap_err().contains("vault key"));
        assert!(
            Vault::new("short", &[])
                .unwrap_err()
                .contains("at least 32")
        );
        let v = Vault::new(NEW, &[]).unwrap();
        assert!(v.open("%%%").unwrap_err().contains("base64"));
        assert!(
            v.open_str(&v.seal(&json!(1)))
                .unwrap_err()
                .contains("not a string")
        );
        let not_json = base64::engine::general_purpose::STANDARD.encode(v.enc.encrypt(b"{"));
        assert!(v.open(&not_json).unwrap_err().contains("not JSON"));
        assert_eq!(format!("{v:?}"), "Vault { .. }");
    }
}
