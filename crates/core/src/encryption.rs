//! Encryption at rest for faucet-managed local files (#207).
//!
//! Seals [`FileStateStore`](crate::state::FileStateStore) bookmark files and
//! (via the file sinks' `encryption` feature) per-line JSONL / DLQ output
//! with authenticated encryption, so resume positions and dead-lettered
//! records — which can embed sensitive values — are not stored in plaintext.
//! A per-line file binds its lines with the `SEALED_LINE*` contexts and
//! carries a header and trailer, so the file is authenticated whole, not only
//! each line (see `faucet_common_file::sealed_lines`).
//!
//! ## On-disk format (v1)
//!
//! ```text
//! +---------+--------+-----------+----------------------+
//! | "FCT1"  | format | nonce     | ciphertext ‖ GCM tag |
//! | 4 bytes | 1 byte | 12 bytes  | len(plaintext) + 16  |
//! +---------+--------+-----------+----------------------+
//! ```
//!
//! - Magic `FCT1` ("faucet ciphertext v1") marks a sealed payload; plaintext
//!   JSON can never start with these bytes, so [`is_encrypted`] is unambiguous.
//! - `format` byte `0x01` = AES-256-GCM. Unknown values are a typed error
//!   (never a panic), leaving room for future algorithms.
//! - The nonce is random per encryption (never reused across writes).
//! - The GCM tag authenticates the payload: any tampering — a flipped bit,
//!   truncation, a swapped nonce — fails decryption loudly.
//! - `format` byte `0x02` (v2) is AES-256-GCM with the payload's identity —
//!   for a state file, its key — bound in as associated data
//!   ([`CompiledEncryption::encrypt_bound`]), so a sealed file copied over
//!   another key's file fails to decrypt. v1 payloads stay readable.
//!
//! ## Keys
//!
//! The 32-byte AES key is **derived as `SHA-256(key string)`** — a
//! derivation, not a stretching KDF: it accepts arbitrary passphrases and
//! hex/base64 strings uniformly, but offers no brute-force hardening, so the
//! key string should be high-entropy material from a secrets manager
//! (`${vault:…}` / `${aws-sm:…}` / `${env:…}`), not a human password.
//!
//! Rotation: writes always seal with `key`; decryption tries `key` first and
//! then each entry of `previous_keys` in order, so a store can be rotated by
//! moving the old key into `previous_keys` — old files stay readable and are
//! re-sealed with the new key on their next write.

use crate::error::FaucetError;
use aes_gcm::aead::{Aead, AeadCore, AeadInOut, Generate, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};

/// The AES-256-GCM nonce array type (12 bytes).
type GcmNonce = Nonce<<Aes256Gcm as AeadCore>::NonceSize>;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Magic prefix marking a faucet-sealed payload.
pub const MAGIC: &[u8; 4] = b"FCT1";
/// Format byte for AES-256-GCM.
const FORMAT_AES256GCM: u8 = 0x01;
/// AES-256-GCM with the payload's identity bound in as associated data (v2).
const FORMAT_AES256GCM_BOUND: u8 = 0x02;
/// Prefix of a v2 payload's associated data, ahead of its context.
const BOUND_AAD_PREFIX: &[u8] = b"faucet:FCT1:v2\0";
/// AES-GCM nonce length in bytes.
const NONCE_LEN: usize = 12;
/// AES-GCM tag length in bytes.
const TAG_LEN: usize = 16;
/// Header length: magic + format byte + nonce.
const HEADER_LEN: usize = 4 + 1 + NONCE_LEN;

/// Supported AEAD algorithms. A single variant today; the format byte in the
/// on-disk header leaves room for more without breaking old files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum EncryptionAlgorithm {
    /// AES-256-GCM authenticated encryption (the default and only option).
    #[default]
    #[serde(rename = "aes-256-gcm")]
    Aes256Gcm,
}

/// The user-facing `encryption:` config block (state store / jsonl sink).
///
/// ```yaml
/// encryption:
///   key: ${vault:secret/faucet#state-key}
///   # previous_keys: ["${env:OLD_STATE_KEY}"]   # rotation: read-only
///   # algorithm: aes-256-gcm                     # default
/// ```
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EncryptionSpec {
    /// Key material used to seal new writes (and tried first on reads).
    /// Should come from a secrets manager; derived to a 32-byte AES key via
    /// SHA-256.
    pub key: String,
    /// Older keys tried (in order) when decrypting, for rotation. Never used
    /// to seal new writes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous_keys: Vec<String>,
    /// AEAD algorithm. Only `aes-256-gcm` today.
    #[serde(default)]
    pub algorithm: EncryptionAlgorithm,
}

impl std::fmt::Debug for EncryptionSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print key material.
        f.debug_struct("EncryptionSpec")
            .field("key", &"***")
            .field(
                "previous_keys",
                &format!("[{} keys]", self.previous_keys.len()),
            )
            .field("algorithm", &self.algorithm)
            .finish()
    }
}

/// A compiled, validated encryption policy: the derived write key plus every
/// derived read key (write key first).
pub struct CompiledEncryption {
    /// Cipher used for new writes.
    write: Aes256Gcm,
    /// Ciphers tried on read: the write key first, then previous keys.
    read: Vec<Aes256Gcm>,
    /// Refuse legacy unbound payloads in `decrypt_bound`.
    bound_only: bool,
    /// The associated data of the three fixed line contexts, built once.
    fixed_aad: [(&'static [u8], Vec<u8>); 3],
}

impl std::fmt::Debug for CompiledEncryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompiledEncryption")
            .field("read_keys", &self.read.len())
            .finish()
    }
}

/// `true` when `data` is a sealed payload in the legacy format that binds no
/// identity, so it opens under any context until re-sealed.
pub fn is_unbound(data: &[u8]) -> bool {
    is_encrypted(data) && data.get(MAGIC.len()) == Some(&FORMAT_AES256GCM)
}

/// `true` when `data` carries the sealed-payload magic. Free function so
/// callers can detect ciphertext without holding a key.
pub fn is_encrypted(data: &[u8]) -> bool {
    data.len() >= MAGIC.len() && &data[..MAGIC.len()] == MAGIC
}

fn derive_key(key: &str) -> Aes256Gcm {
    let digest = Sha256::digest(key.as_bytes());
    // SHA-256 output is exactly the AES-256 key size; `new_from_slice` on a
    // 32-byte slice cannot fail.
    Aes256Gcm::new_from_slice(&digest).expect("SHA-256 digest is a valid AES-256 key")
}

impl CompiledEncryption {
    /// Validate and compile an [`EncryptionSpec`]. Fail-fast: empty key
    /// material is a typed config error at load time, never mid-run.
    pub fn compile(spec: &EncryptionSpec) -> Result<Self, FaucetError> {
        if spec.key.trim().is_empty() {
            return Err(FaucetError::Config(
                "encryption.key must not be empty".into(),
            ));
        }
        if let Some(idx) = spec.previous_keys.iter().position(|k| k.trim().is_empty()) {
            return Err(FaucetError::Config(format!(
                "encryption.previous_keys[{idx}] must not be empty"
            )));
        }
        let write = derive_key(&spec.key);
        let mut read = vec![derive_key(&spec.key)];
        read.extend(spec.previous_keys.iter().map(|k| derive_key(k)));
        Ok(Self {
            write,
            read,
            bound_only: false,
            fixed_aad: [
                SEALED_LINE_CONTEXT,
                SEALED_LINES_HEADER_CONTEXT,
                SEALED_LINES_TRAILER_CONTEXT,
            ]
            .map(|context| (context, bound_aad(context))),
        })
    }

    /// When `on`, [`decrypt_bound`](Self::decrypt_bound) refuses a legacy
    /// unbound payload instead of opening it under any context. Turn it on
    /// once every stored value has been re-sealed (see
    /// [`reseal_bound`](Self::reseal_bound)).
    pub fn bound_only(mut self, on: bool) -> Self {
        self.bound_only = on;
        self
    }

    /// Re-seal a legacy unbound payload under `context`. Returns `None` when
    /// `data` is already bound (nothing to do); fails when it does not open.
    pub fn reseal_bound(
        &self,
        data: &[u8],
        context: &[u8],
    ) -> Result<Option<Vec<u8>>, FaucetError> {
        if !is_unbound(data) {
            return Ok(None);
        }
        let plain = self.open(data, None)?;
        Ok(Some(self.encrypt_bound(&plain, context)))
    }

    /// Seal `plaintext` with the current key under a fresh random nonce.
    pub fn encrypt(&self, plaintext: &[u8]) -> Vec<u8> {
        self.seal(plaintext, FORMAT_AES256GCM, None)
    }

    /// [`encrypt`](Self::encrypt), binding `context` (the identity of what is
    /// sealed — a state key, say) as associated data: the payload opens only
    /// through [`decrypt_bound`](Self::decrypt_bound) with the same context,
    /// so a sealed file copied over another key's file no longer decrypts.
    pub fn encrypt_bound(&self, plaintext: &[u8], context: &[u8]) -> Vec<u8> {
        self.seal(plaintext, FORMAT_AES256GCM_BOUND, Some(context))
    }

    /// The associated data of a bound payload under `context`: built once for
    /// the per-line contexts, built per call for any other.
    fn aad_for(&self, context: &[u8]) -> std::borrow::Cow<'_, [u8]> {
        match self.fixed_aad.iter().find(|(c, _)| *c == context) {
            Some((_, aad)) => std::borrow::Cow::Borrowed(aad),
            None => std::borrow::Cow::Owned(bound_aad(context)),
        }
    }

    fn seal(&self, plaintext: &[u8], format: u8, context: Option<&[u8]>) -> Vec<u8> {
        self.seal_with_nonce(plaintext, format, context, GcmNonce::generate())
    }

    /// One buffer holds the header, the ciphertext and the tag: the plaintext
    /// is copied in once and encrypted where it lies. The bytes are those of
    /// `header ‖ encrypt(plaintext)`.
    fn seal_with_nonce(
        &self,
        plaintext: &[u8],
        format: u8,
        context: Option<&[u8]>,
        nonce: GcmNonce,
    ) -> Vec<u8> {
        let aad = context.map(|c| self.aad_for(c)).unwrap_or_default();
        let mut out = Vec::with_capacity(HEADER_LEN + plaintext.len() + TAG_LEN);
        out.extend_from_slice(MAGIC);
        out.push(format);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(plaintext);
        let tag = self
            .write
            .encrypt_inout_detached(&nonce, &aad, (&mut out[HEADER_LEN..]).into())
            // AES-GCM encryption only fails on plaintexts beyond 2^36 bytes;
            // faucet payloads (bookmarks, JSON lines) are nowhere near it.
            .expect("AES-GCM encryption of an in-memory payload cannot fail");
        out.extend_from_slice(&tag);
        out
    }

    /// Open a sealed payload, trying the current key and then each previous
    /// key. Every failure is a typed error — a wrong key or tampered file
    /// must never be silently treated as "no data". A context-bound payload
    /// needs [`decrypt_bound`](Self::decrypt_bound).
    pub fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>, FaucetError> {
        self.open(data, None)
    }

    /// Open a payload sealed by [`encrypt_bound`](Self::encrypt_bound) under
    /// `context`, or a legacy unbound one.
    pub fn decrypt_bound(&self, data: &[u8], context: &[u8]) -> Result<Vec<u8>, FaucetError> {
        self.open(data, Some(context))
    }

    fn open(&self, data: &[u8], context: Option<&[u8]>) -> Result<Vec<u8>, FaucetError> {
        if !is_encrypted(data) {
            return Err(FaucetError::State(
                "payload is not faucet-encrypted (missing FCT1 header)".into(),
            ));
        }
        if data.len() < HEADER_LEN {
            return Err(FaucetError::State(
                "encrypted payload is truncated (shorter than its header)".into(),
            ));
        }
        let format = data[MAGIC.len()];
        let aad = match (format, context) {
            (FORMAT_AES256GCM, Some(_)) if self.bound_only => {
                return Err(FaucetError::State(
                    "encrypted payload is in the legacy unbound format, which this store no \
                     longer accepts — re-seal it bound to its identity"
                        .into(),
                ));
            }
            (FORMAT_AES256GCM, _) => std::borrow::Cow::Borrowed(&[][..]),
            (FORMAT_AES256GCM_BOUND, Some(context)) => self.aad_for(context),
            (FORMAT_AES256GCM_BOUND, None) => {
                return Err(FaucetError::State(
                    "encrypted payload is bound to its identity and must be opened with it".into(),
                ));
            }
            _ => {
                return Err(FaucetError::State(format!(
                    "unknown encrypted-payload format byte 0x{format:02x} — written by a newer \
                     faucet version?"
                )));
            }
        };
        let nonce_bytes: [u8; NONCE_LEN] = data[MAGIC.len() + 1..HEADER_LEN]
            .try_into()
            .expect("slice length checked above");
        let nonce = GcmNonce::from(nonce_bytes);
        let ciphertext = &data[HEADER_LEN..];
        for cipher in &self.read {
            if let Ok(plaintext) = cipher.decrypt(
                &nonce,
                Payload {
                    msg: ciphertext,
                    aad: &aad,
                },
            ) {
                return Ok(plaintext);
            }
        }
        Err(FaucetError::State(
            "decryption failed — wrong or rotated key, or a payload sealed for another \
             identity? (tried the configured key and every previous_keys entry)"
                .into(),
        ))
    }
}

/// Associated-data context of a record line in a JSON Lines file sealed per
/// line (#789 FILE-24). A file of such lines opens with a header line, ends
/// with a trailer line carrying the record count and a digest of every line,
/// and each line is bound so it can not be read as an unbound one.
pub const SEALED_LINE_CONTEXT: &[u8] = b"faucet.sealed-lines.v2.line";
/// Associated-data context of a per-line sealed file's header line.
pub const SEALED_LINES_HEADER_CONTEXT: &[u8] = b"faucet.sealed-lines.v2.header";
/// Associated-data context of a per-line sealed file's trailer line.
pub const SEALED_LINES_TRAILER_CONTEXT: &[u8] = b"faucet.sealed-lines.v2.trailer";

/// One opened line of a per-line sealed file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealedLine {
    /// A record line (bound, or a legacy unbound line) and its plaintext.
    Data(Vec<u8>),
    /// The file's header line.
    Header(Vec<u8>),
    /// The file's trailer line.
    Trailer(Vec<u8>),
}

impl CompiledEncryption {
    /// Open one sealed line of a per-line sealed file, telling record lines
    /// from the header and trailer by the context each was sealed under.
    pub fn open_line(&self, sealed: &[u8]) -> Result<SealedLine, FaucetError> {
        let data = self.decrypt_bound(sealed, SEALED_LINE_CONTEXT);
        if let Ok(plain) = data {
            return Ok(SealedLine::Data(plain));
        }
        if let Ok(plain) = self.decrypt_bound(sealed, SEALED_LINES_HEADER_CONTEXT) {
            return Ok(SealedLine::Header(plain));
        }
        if let Ok(plain) = self.decrypt_bound(sealed, SEALED_LINES_TRAILER_CONTEXT) {
            return Ok(SealedLine::Trailer(plain));
        }
        data.map(SealedLine::Data)
    }
}

fn bound_aad(context: &[u8]) -> Vec<u8> {
    let mut aad = BOUND_AAD_PREFIX.to_vec();
    aad.extend_from_slice(context);
    aad
}

#[cfg(test)]
mod tests {
    #[test]
    fn sealed_lines_open_by_their_context() {
        let enc = CompiledEncryption::compile(&EncryptionSpec {
            key: "k".into(),
            previous_keys: vec![],
            algorithm: Default::default(),
        })
        .unwrap();
        let line = enc.encrypt_bound(b"r", SEALED_LINE_CONTEXT);
        let head = enc.encrypt_bound(b"h", SEALED_LINES_HEADER_CONTEXT);
        let tail = enc.encrypt_bound(b"t", SEALED_LINES_TRAILER_CONTEXT);
        assert_eq!(
            enc.open_line(&line).unwrap(),
            SealedLine::Data(b"r".to_vec())
        );
        assert_eq!(
            enc.open_line(&head).unwrap(),
            SealedLine::Header(b"h".to_vec())
        );
        assert_eq!(
            enc.open_line(&tail).unwrap(),
            SealedLine::Trailer(b"t".to_vec())
        );
        assert_eq!(
            enc.open_line(&enc.encrypt(b"old")).unwrap(),
            SealedLine::Data(b"old".to_vec())
        );
        assert!(
            enc.decrypt(&line).is_err(),
            "a bound line never reads as unbound"
        );
        assert!(enc.open_line(&enc.encrypt_bound(b"x", b"other")).is_err());
    }

    use super::*;
    use serde_json::json;

    /// Payloads sealed by the release before CORE-DATA / G-CORE-A-L9 (produced
    /// with the code as it was, keys `frozen-key-1` and `frozen-old-key`).
    /// They must keep opening, byte for byte, whatever changes in how a seal
    /// is built: the on-disk format is frozen.
    const FROZEN: &[(&str, &str)] = &[
        (
            "V1",
            "464354310141a4947cca26dcc898fbb4f86c7fcc60458fe6821b312f7808f8e3c8eee56a9a8cb563262c642075fe",
        ),
        (
            "VB",
            "464354310202efb7593d102bc4ed2cb97da723170de97ea8644cc5b48f3d857c10afc0f94ae177d9d129e7c0fff7",
        ),
        (
            "VL",
            "4643543102075be319b3ff85f308c2a8aafa80ddd9aeaf39ed3dce4aca725da17b48b667d09966ff",
        ),
        (
            "VH",
            "4643543102db28158b625122e8edc706907b289566bd0759a8b9de195428931e77b536eb8dfc64113eb46fcc60e48647",
        ),
        (
            "VT",
            "464354310222294e2fd10d843c4b4085ed4d0f9c4dcd79eb8da7aeac771da7e19d3016e9e9b15ad39ca79ced6043",
        ),
        (
            "VO",
            "4643543102c87f1d022ec427f9d4ea3f0b81f5dc610c433322accf09f958ec181997c188b1c05f1019424061a783d88fc6",
        ),
        (
            "VE",
            "4643543102f808e3524783b7671bda19d41e29bf7f0c0a10f3f3f91fc2c50b58d9",
        ),
        (
            "VX",
            "4643543101b6c01f475a39ee473e4bbf5242bd2a937c116112f2fcbf95bf731f391f50ebe8a021",
        ),
    ];

    fn frozen(name: &str) -> Vec<u8> {
        let hex = FROZEN.iter().find(|(n, _)| *n == name).unwrap().1;
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn frozen_enc() -> CompiledEncryption {
        CompiledEncryption::compile(&EncryptionSpec {
            key: "frozen-key-1".into(),
            previous_keys: vec!["frozen-old-key".into()],
            algorithm: EncryptionAlgorithm::default(),
        })
        .unwrap()
    }

    #[test]
    fn frozen_payloads_from_the_previous_release_still_open() {
        let enc = frozen_enc();
        assert_eq!(enc.decrypt(&frozen("V1")).unwrap(), b"plaintext one");
        assert_eq!(
            enc.decrypt_bound(&frozen("VB"), b"state-key-A").unwrap(),
            b"bound payload"
        );
        assert!(enc.decrypt_bound(&frozen("VB"), b"state-key-B").is_err());
        assert!(
            enc.decrypt(&frozen("VB")).is_err(),
            "bound never opens unbound"
        );
        assert_eq!(
            enc.open_line(&frozen("VL")).unwrap(),
            SealedLine::Data(b"{\"a\":1}".to_vec())
        );
        assert_eq!(
            enc.open_line(&frozen("VH")).unwrap(),
            SealedLine::Header(b"{\"header\":true}".to_vec())
        );
        assert_eq!(
            enc.open_line(&frozen("VT")).unwrap(),
            SealedLine::Trailer(b"{\"records\":3}".to_vec())
        );
        // Sealed under a previous key.
        assert_eq!(
            enc.decrypt_bound(&frozen("VO"), b"state-key-B").unwrap(),
            b"from the old key"
        );
        assert_eq!(
            enc.open_line(&frozen("VE")).unwrap(),
            SealedLine::Data(Vec::new())
        );
        assert_eq!(
            enc.decrypt(&frozen("VX")).unwrap(),
            [0u8, 255, 1, 2, 3, 128]
        );
        // Tampering anywhere is refused: header, nonce, body, tag, length.
        for name in ["V1", "VB", "VL"] {
            let good = frozen(name);
            for i in 0..good.len() {
                let mut bad = good.clone();
                bad[i] ^= 0x01;
                assert!(
                    enc.decrypt_bound(&bad, b"state-key-A").is_err()
                        && enc.decrypt_bound(&bad, SEALED_LINE_CONTEXT).is_err(),
                    "{name} byte {i}"
                );
            }
            assert!(enc.decrypt(&good[..good.len() - 1]).is_err());
        }
    }

    /// An independent rendering of the seal (one `encrypt` call, a second
    /// buffer for the header) — what the previous release wrote — so the
    /// current seal is compared with it under one nonce, byte for byte.
    fn reference_seal(key: &str, nonce: GcmNonce, format: u8, aad: &[u8], plain: &[u8]) -> Vec<u8> {
        let cipher = derive_key(key);
        let ct = cipher.encrypt(&nonce, Payload { msg: plain, aad }).unwrap();
        let mut out = Vec::new();
        out.extend_from_slice(MAGIC);
        out.push(format);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        out
    }

    #[test]
    fn a_seal_is_the_bytes_the_previous_release_wrote_under_the_same_nonce() {
        let enc = CompiledEncryption::compile(&spec("frozen-key-1")).unwrap();
        let mut seed = 1u8;
        for len in [0usize, 1, 15, 16, 17, 100, 5000] {
            let plain: Vec<u8> = (0..len).map(|i| (i as u8).wrapping_mul(7)).collect();
            seed = seed.wrapping_add(3);
            let nonce = GcmNonce::from([seed; NONCE_LEN]);
            for (ctx, format) in [
                (None, FORMAT_AES256GCM),
                (Some(&b"state-key-A"[..]), FORMAT_AES256GCM_BOUND),
                (Some(SEALED_LINE_CONTEXT), FORMAT_AES256GCM_BOUND),
                (Some(SEALED_LINES_HEADER_CONTEXT), FORMAT_AES256GCM_BOUND),
                (Some(SEALED_LINES_TRAILER_CONTEXT), FORMAT_AES256GCM_BOUND),
            ] {
                let aad = ctx.map(bound_aad).unwrap_or_default();
                let want = reference_seal("frozen-key-1", nonce, format, &aad, &plain);
                let got = enc.seal_with_nonce(&plain, format, ctx, nonce);
                assert_eq!(got, want, "len {len} ctx {ctx:?}");
                // And it opens again under its context.
                let opened = match ctx {
                    Some(c) => enc.decrypt_bound(&got, c),
                    None => enc.decrypt(&got),
                };
                assert_eq!(opened.unwrap(), plain);
            }
        }
    }

    fn spec(key: &str) -> EncryptionSpec {
        EncryptionSpec {
            key: key.into(),
            previous_keys: vec![],
            algorithm: EncryptionAlgorithm::default(),
        }
    }

    #[test]
    fn bound_only_refuses_unbound_payloads_and_reseal_upgrades_them() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let legacy = enc.encrypt(b"old");
        assert!(is_unbound(&legacy));
        let resealed = enc.reseal_bound(&legacy, b"tenant:a").unwrap().unwrap();
        assert!(!is_unbound(&resealed));
        assert!(enc.reseal_bound(&resealed, b"tenant:a").unwrap().is_none());
        let strict = CompiledEncryption::compile(&spec("k1"))
            .unwrap()
            .bound_only(true);
        let err = strict
            .decrypt_bound(&legacy, b"tenant:b")
            .unwrap_err()
            .to_string();
        assert!(err.contains("legacy unbound"), "{err}");
        assert_eq!(
            strict.decrypt_bound(&resealed, b"tenant:a").unwrap(),
            b"old"
        );
        assert!(strict.decrypt_bound(&resealed, b"tenant:b").is_err());
        assert_eq!(strict.decrypt(&legacy).unwrap(), b"old");
        assert!(enc.reseal_bound(b"FCT1\x01short", b"x").is_err());
    }

    #[test]
    fn bound_payloads_open_only_under_their_context() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let sealed = enc.encrypt_bound(b"bookmark", b"pipeline::a");
        assert_eq!(sealed[MAGIC.len()], FORMAT_AES256GCM_BOUND);
        assert_eq!(
            enc.decrypt_bound(&sealed, b"pipeline::a").unwrap(),
            b"bookmark"
        );
        let err = enc
            .decrypt_bound(&sealed, b"pipeline::b")
            .unwrap_err()
            .to_string();
        assert!(err.contains("another"), "{err}");
        let err = enc.decrypt(&sealed).unwrap_err().to_string();
        assert!(err.contains("bound to its identity"), "{err}");
        // A v1 payload still opens through the bound reader.
        let legacy = enc.encrypt(b"old");
        assert_eq!(enc.decrypt_bound(&legacy, b"pipeline::a").unwrap(), b"old");
        let mut unknown = legacy.clone();
        unknown[MAGIC.len()] = 0x7f;
        assert!(enc.decrypt_bound(&unknown, b"x").is_err());
    }

    #[test]
    fn a_serialized_spec_round_trips() {
        let spec: EncryptionSpec =
            serde_json::from_value(serde_json::json!({"key": "k1", "previous_keys": ["k0"]}))
                .unwrap();
        let back: EncryptionSpec =
            serde_json::from_value(serde_json::to_value(&spec).unwrap()).unwrap();
        assert_eq!(back.key, "k1");
        assert_eq!(back.previous_keys, vec!["k0".to_string()]);
        assert!(!format!("{spec:?}").contains("k1"));
    }

    #[test]
    fn round_trips() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let sealed = enc.encrypt(b"hello bookmark");
        assert!(is_encrypted(&sealed));
        assert_eq!(enc.decrypt(&sealed).unwrap(), b"hello bookmark");
        // Empty plaintext round-trips too.
        let sealed = enc.encrypt(b"");
        assert_eq!(enc.decrypt(&sealed).unwrap(), b"");
    }

    #[test]
    fn nonces_are_unique_per_encryption() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let a = enc.encrypt(b"same plaintext");
        let b = enc.encrypt(b"same plaintext");
        assert_ne!(a, b, "two seals of the same plaintext must differ");
    }

    #[test]
    fn tampering_is_detected() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let sealed = enc.encrypt(b"payload");

        // Flip a ciphertext byte.
        let mut tampered = sealed.clone();
        let mid = HEADER_LEN + 1;
        tampered[mid] ^= 0x01;
        assert!(enc.decrypt(&tampered).is_err());

        // Flip a tag byte (the tag is the trailing 16 bytes).
        let mut tampered = sealed.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(enc.decrypt(&tampered).is_err());

        // Truncate.
        let truncated = &sealed[..sealed.len() - 4];
        assert!(enc.decrypt(truncated).is_err());
        // Truncated inside the header.
        assert!(enc.decrypt(&sealed[..6]).is_err());
    }

    #[test]
    fn wrong_key_is_a_typed_error() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let other = CompiledEncryption::compile(&spec("k2")).unwrap();
        let sealed = enc.encrypt(b"payload");
        let err = other.decrypt(&sealed).unwrap_err();
        assert!(matches!(err, FaucetError::State(_)));
        assert!(err.to_string().contains("wrong or rotated key"));
    }

    #[test]
    fn rotation_reads_old_writes_new() {
        let old = CompiledEncryption::compile(&spec("old-key")).unwrap();
        let sealed_old = old.encrypt(b"v1");

        let rotated = CompiledEncryption::compile(&EncryptionSpec {
            key: "new-key".into(),
            previous_keys: vec!["old-key".into()],
            algorithm: EncryptionAlgorithm::default(),
        })
        .unwrap();
        // Reads sealed-with-old.
        assert_eq!(rotated.decrypt(&sealed_old).unwrap(), b"v1");
        // Writes seal with the new key only.
        let sealed_new = rotated.encrypt(b"v2");
        let new_only = CompiledEncryption::compile(&spec("new-key")).unwrap();
        assert_eq!(new_only.decrypt(&sealed_new).unwrap(), b"v2");
        assert!(old.decrypt(&sealed_new).is_err());
    }

    #[test]
    fn is_encrypted_detection() {
        assert!(!is_encrypted(b""));
        assert!(!is_encrypted(b"FC"));
        assert!(!is_encrypted(b"{\"json\": true}"));
        assert!(is_encrypted(b"FCT1 anything"));
    }

    #[test]
    fn unknown_format_byte_is_a_typed_error() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let mut sealed = enc.encrypt(b"x");
        sealed[4] = 0x7f; // unknown format
        let err = enc.decrypt(&sealed).unwrap_err();
        assert!(err.to_string().contains("format byte 0x7f"));
    }

    #[test]
    fn non_encrypted_input_is_a_typed_error() {
        let enc = CompiledEncryption::compile(&spec("k1")).unwrap();
        let err = enc.decrypt(b"plain text").unwrap_err();
        assert!(err.to_string().contains("not faucet-encrypted"));
    }

    #[test]
    fn empty_keys_are_rejected_at_compile_time() {
        assert!(matches!(
            CompiledEncryption::compile(&spec("  ")),
            Err(FaucetError::Config(_))
        ));
        let bad_prev = EncryptionSpec {
            key: "k".into(),
            previous_keys: vec!["ok".into(), "".into()],
            algorithm: EncryptionAlgorithm::default(),
        };
        let err = CompiledEncryption::compile(&bad_prev).unwrap_err();
        assert!(err.to_string().contains("previous_keys[1]"));
    }

    #[test]
    fn spec_serde_shape_and_debug_masking() {
        let s: EncryptionSpec = serde_json::from_value(json!({
            "key": "SECRET-MATERIAL",
            "previous_keys": ["OLD-SECRET"],
        }))
        .unwrap();
        assert_eq!(s.algorithm, EncryptionAlgorithm::Aes256Gcm);
        let rendered = format!("{s:?}");
        assert!(!rendered.contains("SECRET-MATERIAL"));
        assert!(!rendered.contains("OLD-SECRET"));
        assert!(rendered.contains("[1 keys]"));
        // Unknown fields are rejected.
        assert!(serde_json::from_value::<EncryptionSpec>(json!({"key": "k", "nope": 1})).is_err());
        // Algorithm round-trips by its serde name.
        let s: EncryptionSpec =
            serde_json::from_value(json!({"key": "k", "algorithm": "aes-256-gcm"})).unwrap();
        assert_eq!(s.algorithm, EncryptionAlgorithm::Aes256Gcm);
    }

    #[test]
    fn compiled_debug_never_prints_key_material() {
        let enc = CompiledEncryption::compile(&spec("TOPSECRET")).unwrap();
        let rendered = format!("{enc:?}");
        assert!(!rendered.contains("TOPSECRET"));
    }
}
