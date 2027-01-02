//! Read a DLQ location (a local JSONL file, a directory of `*.jsonl`, or a
//! glob) back into DLQ envelopes, and expose it as a [`Source`] so `faucet
//! dlq replay` can feed the unwrapped original payloads through the normal
//! pipeline path.
//!
//! The line-parsing core ([`classify_line`]) is pure and unit-tested; file
//! IO ([`scan_files`]) is a thin shim over it. A DLQ location may contain
//! arbitrary lines (blank lines, non-faucet output), so parsing is
//! tolerant: unparseable and non-envelope lines are **skipped and counted**,
//! never fatal.

use async_trait::async_trait;
use faucet_core::{FaucetError, Source, UnwrappedEnvelope, unwrap_envelope};
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Base64 of the sealed-payload magic `FCT` — every line the jsonl sink
/// writes under an `encryption:` block starts with this, so sealed lines are
/// detectable even in builds without the `encryption` feature.
const SEALED_LINE_PREFIX: &str = "RkNU";

/// Optional decryption for DLQ lines sealed at rest by the jsonl sink's
/// `encryption:` block (#207). The default carries no keys: sealed lines are
/// still *detected* (and counted as [`LineOutcome::Undecryptable`]) so an
/// encrypted DLQ inspected without a key reports what it is instead of "all
/// lines malformed".
#[derive(Clone, Default)]
pub struct DlqDecryptor {
    #[cfg(feature = "encryption")]
    inner: Option<Arc<faucet_core::CompiledEncryption>>,
    #[cfg(feature = "encryption")]
    sealing: Option<Value>,
}

impl std::fmt::Debug for DlqDecryptor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DlqDecryptor(..)")
    }
}

/// How one raw line decodes before classification.
enum LineDecode {
    /// Not a sealed line — classify the raw text.
    Plain,
    /// Sealed and successfully decrypted — classify the plaintext.
    #[cfg(feature = "encryption")]
    Decrypted(String),
    /// The header or trailer line of a file sealed with whole-file
    /// integrity — not a record.
    #[cfg(feature = "encryption")]
    Marker,
    /// Sealed but no key / wrong key / tampered — counted, never fatal.
    Undecryptable,
}

impl DlqDecryptor {
    /// Build from user-supplied keys (`--encryption-key`, repeatable): the
    /// first entry is the current key, the rest are rotation candidates.
    /// An empty slice builds the inert default.
    pub fn from_keys(keys: &[String]) -> Result<Self, FaucetError> {
        if keys.is_empty() {
            return Ok(Self::default());
        }
        #[cfg(feature = "encryption")]
        {
            let spec = faucet_core::EncryptionSpec {
                key: keys[0].clone(),
                previous_keys: keys[1..].to_vec(),
                algorithm: Default::default(),
            };
            Ok(Self {
                inner: Some(Arc::new(faucet_core::CompiledEncryption::compile(&spec)?)),
                sealing: Some(serde_json::json!({
                    "key": keys[0],
                    "previous_keys": &keys[1..],
                })),
            })
        }
        #[cfg(not(feature = "encryption"))]
        Err(FaucetError::Config(
            "--encryption-key requires a faucet build with the `encryption` feature \
             (cargo install faucet-cli --features encryption)"
                .into(),
        ))
    }

    /// Build from a jsonl sink config's raw `encryption` block (as found in a
    /// config's `dlq:` sink), if present.
    pub fn from_config_value(value: Option<&Value>) -> Result<Self, FaucetError> {
        // The binding is only consumed under the `encryption` feature.
        #[cfg_attr(not(feature = "encryption"), allow(unused_variables))]
        let Some(value) = value else {
            return Ok(Self::default());
        };
        #[cfg(feature = "encryption")]
        {
            let spec: faucet_core::EncryptionSpec = serde_json::from_value(value.clone())
                .map_err(|e| FaucetError::Config(format!("dlq sink `encryption` block: {e}")))?;
            Ok(Self {
                inner: Some(Arc::new(faucet_core::CompiledEncryption::compile(&spec)?)),
                sealing: Some(value.clone()),
            })
        }
        #[cfg(not(feature = "encryption"))]
        Err(FaucetError::Config(
            "the config's dlq sink has an `encryption` block, but this faucet build has no \
             `encryption` feature"
                .into(),
        ))
    }

    /// The `encryption` block that seals a file with the same keys this
    /// decryptor reads, so a replay's re-failed rows stay encrypted.
    pub fn sealing_value(&self) -> Option<Value> {
        #[cfg(feature = "encryption")]
        {
            self.sealing.clone()
        }
        #[cfg(not(feature = "encryption"))]
        None
    }

    /// Verify a sealed DLQ file's whole-file integrity (header, trailers and
    /// line order) before its lines are read one by one, streaming (memory is
    /// bounded by the longest line). A file that is not sealed, or whose first
    /// line the loaded keys cannot open, is not checked (its lines are then
    /// counted as undecryptable). An unfinished last flush (lines after the
    /// final verifying trailer) is tolerated with a warning, but its lines are
    /// not covered by any trailer, so they are not read: the result is then
    /// `Some(n)`, the number of non-blank lines the readers may take (see
    /// [`for_each_verified_line`]). `None` = every line.
    pub fn verify_file(&self, file: &Path) -> Result<Option<usize>, FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            if !starts_sealed(file)? {
                if has_sealed_line(file)? {
                    return Err(FaucetError::Source(format!(
                        "DLQ file '{}' starts with a plaintext line but holds sealed lines, so \
                         its integrity cannot be checked; it is not read",
                        file.display()
                    )));
                }
                return Ok(None);
            }
            use faucet_common_file::sealed_lines::{Verdict, Verifier};
            let opens_with_key = {
                use base64::Engine as _;
                first_nonblank_line(file)?.is_some_and(|first| {
                    base64::engine::general_purpose::STANDARD
                        .decode(first.trim())
                        .is_ok_and(|b| enc.open_line(&b).is_ok())
                })
            };
            if !opens_with_key {
                return Ok(None);
            }
            let mut verifier = Verifier::new(enc);
            for_each_line(file, |line| {
                verifier.push(line);
                Ok(())
            })?;
            return match verifier.finish() {
                Ok(Verdict::UnfinishedTail { verified_lines }) => {
                    tracing::warn!(
                        file = %file.display(),
                        "DLQ file ends in an unfinished flush (no verifying trailer after its \
                         last lines); those lines are not covered by the integrity check and \
                         are not read"
                    );
                    Ok(Some(verified_lines))
                }
                Ok(_) => Ok(None),
                Err(e) => Err(FaucetError::Source(format!(
                    "DLQ file '{}' failed its integrity check ({e}) — lines may have been \
                     removed, reordered or added; it is not read",
                    file.display()
                ))),
            };
        }
        #[cfg(not(feature = "encryption"))]
        let _ = file;
        Ok(None)
    }

    /// Whether `file` is sealed with whole-file integrity under a loaded key:
    /// its discard list is then authenticated with that key.
    pub fn seals(&self, file: &Path) -> Result<bool, FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            use base64::Engine as _;
            return Ok(first_nonblank_line(file)?.is_some_and(|first| {
                first.trim().starts_with(SEALED_LINE_PREFIX)
                    && base64::engine::general_purpose::STANDARD
                        .decode(first.trim())
                        .is_ok_and(|b| enc.open_line(&b).is_ok())
            }));
        }
        let _ = file;
        Ok(false)
    }

    /// The discard-list entry recording `id` for `file`: the id itself, or —
    /// when `sealed` ([`seals`](Self::seals)) — the id sealed with the key and
    /// bound to the file's name, so an entry nobody holding the key wrote is
    /// ignored.
    pub fn discard_entry(&self, file: &Path, id: &str, sealed: bool) -> String {
        #[cfg(feature = "encryption")]
        if let (true, Some(enc)) = (sealed, &self.inner) {
            use base64::Engine as _;
            let entry = enc.encrypt_bound(id.as_bytes(), &discard_context(file));
            return format!(
                "{SEALED_DISCARD_PREFIX}{}",
                base64::engine::general_purpose::STANDARD.encode(entry)
            );
        }
        let _ = (file, sealed);
        id.to_string()
    }

    /// The ids of the lines discarded from `file`. For a file
    /// [`seals`](Self::seals) reports, only entries sealed with the key for
    /// this file count.
    pub fn discarded_ids(
        &self,
        file: &Path,
    ) -> Result<std::collections::HashSet<String>, FaucetError> {
        let (ids, plain) = self.discard_entries(file)?;
        if !plain.is_empty() {
            tracing::warn!(
                file = %file.display(),
                ignored = plain.len(),
                "DLQ discard list holds entries not sealed with the key for this file; they \
                 are ignored (`faucet dlq discard --reseal-plain` with the key re-records them)"
            );
        }
        Ok(ids)
    }

    /// The plain (unsealed) entries in the discard list of a sealed file
    /// that no sealed entry covers: lines discarded before the file was
    /// sealed, or by someone without the key. They are not honoured; empty
    /// for a file that is not sealed.
    pub fn unsealed_discards(
        &self,
        file: &Path,
    ) -> Result<std::collections::HashSet<String>, FaucetError> {
        Ok(self.discard_entries(file)?.1)
    }

    /// The honoured discard ids of `file` and, for a sealed file, the plain
    /// entries no sealed entry covers.
    fn discard_entries(
        &self,
        file: &Path,
    ) -> Result<
        (
            std::collections::HashSet<String>,
            std::collections::HashSet<String>,
        ),
        FaucetError,
    > {
        let entries = discarded_lines(file)?;
        if !self.seals(file)? {
            return Ok((entries, Default::default()));
        }
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            use base64::Engine as _;
            let context = discard_context(file);
            let ids: std::collections::HashSet<String> = entries
                .iter()
                .filter_map(|e| e.strip_prefix(SEALED_DISCARD_PREFIX))
                .filter_map(|b| base64::engine::general_purpose::STANDARD.decode(b).ok())
                .filter_map(|b| enc.decrypt_bound(&b, &context).ok())
                .filter_map(|b| String::from_utf8(b).ok())
                .collect();
            let plain = entries
                .into_iter()
                .filter(|e| !e.starts_with(SEALED_DISCARD_PREFIX) && !ids.contains(e))
                .collect();
            return Ok((ids, plain));
        }
        Ok((entries, Default::default()))
    }

    /// Whether any key is loaded.
    pub fn is_active(&self) -> bool {
        #[cfg(feature = "encryption")]
        {
            self.inner.is_some()
        }
        #[cfg(not(feature = "encryption"))]
        false
    }

    /// Stream the sealed file `file` into a new writer without the lines whose
    /// id is in `drop`, when it is a DLQ file sealed with whole-file
    /// integrity: the kept records are re-sealed under a fresh header and
    /// trailer (with the current key), so the rewritten file still verifies.
    /// `None` (and `open_out` is never called) for a file whose lines are not
    /// sealed this way, which can be filtered line by line. A sealed file
    /// needs a key, and one that fails its integrity check is refused, before
    /// anything is written.
    ///
    /// Two streaming passes (verify, then rewrite), one line in memory at a
    /// time whatever the file size (CLI-CMD-L14). The caller refuses the result
    /// when the file changed underneath, as for a plain purge.
    pub fn reseal_without_into<W: std::io::Write>(
        &self,
        file: &Path,
        drop: &std::collections::HashSet<String>,
        open_out: impl FnOnce() -> std::io::Result<W>,
    ) -> Result<Option<(W, usize)>, FaucetError> {
        let Some(first) = first_nonblank_line(file)? else {
            return Ok(None);
        };
        if !first.trim().starts_with(SEALED_LINE_PREFIX) {
            return Ok(None);
        }
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            return reseal(enc, file, drop, open_out);
        }
        #[cfg(not(feature = "encryption"))]
        let _ = (drop, open_out);
        Err(FaucetError::Config(format!(
            "DLQ file '{}' is encrypted; purging it rewrites its integrity trailer, which \
             needs the key (--encryption-key, or the config's dlq `encryption` block)",
            file.display()
        )))
    }

    /// Append the record lines of `tail` — sealed lines written to another
    /// file's chain — to the sealed file `dest`: each record is opened and
    /// sealed again into `dest`'s chain, which gets a new trailer, so `dest`
    /// still verifies whole. Header and trailer lines of the other chain are
    /// dropped; a line the keys cannot open is dropped with a warning.
    /// Returns the records carried.
    pub fn reseal_appended(&self, dest: &Path, tail: &str) -> Result<usize, FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            use base64::Engine as _;
            use faucet_common_file::sealed_lines::{Opened, open};
            let mut records = Vec::new();
            let mut unreadable = 0usize;
            for line in tail.lines().map(str::trim).filter(|l| !l.is_empty()) {
                match base64::engine::general_purpose::STANDARD
                    .decode(line)
                    .map(|b| enc.open_line(&b))
                {
                    Ok(Ok(faucet_core::SealedLine::Data(plain))) => records.push(plain),
                    Ok(Ok(_)) => {}
                    _ => unreadable += 1,
                }
            }
            if unreadable > 0 {
                tracing::warn!(
                    file = %dest.display(),
                    lines = unreadable,
                    "dlq purge: late lines the loaded keys can not open were not carried over"
                );
            }
            if records.is_empty() {
                return Ok(0);
            }
            let io = |e: std::io::Error| {
                FaucetError::Source(format!("re-sealing '{}': {e}", dest.display()))
            };
            let raw = std::fs::read(dest).map_err(io)?;
            let Opened::Sealed {
                mut seal, body_len, ..
            } = open(&raw, enc)?
            else {
                return Err(FaucetError::Source(format!(
                    "re-sealing '{}': the rewritten file is not sealed",
                    dest.display()
                )));
            };
            let mut out = raw[..body_len].to_vec();
            for r in &records {
                out.extend(seal.seal(enc, r));
            }
            out.extend(seal.trailer(enc));
            // Durable and private like the purge's own replacement (#1190
            // CLI-CMD-M2): a unique new file, synced, then renamed in.
            let tmp = super::durable::temp_path(dest, "faucet-reseal");
            let guard = super::durable::TempGuard::new(tmp.clone());
            super::durable::write_new(&tmp, dest, &out).map_err(io)?;
            super::durable::publish(&tmp, dest).map_err(io)?;
            guard.disarm();
            return Ok(records.len());
        }
        let _ = tail;
        Err(FaucetError::Config(format!(
            "DLQ file '{}' is encrypted; carrying lines into it needs the key",
            dest.display()
        )))
    }

    fn decode(&self, line: &str) -> LineDecode {
        let trimmed = line.trim();
        if !trimmed.starts_with(SEALED_LINE_PREFIX) {
            return LineDecode::Plain;
        }
        #[cfg(feature = "encryption")]
        if let Some(enc) = &self.inner {
            use base64::Engine as _;
            let Ok(sealed) = base64::engine::general_purpose::STANDARD.decode(trimmed) else {
                // Starts like a sealed line but is not base64 — let the JSON
                // classifier call it malformed.
                return LineDecode::Plain;
            };
            if !faucet_core::encryption::is_encrypted(&sealed) {
                return LineDecode::Plain;
            }
            return match enc.open_line(&sealed) {
                Ok(faucet_core::SealedLine::Data(plain)) => match String::from_utf8(plain) {
                    Ok(text) => LineDecode::Decrypted(text),
                    Err(_) => LineDecode::Undecryptable,
                },
                Ok(_) => LineDecode::Marker,
                Err(_) => LineDecode::Undecryptable,
            };
        }
        // Sealed-looking line with no key available (or an encryption-less
        // build): report it as encrypted rather than malformed.
        LineDecode::Undecryptable
    }
}

#[cfg(feature = "encryption")]
fn reseal<W: std::io::Write>(
    enc: &faucet_core::CompiledEncryption,
    file: &Path,
    drop: &std::collections::HashSet<String>,
    open_out: impl FnOnce() -> std::io::Result<W>,
) -> Result<Option<(W, usize)>, FaucetError> {
    use base64::Engine as _;
    use faucet_common_file::sealed_lines::{LineSeal, Verdict, Verifier};
    let damaged = |why: String| {
        FaucetError::Source(format!(
            "DLQ file '{}' can not be purged: {why}",
            file.display()
        ))
    };
    let write_err = |e: std::io::Error| {
        FaucetError::Source(format!("writing the re-sealed '{}': {e}", file.display()))
    };
    // Pass 1: verify the whole file before writing a byte.
    let mut verifier = Verifier::new(enc);
    for_each_line(file, |line| {
        verifier.push(line);
        Ok(())
    })?;
    match verifier.finish().map_err(|e| damaged(e.to_string()))? {
        Verdict::Whole => {}
        Verdict::Legacy | Verdict::Empty => return Ok(None),
        // An unfinished last flush is not covered by a trailer; a purge must
        // not re-seal lines nothing vouches for.
        _ => {
            return Err(damaged(
                "it ends without its trailer — the file was cut short".into(),
            ));
        }
    }
    // Pass 2: re-seal the kept records, one line in memory at a time.
    let mut out = open_out().map_err(write_err)?;
    let mut seal = LineSeal::new();
    out.write_all(&seal.header(enc)).map_err(write_err)?;
    let mut purged = 0usize;
    for_each_line(file, |line| {
        if line.trim().is_empty() {
            return Ok(());
        }
        if drop.contains(&line_id(line)) {
            purged += 1;
            return Ok(());
        }
        let sealed = base64::engine::general_purpose::STANDARD
            .decode(line.trim())
            .map_err(|e| damaged(format!("a line is not base64: {e}")))?;
        match enc.open_line(&sealed) {
            Ok(faucet_core::SealedLine::Data(plain)) => {
                out.write_all(&seal.seal(enc, &plain)).map_err(write_err)?;
            }
            Ok(_) => {}
            Err(e) => return Err(damaged(e.to_string())),
        }
        Ok(())
    })?;
    out.write_all(&seal.trailer(enc)).map_err(write_err)?;
    Ok(Some((out, purged)))
}

/// A pre-built source attached to a single [`ExpandedNode`](crate::expand::ExpandedNode)
/// so the executor runs it instead of building one from the connector
/// registry. Used only by `faucet dlq replay`, which runs exactly one
/// invocation, so the source is taken once. `Clone` shares the same cell
/// (cloning the node does not duplicate the source).
#[derive(Clone)]
pub struct SourceOverride(Arc<Mutex<Option<Box<dyn Source>>>>);

impl SourceOverride {
    /// Wrap a pre-built source.
    pub fn new(source: Box<dyn Source>) -> Self {
        Self(Arc::new(Mutex::new(Some(source))))
    }

    /// Take the source out of the cell. Returns `None` if it was already
    /// taken (a second invocation would build from the registry instead).
    pub fn take(&self) -> Option<Box<dyn Source>> {
        self.0.lock().ok().and_then(|mut g| g.take())
    }
}

impl std::fmt::Debug for SourceOverride {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SourceOverride(..)")
    }
}

/// Outcome of classifying a single line of a DLQ location.
#[derive(Debug, Clone, PartialEq)]
pub enum LineOutcome {
    /// A blank / whitespace-only line — ignored, not counted as a skip.
    Blank,
    /// A line that is not valid JSON — skipped and counted.
    Malformed,
    /// Valid JSON that is not a DLQ envelope (no `payload`) — skipped and
    /// counted.
    NonEnvelope,
    /// A line sealed by the jsonl sink's `encryption:` block that could not
    /// be decrypted (no key, wrong key, or tampering) — skipped and counted.
    Undecryptable,
    /// A parsed DLQ envelope.
    Envelope(Box<UnwrappedEnvelope>),
}

/// Classify one raw line. Pure — no IO. Blank lines are ignored; anything
/// else is either an envelope, malformed JSON, valid-but-not-an-envelope, or
/// an (un)decryptable sealed line.
pub fn classify_line(line: &str) -> LineOutcome {
    classify_line_with(line, &DlqDecryptor::default())
}

/// [`classify_line`] with decryption support: sealed lines are decrypted
/// through `dec` before classification.
pub fn classify_line_with(line: &str, dec: &DlqDecryptor) -> LineOutcome {
    if line.trim().is_empty() {
        return LineOutcome::Blank;
    }
    fn classify_text(text: &str) -> LineOutcome {
        match serde_json::from_str::<Value>(text) {
            Ok(value) => match unwrap_envelope(&value) {
                Ok(env) => LineOutcome::Envelope(Box::new(env)),
                Err(_) => LineOutcome::NonEnvelope,
            },
            Err(_) => LineOutcome::Malformed,
        }
    }
    match dec.decode(line) {
        LineDecode::Plain => classify_text(line),
        #[cfg(feature = "encryption")]
        LineDecode::Decrypted(plain) => classify_text(&plain),
        #[cfg(feature = "encryption")]
        LineDecode::Marker => LineOutcome::Blank,
        LineDecode::Undecryptable => LineOutcome::Undecryptable,
    }
}

/// Envelopes read from a DLQ location plus the tolerant-parse tallies.
#[derive(Debug, Default, Clone)]
pub struct ScanResult {
    /// Every parsed envelope, in file order.
    pub envelopes: Vec<UnwrappedEnvelope>,
    /// Non-blank lines that were not valid JSON.
    pub malformed: usize,
    /// Valid-JSON lines that were not DLQ envelopes (no `payload`).
    pub non_envelope: usize,
    /// Sealed (encrypted) lines that could not be decrypted with the
    /// available keys.
    pub undecryptable: usize,
    /// Files that were read.
    pub files_read: usize,
}

/// Suffix `faucet dlq discard` gives the file it archives discarded envelopes
/// into (`dlq.jsonl` → `dlq.jsonl.archived`).
pub const ARCHIVE_SUFFIX: &str = ".archived";

/// Suffix of the sidecar listing the envelopes `faucet dlq discard` removed
/// from a DLQ file (`dlq.jsonl` → `dlq.jsonl.discarded`). The live file is
/// never rewritten — a pipeline may be appending to it — so readers skip
/// the lines it names instead.
pub const DISCARD_SUFFIX: &str = ".discarded";

/// Whether `path` is a discard archive — the current `<file>.archived` or the
/// `<stem>.archived.jsonl` written by older versions — or a discard sidecar.
/// Directory and glob locations skip them, so a replay never re-reads
/// discarded envelopes; an archive named explicitly as the location is still
/// read.
pub fn is_archive(path: &Path) -> bool {
    path.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
        n.ends_with(ARCHIVE_SUFFIX) || n.ends_with(".archived.jsonl") || n.ends_with(DISCARD_SUFFIX)
    })
}

/// Whether a directory or glob listing leaves `path` out: a discard archive or
/// sidecar, the DLQ a replay writes its re-failures to (read it by naming it),
/// or a file a writer or `faucet dlq discard --purge` has not finished
/// (`<name>.faucet-tmp…`, `<name>.faucet-purge`).
pub fn skipped_in_listing(path: &Path) -> bool {
    is_archive(path)
        || super::plan::is_replay_failure(path)
        || path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.contains(".faucet-"))
}

/// Whether a directory entry is a JSON Lines file, compressed or not
/// (`.jsonl`, `.ndjson`, optionally `.gz` / `.zst`).
fn is_json_lines_name(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let base = name
        .strip_suffix(".gz")
        .or_else(|| name.strip_suffix(".zst"))
        .unwrap_or(name);
    base.ends_with(".jsonl") || base.ends_with(".ndjson")
}

/// Whether `file` is gzip/zstd-compressed, judged by its name.
pub fn is_compressed(file: &Path) -> bool {
    file.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".gz") || n.ends_with(".zst"))
}

/// Open a DLQ file for line reads, decoding a `.gz` / `.zst` file.
fn open_lines(
    file: &Path,
) -> Result<std::io::BufReader<Box<dyn std::io::Read + Send>>, FaucetError> {
    let f = std::fs::File::open(file)
        .map_err(|e| FaucetError::Source(format!("reading DLQ file '{}': {e}", file.display())))?;
    #[cfg(feature = "compression")]
    let reader = faucet_core::compression::wrap_sync_reader(
        f,
        faucet_core::compression::CompressionConfig::Auto.resolve(&file.to_string_lossy()),
    );
    #[cfg(not(feature = "compression"))]
    let reader: Box<dyn std::io::Read + Send> = if is_compressed(file) {
        return Err(FaucetError::Config(format!(
            "DLQ file '{}' is compressed; this build has no `compression` feature",
            file.display()
        )));
    } else {
        Box::new(f)
    };
    Ok(std::io::BufReader::new(reader))
}

/// The discard sidecar of a DLQ file.
pub fn discard_sidecar(file: &Path) -> PathBuf {
    let name = file
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("dlq.jsonl");
    file.with_file_name(format!("{name}{DISCARD_SUFFIX}"))
}

/// A line's identity in a discard sidecar: its length and a 64-bit FNV-1a
/// hash of its text.
pub fn line_id(line: &str) -> String {
    let h = line.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{}:{h:016x}", line.len())
}

/// The ids of the lines discarded from `file` (empty when none were).
pub fn discarded_lines(file: &Path) -> Result<std::collections::HashSet<String>, FaucetError> {
    match std::fs::read_to_string(discard_sidecar(file)) {
        Ok(text) => Ok(text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Default::default()),
        Err(e) => Err(FaucetError::Source(format!(
            "reading DLQ discard list for '{}': {e}",
            file.display()
        ))),
    }
}

/// Expand a DLQ location into the concrete local files to read.
///
/// * a file path → just that file,
/// * a directory → every `*.jsonl` entry directly inside it (sorted),
/// * anything containing a glob metacharacter (`*?[`) → glob matches,
///
/// in both of the last two cases without discard archives ([`is_archive`]).
///
/// Returns an error only when the location resolves to nothing (a clear
/// signal the path is wrong), so callers never silently report an empty DLQ
/// for a typo'd path.
pub fn expand_location(location: &str) -> Result<Vec<PathBuf>, FaucetError> {
    // A file sink's `{part}` template, and the `-{part}` it inserts before the
    // extension when a rollover cap is set, name numbered files (#862 M-026).
    if location.contains("{part}") {
        return numbered_parts(&location.replace("{part}", "*"), location);
    }
    match expand_plain(location) {
        Err(e) if !location.contains(['*', '?', '[']) && !Path::new(location).exists() => {
            match rolled_over_glob(location) {
                Some(glob) => numbered_parts(&glob, location).map_err(|_| e),
                None => Err(e),
            }
        }
        other => other,
    }
}

/// The files `glob` matches whose file-name `*` stands for a part number
/// (digits only), so `orders-*.jsonl` finds `orders-00001.jsonl` but never a
/// sibling pipeline's `orders-eu.jsonl`.
fn numbered_parts(glob: &str, location: &str) -> Result<Vec<PathBuf>, FaucetError> {
    let pattern = Path::new(glob)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    let files: Vec<PathBuf> = expand_plain(glob)
        .unwrap_or_default()
        .into_iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| is_numbered_part(name, &pattern))
        })
        .collect();
    if files.is_empty() {
        return Err(FaucetError::Config(format!(
            "DLQ location '{location}' {NO_FILES} (expected a .jsonl file, a directory of \
             .jsonl / .ndjson files (optionally .gz / .zst), or a glob)"
        )));
    }
    Ok(files)
}

/// Whether `name` matches `pattern` with every `*` replaced by one or more
/// digits. Pure.
fn is_numbered_part(name: &str, pattern: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or_default();
    let Some(mut rest) = name.strip_prefix(first) else {
        return false;
    };
    for literal in parts {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        rest = &rest[digits..];
        match rest.strip_prefix(literal) {
            Some(r) => rest = r,
            None => return false,
        }
    }
    rest.is_empty()
}

/// The glob matching the numbered parts a rollover cap splits `path` into:
/// `dlq/failed.jsonl` → `dlq/failed-*.jsonl`.
fn rolled_over_glob(path: &str) -> Option<String> {
    let p = Path::new(path);
    let name = p.file_name()?.to_str()?;
    let from = usize::from(name.starts_with('.'));
    let rolled = match name[from..].find('.') {
        Some(i) => format!("{}-*{}", &name[..i + from], &name[i + from..]),
        None => format!("{name}-*"),
    };
    Some(p.with_file_name(rolled).to_string_lossy().into_owned())
}

/// The wording of the error for a location that resolves to no files.
const NO_FILES: &str = "matched no files";

/// Whether `e` is [`expand_location`]'s "the location holds no files" answer
/// (nothing written yet), as opposed to an unreadable listing (R196).
pub(crate) fn is_no_files(e: &FaucetError) -> bool {
    matches!(e, FaucetError::Config(m) if m.contains(NO_FILES))
}

/// How many entries of a glob location the listing could not read (permission
/// denied on a directory, say). `expand_location` skips them; `faucet status`
/// reports the count so a partly unreadable DLQ is not shown as complete.
pub(crate) fn count_unreadable_glob_entries(location: &str) -> usize {
    if location.contains("{part}") || !location.contains(['*', '?', '[']) {
        return 0;
    }
    glob::glob(location)
        .map(|g| g.filter(Result::is_err).count())
        .unwrap_or(0)
}

fn expand_plain(location: &str) -> Result<Vec<PathBuf>, FaucetError> {
    let has_glob = location.contains(['*', '?', '[']);
    let mut files: Vec<PathBuf> = if has_glob {
        glob::glob(location)
            .map_err(|e| FaucetError::Config(format!("invalid DLQ glob '{location}': {e}")))?
            .filter_map(Result::ok)
            .filter(|p| p.is_file() && !skipped_in_listing(p))
            .collect()
    } else {
        let path = Path::new(location);
        if path.is_dir() {
            std::fs::read_dir(path)
                .map_err(|e| FaucetError::Source(format!("reading DLQ dir '{location}': {e}")))?
                .filter_map(Result::ok)
                .map(|e| e.path())
                .filter(|p| p.is_file() && is_json_lines_name(p) && !skipped_in_listing(p))
                .collect()
        } else if path.is_file() {
            vec![path.to_path_buf()]
        } else {
            Vec::new()
        }
    };
    files.sort();
    for f in &files {
        faucet_core::path_guard::check(f)?;
    }
    if files.is_empty() {
        return Err(FaucetError::Config(format!(
            "DLQ location '{location}' matched no files (expected a .jsonl file, a directory of \
             .jsonl files, or a glob)"
        )));
    }
    Ok(files)
}

/// Read and classify every line of every file, collecting envelopes and
/// tallies. Blank lines are ignored; malformed / non-envelope lines are
/// counted but never abort the scan. Holds every envelope: prefer
/// [`scan_each`] for anything that does not need them all at once.
pub fn scan_files(files: &[PathBuf], dec: &DlqDecryptor) -> Result<ScanResult, FaucetError> {
    let mut envelopes = Vec::new();
    let tally = scan_each(files, dec, |env| {
        envelopes.push(env);
        Ok(())
    })?;
    Ok(ScanResult {
        envelopes,
        malformed: tally.malformed,
        non_envelope: tally.non_envelope,
        undecryptable: tally.undecryptable,
        files_read: tally.files_read,
    })
}

/// Prefix of a discard-list entry sealed with the DLQ's key.
#[cfg(feature = "encryption")]
const SEALED_DISCARD_PREFIX: &str = "sealed:";

#[cfg(feature = "encryption")]
fn discard_context(file: &Path) -> Vec<u8> {
    let name = file.file_name().map(|n| n.to_string_lossy().into_owned());
    format!("faucet-dlq-discard\0{}", name.unwrap_or_default()).into_bytes()
}

/// Whether any line of `file` is a sealed line.
#[cfg(feature = "encryption")]
fn has_sealed_line(file: &Path) -> Result<bool, FaucetError> {
    use base64::Engine as _;
    let mut found = false;
    for_each_line(file, |line| {
        let t = line.trim();
        found = found
            || (t.starts_with(SEALED_LINE_PREFIX)
                && base64::engine::general_purpose::STANDARD
                    .decode(t)
                    .is_ok_and(|b| faucet_core::encryption::is_encrypted(&b)));
        Ok(())
    })?;
    Ok(found)
}

/// Whether `file`'s first non-blank line is sealed by the jsonl sink's
/// `encryption:` block (reads one line).
pub fn starts_sealed(file: &Path) -> Result<bool, FaucetError> {
    Ok(first_nonblank_line(file)?.is_some_and(|l| l.trim().starts_with(SEALED_LINE_PREFIX)))
}

/// `file`'s first non-blank line, if any.
fn first_nonblank_line(file: &Path) -> Result<Option<String>, FaucetError> {
    use std::io::BufRead;
    let read_err = |e: std::io::Error| {
        FaucetError::Source(format!("reading DLQ file '{}': {e}", file.display()))
    };
    let reader = open_lines(file)?;
    for line in reader.lines() {
        let line = line.map_err(read_err)?;
        if !line.trim().is_empty() {
            return Ok(Some(line));
        }
    }
    Ok(None)
}

/// The tolerant-parse tallies of a [`scan_each`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScanTally {
    /// Non-blank lines that were not valid JSON.
    pub malformed: usize,
    /// Valid-JSON lines that were not DLQ envelopes.
    pub non_envelope: usize,
    /// Sealed lines that could not be decrypted.
    pub undecryptable: usize,
    /// Plain discard entries of sealed files that are not honoured (see
    /// [`DlqDecryptor::unsealed_discards`]).
    pub unsealed_discards: usize,
    /// Files that were read.
    pub files_read: usize,
}

/// Stream every line of every file (newline stripped, as `str::lines` does)
/// to `visit`, one line in memory at a time.
pub fn for_each_line(
    file: &Path,
    visit: impl FnMut(&str) -> Result<(), FaucetError>,
) -> Result<(), FaucetError> {
    for_each_line_within(file, MAX_DLQ_LINE_BYTES, visit)
}

fn for_each_line_within(
    file: &Path,
    max_line: usize,
    mut visit: impl FnMut(&str) -> Result<(), FaucetError>,
) -> Result<(), FaucetError> {
    use std::io::{BufRead, Read};
    let read_err = |e: std::io::Error| {
        FaucetError::Source(format!("reading DLQ file '{}': {e}", file.display()))
    };
    let mut reader = open_lines(file)?;
    let mut buf: Vec<u8> = Vec::new();
    loop {
        buf.clear();
        // At most max_line + 1 bytes of a line are held: a file that is one
        // enormous line (a minified export, a binary) is counted as an
        // unreadable line, never loaded whole (E-P-12).
        let read = (&mut reader)
            .take(max_line as u64 + 1)
            .read_until(b'\n', &mut buf)
            .map_err(read_err)?;
        if read == 0 {
            return Ok(());
        }
        if buf.len() > max_line && buf.last() != Some(&b'\n') {
            // Skip the rest of the line without keeping it.
            loop {
                let (skip, done) = {
                    let chunk = reader.fill_buf().map_err(read_err)?;
                    if chunk.is_empty() {
                        (0, true)
                    } else if let Some(i) = chunk.iter().position(|b| *b == b'\n') {
                        (i + 1, true)
                    } else {
                        (chunk.len(), false)
                    }
                };
                reader.consume(skip);
                if done {
                    break;
                }
            }
            visit(OVERSIZE_LINE)?;
            continue;
        }
        let line = std::str::from_utf8(&buf).map_err(|e| {
            read_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("stream did not contain valid UTF-8: {e}"),
            ))
        })?;
        let text = line.strip_suffix('\n').unwrap_or(line);
        let text = text.strip_suffix('\r').unwrap_or(text);
        visit(text)?;
    }
}

/// The longest DLQ line read into memory; a longer one is reported to the
/// visitor as [`OVERSIZE_LINE`] (not JSON, so it counts as unreadable).
pub const MAX_DLQ_LINE_BYTES: usize = 64 * 1024 * 1024;

/// What the visitor is given in place of a line over [`MAX_DLQ_LINE_BYTES`].
pub const OVERSIZE_LINE: &str = "<line over the DLQ line size limit>";

/// [`for_each_line`] limited to the first `limit` non-blank lines (all when
/// `None`): the lines a [`DlqDecryptor::verify_file`] verdict covers.
pub fn for_each_verified_line(
    file: &Path,
    limit: Option<usize>,
    mut visit: impl FnMut(&str) -> Result<(), FaucetError>,
) -> Result<(), FaucetError> {
    let mut seen = 0usize;
    for_each_line(file, |line| {
        if !line.trim().is_empty() {
            seen += 1;
            if limit.is_some_and(|n| seen > n) {
                return Ok(());
            }
        }
        visit(line)
    })
}

/// Classify every line of every file and hand each envelope to `visit`,
/// reading line by line so memory stays bounded by the longest line.
/// Discarded lines are skipped.
pub fn scan_each(
    files: &[PathBuf],
    dec: &DlqDecryptor,
    mut visit: impl FnMut(UnwrappedEnvelope) -> Result<(), FaucetError>,
) -> Result<ScanTally, FaucetError> {
    let mut out = ScanTally::default();
    for file in files {
        let limit = dec.verify_file(file)?;
        let (discarded, plain) = dec.discard_entries(file)?;
        out.unsealed_discards += plain.len();
        for_each_verified_line(file, limit, |line| {
            if !discarded.is_empty() && discarded.contains(&line_id(line)) {
                return Ok(());
            }
            match classify_line_with(line, dec) {
                LineOutcome::Blank => {}
                LineOutcome::Malformed => out.malformed += 1,
                LineOutcome::NonEnvelope => out.non_envelope += 1,
                LineOutcome::Undecryptable => out.undecryptable += 1,
                LineOutcome::Envelope(env) => visit(*env)?,
            }
            Ok(())
        })?;
        out.files_read += 1;
    }
    Ok(out)
}

/// Whether an envelope matches an optional reason filter. `None` matches
/// everything; a legacy envelope with no `reason` field never matches an
/// explicit filter.
pub fn reason_matches(env: &UnwrappedEnvelope, filter: Option<&str>) -> bool {
    match filter {
        None => true,
        Some(want) => env.reason.as_deref() == Some(want),
    }
}

/// A [`Source`] over a DLQ location that yields the **unwrapped original
/// payloads** (optionally filtered by reason), so a replay run feeds them
/// through the referenced config's transforms / quality / contract / sink.
///
/// It has no `state_key`, so the executor never wraps it for bookmarking —
/// a replay is a fresh, whole-location read.
pub struct DlqReaderSource {
    files: Vec<PathBuf>,
    reason: Option<String>,
    dec: DlqDecryptor,
    target: Option<ReplayTarget>,
    foreign: Option<ForeignMasking>,
}

/// Masking for envelopes a replay's own row cannot be shown to have written:
/// their payloads were masked for another destination, if at all.
#[derive(Clone)]
#[cfg_attr(not(feature = "masking"), allow(dead_code))]
pub struct ForeignMasking {
    own: ReplayTarget,
    #[cfg(feature = "masking")]
    masking: Option<Arc<faucet_core::CompiledMasking>>,
    #[cfg(feature = "masking")]
    proof: Option<super::proof::ProofCheck>,
}

impl ForeignMasking {
    /// Mask with `masking` (the target sink's rules) every payload `own` did
    /// not provably write.
    #[cfg(feature = "masking")]
    pub fn new(own: ReplayTarget, masking: Option<Arc<faucet_core::CompiledMasking>>) -> Self {
        Self {
            own,
            masking,
            proof: None,
        }
    }

    /// Also mask every payload whose signed masking record does not verify
    /// against `proof`.
    #[cfg(feature = "masking")]
    pub fn with_proof(mut self, proof: Option<super::proof::ProofCheck>) -> Self {
        self.proof = proof;
        self
    }

    #[cfg(feature = "masking")]
    fn already_masked(&self, env: &UnwrappedEnvelope) -> bool {
        self.own.wrote(env) && self.proof.as_ref().is_none_or(|p| p.holds(env))
    }

    /// The payload as the replay writes it; `None` when it is not shown to
    /// be masked already and a `hash` or `tokenize` rule would rewrite it,
    /// since masking it again would hash a value that may be hashed already.
    fn apply(&self, env: UnwrappedEnvelope) -> Option<Value> {
        #[cfg(feature = "masking")]
        if let Some(m) = &self.masking
            && !self.already_masked(&env)
        {
            let mut out = faucet_core::apply_masking(vec![env.payload], m);
            if out
                .hits
                .iter()
                .any(|h| matches!(h.action, "hash" | "tokenize"))
            {
                return None;
            }
            return Some(out.records.pop().unwrap_or(Value::Null));
        }
        Some(env.payload)
    }

    /// Whether `apply` leaves `env` out of the replay.
    pub fn refuses(&self, env: &UnwrappedEnvelope) -> bool {
        self.apply(env.clone()).is_none()
    }
}

/// An envelope's payload as a replay writes it, if it is replayed.
fn replayed(env: UnwrappedEnvelope, foreign: Option<&ForeignMasking>) -> Option<Value> {
    match foreign {
        Some(f) => f.apply(env),
        None => Some(env.payload),
    }
}

/// The pipeline and row a replay writes into. A DLQ location is often shared
/// (a pipeline-level `dlq:` is inherited by every matrix row), so a replay
/// keeps only the envelopes that row wrote: replaying another row's dead
/// letters would land them in the wrong destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayTarget {
    /// The config's `name:`; `None` when the config has none, so the
    /// pipeline that wrote an envelope cannot be compared.
    pub pipeline: Option<String>,
    /// The target row's id.
    pub row: String,
}

impl ReplayTarget {
    /// Whether `env` was written by this pipeline and row. An envelope that
    /// does not say who wrote it (no or empty `pipeline` / `row`) matches;
    /// partitions of one row (`<row>::partition::<n>`) share a destination,
    /// so they match each other.
    pub fn matches(&self, env: &UnwrappedEnvelope) -> bool {
        let pipeline_ok = match (&self.pipeline, env.pipeline.as_deref()) {
            (Some(want), Some(got)) if !got.is_empty() => want == got,
            _ => true,
        };
        let row_ok = match env.row.as_deref() {
            Some(got) if !got.is_empty() => {
                got == self.row || partition_base(got) == partition_base(&self.row)
            }
            _ => true,
        };
        pipeline_ok && row_ok
    }

    /// Whether `env` names this pipeline and row as its writer (an envelope
    /// that names no writer does not).
    pub fn wrote(&self, env: &UnwrappedEnvelope) -> bool {
        let got = env.pipeline.as_deref().filter(|p| !p.is_empty());
        let pipeline_ok = match (&self.pipeline, got) {
            (Some(want), Some(got)) => want == got,
            (None, None) => true,
            _ => false,
        };
        let row_ok = env
            .row
            .as_deref()
            .is_some_and(|got| !got.is_empty() && partition_base(got) == partition_base(&self.row));
        pipeline_ok && row_ok
    }
}

/// The row a partition invocation id (`<row>::partition::<n>`) belongs to.
fn partition_base(id: &str) -> &str {
    id.split("::partition::").next().unwrap_or(id)
}

/// Whether an envelope is replayed: its reason matches and, when a target is
/// set, the target's pipeline and row wrote it.
pub fn replay_selects(
    env: &UnwrappedEnvelope,
    reason: Option<&str>,
    target: Option<&ReplayTarget>,
) -> bool {
    reason_matches(env, reason) && target.is_none_or(|t| t.matches(env))
}

impl DlqReaderSource {
    /// Build a reader over the already-expanded `files`, keeping only
    /// envelopes whose reason matches `reason` (if set). Sealed lines are
    /// decrypted through `dec`.
    pub fn new(files: Vec<PathBuf>, reason: Option<String>, dec: DlqDecryptor) -> Self {
        Self {
            files,
            reason,
            dec,
            target: None,
            foreign: None,
        }
    }

    /// Mask the payloads the replay's own row did not write
    /// ([`ForeignMasking`]).
    pub fn with_foreign_masking(mut self, foreign: Option<ForeignMasking>) -> Self {
        self.foreign = foreign;
        self
    }

    /// Keep only the envelopes `target` wrote (see [`ReplayTarget`]).
    pub fn with_target(mut self, target: Option<ReplayTarget>) -> Self {
        self.target = target;
        self
    }
}

/// The error a panicked blocking reader task surfaces as.
fn reader_panicked(e: tokio::task::JoinError) -> FaucetError {
    FaucetError::Source(format!("DLQ reader task panicked: {e}"))
}

#[async_trait]
impl Source for DlqReaderSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let files = self.files.clone();
        let reason = self.reason.clone();
        let target = self.target.clone();
        let dec = self.dec.clone();
        let foreign = self.foreign.clone();
        // Blocking file IO off the async runtime.
        tokio::task::spawn_blocking(move || {
            let mut out = Vec::new();
            scan_each(&files, &dec, |env| {
                if replay_selects(&env, reason.as_deref(), target.as_ref()) {
                    out.extend(replayed(env, foreign.as_ref()));
                }
                Ok(())
            })
            .map(|_| out)
        })
        .await
        .map_err(reader_panicked)?
    }

    /// Reads the files line by line on a blocking thread and yields
    /// `batch_size` payloads at a time, so a large DLQ is never held whole.
    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> std::pin::Pin<
        Box<dyn futures::Stream<Item = Result<faucet_core::StreamPage, FaucetError>> + Send + 'a>,
    > {
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let files = self.files.clone();
        let reason = self.reason.clone();
        let target = self.target.clone();
        let dec = self.dec.clone();
        let foreign = self.foreign.clone();
        Box::pin(faucet_core::async_stream::try_stream! {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Vec<Value>, FaucetError>>(2);
            let reader = tokio::task::spawn_blocking(move || {
                let mut page = Vec::new();
                let scanned = scan_each(&files, &dec, |env| {
                    if replay_selects(&env, reason.as_deref(), target.as_ref()) {
                        page.extend(replayed(env, foreign.as_ref()));
                        if page.len() >= chunk {
                            tx.blocking_send(Ok(std::mem::take(&mut page)))
                                .map_err(|_| FaucetError::Source("DLQ reader stopped".into()))?;
                        }
                    }
                    Ok(())
                });
                let last = match scanned {
                    Ok(_) if page.is_empty() => return,
                    Ok(_) => Ok(page),
                    Err(e) => Err(e),
                };
                let _ = tx.blocking_send(last);
            });
            while let Some(page) = rx.recv().await {
                yield faucet_core::StreamPage { records: page?, bookmark: None };
            }
            reader
                .await
                .map_err(reader_panicked)?;
        })
    }

    fn connector_name(&self) -> &'static str {
        "dlq-reader"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_over_the_limit_is_reported_not_loaded_and_reading_goes_on() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("d.jsonl");
        let long = "x".repeat(5_000);
        std::fs::write(&path, format!("{{\"a\":1}}\n{long}\n{{\"b\":2}}\r\n{long}")).unwrap();
        let mut seen = Vec::new();
        for_each_line_within(&path, 100, |l| {
            seen.push(l.to_string());
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            vec![
                "{\"a\":1}".to_string(),
                OVERSIZE_LINE.to_string(),
                "{\"b\":2}".to_string(),
                OVERSIZE_LINE.to_string(),
            ]
        );
    }

    use serde_json::json;
    use std::io::Write;

    fn envelope_line(reason: &str, payload: Value) -> String {
        json!({
            "error": { "kind": "Sink", "message": "boom" },
            "reason": reason,
            "payload": payload,
            "ts_ms": 1,
            "sink": "pg",
            "pipeline": "etl",
            "row": "",
            "record_index": 0,
        })
        .to_string()
    }

    #[test]
    fn numbered_locations_expand_to_their_parts() {
        let dir = tempfile::tempdir().unwrap();
        let part = dir.path().join("f-00001.jsonl");
        std::fs::write(&part, "x\n").unwrap();
        let tpl = format!("{}/f-{{part}}.jsonl", dir.path().display());
        assert_eq!(expand_location(&tpl).unwrap(), vec![part.clone()]);
        let rolled = format!("{}/f.jsonl", dir.path().display());
        assert_eq!(expand_location(&rolled).unwrap(), vec![part]);
        let missing = format!("{}/g.jsonl", dir.path().display());
        assert!(
            expand_location(&missing)
                .unwrap_err()
                .to_string()
                .contains("g.jsonl")
        );
        assert_eq!(
            rolled_over_glob("d/.h.jsonl").as_deref(),
            Some("d/.h-*.jsonl")
        );
        assert_eq!(rolled_over_glob("d/noext").as_deref(), Some("d/noext-*"));
    }

    #[test]
    fn the_rollover_fallback_matches_only_numbered_parts() {
        let dir = tempfile::tempdir().unwrap();
        let sibling = dir.path().join("orders-eu.jsonl");
        std::fs::write(&sibling, "x\n").unwrap();
        let missing = format!("{}/orders.jsonl", dir.path().display());
        assert!(
            expand_location(&missing).is_err(),
            "a sibling DLQ is not a part"
        );
        let tpl = format!("{}/orders-{{part}}.jsonl", dir.path().display());
        assert!(expand_location(&tpl).is_err());
        let part = dir.path().join("orders-00002.jsonl");
        std::fs::write(&part, "x\n").unwrap();
        assert_eq!(expand_location(&missing).unwrap(), vec![part.clone()]);
        assert_eq!(expand_location(&tpl).unwrap(), vec![part]);
        assert!(is_numbered_part("a-1-b-22.jsonl", "a-*-b-*.jsonl"));
        assert!(!is_numbered_part("a--b-22.jsonl", "a-*-b-*.jsonl"));
        assert!(!is_numbered_part("a-1.jsonl.bak", "a-*.jsonl"));
        assert!(!is_numbered_part("b-1.jsonl", "a-*.jsonl"));
        assert!(!is_numbered_part("a-1-c-2.jsonl", "a-*-b-*.jsonl"));
        assert!(is_numbered_part("plain.jsonl", "plain.jsonl"));
    }

    #[test]
    fn sealed_probe_reads_the_first_non_blank_line() {
        let (_dir, blank) = write_tmp("blank.jsonl", "\n  \n");
        assert!(!starts_sealed(&blank).unwrap());
        let (_dir2, plain) = write_tmp("plain.jsonl", "\n{\"a\":1}\n");
        assert!(!starts_sealed(&plain).unwrap());
        let err = starts_sealed(&blank.with_file_name("absent.jsonl"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("reading DLQ file") && err.contains("absent.jsonl"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn a_panicked_reader_task_is_a_source_error() {
        let join = tokio::task::spawn_blocking(|| panic!("boom"))
            .await
            .unwrap_err();
        let err = reader_panicked(join).to_string();
        assert!(err.contains("DLQ reader task panicked"), "{err}");
    }

    #[tokio::test]
    async fn batch_size_zero_streams_one_page() {
        use futures::StreamExt;
        let mut body = String::new();
        for i in 0..3 {
            body.push_str(&envelope_line("quality", json!({"id": i})));
            body.push('\n');
        }
        let (_dir, path) = write_tmp("dlq.jsonl", &body);
        let source = DlqReaderSource::new(vec![path], None, DlqDecryptor::default());
        let ctx = HashMap::new();
        let pages: Vec<_> = source.stream_pages(&ctx, 0).collect().await;
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].as_ref().unwrap().records.len(), 3);
    }

    #[test]
    fn classify_line_blank_is_ignored() {
        assert_eq!(classify_line(""), LineOutcome::Blank);
        assert_eq!(classify_line("   \t "), LineOutcome::Blank);
    }

    #[test]
    fn classify_line_malformed_json() {
        assert_eq!(classify_line("{not json"), LineOutcome::Malformed);
        assert_eq!(classify_line("just text"), LineOutcome::Malformed);
    }

    #[test]
    fn classify_line_valid_json_but_not_envelope() {
        assert_eq!(classify_line(r#"{"a":1}"#), LineOutcome::NonEnvelope);
        assert_eq!(classify_line("[1,2,3]"), LineOutcome::NonEnvelope);
    }

    #[test]
    fn classify_line_parses_envelope() {
        let line = envelope_line("quality", json!({"id": 7}));
        match classify_line(&line) {
            LineOutcome::Envelope(env) => {
                assert_eq!(env.payload, json!({"id": 7}));
                assert_eq!(env.reason.as_deref(), Some("quality"));
            }
            other => panic!("expected envelope, got {other:?}"),
        }
    }

    #[test]
    fn reason_matches_filter() {
        let env = UnwrappedEnvelope {
            payload: json!({}),
            reason: Some("contract".into()),
            error_kind: None,
            error_message: None,
            record_index: None,
            pipeline: None,
            row: None,
            sink: None,
            ts_ms: None,
            masking: None,
        };
        assert!(reason_matches(&env, None));
        assert!(reason_matches(&env, Some("contract")));
        assert!(!reason_matches(&env, Some("quality")));
        // A legacy envelope with no reason never matches an explicit filter.
        let legacy = UnwrappedEnvelope {
            reason: None,
            ..env
        };
        assert!(reason_matches(&legacy, None));
        assert!(!reason_matches(&legacy, Some("quality")));
    }

    fn write_tmp(name: &str, body: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        f.flush().unwrap();
        (dir, path)
    }

    #[test]
    fn scan_files_counts_skips_and_collects_envelopes() {
        let body = format!(
            "{}\n\n{}\nnot json\n{{\"a\":1}}\n",
            envelope_line("quality", json!({"id": 1})),
            envelope_line("contract", json!({"id": 2})),
        );
        let (_dir, path) = write_tmp("dlq.jsonl", &body);
        let scan = scan_files(&[path], &DlqDecryptor::default()).unwrap();
        assert_eq!(scan.envelopes.len(), 2);
        assert_eq!(scan.malformed, 1);
        assert_eq!(scan.non_envelope, 1);
        assert_eq!(scan.files_read, 1);
    }

    #[tokio::test]
    async fn the_reader_streams_payloads_page_by_page() {
        use futures::StreamExt;
        let mut body = String::new();
        for i in 0..5 {
            body.push_str(&envelope_line("quality", json!({"id": i})));
            body.push_str("\r\n");
        }
        body.push_str(&envelope_line("contract", json!({"id": 99})));
        let (_dir, path) = write_tmp("dlq.jsonl", &body);
        let source =
            DlqReaderSource::new(vec![path], Some("quality".into()), DlqDecryptor::default());
        let ctx = HashMap::new();
        let pages: Vec<_> = source.stream_pages(&ctx, 2).collect().await;
        let sizes: Vec<usize> = pages
            .iter()
            .map(|p| p.as_ref().unwrap().records.len())
            .collect();
        assert_eq!(sizes, vec![2, 2, 1]);
        assert_eq!(pages[2].as_ref().unwrap().records[0], json!({"id": 4}));
        let all = source.fetch_with_context(&ctx).await.unwrap();
        assert_eq!(all.len(), 5);
    }

    #[tokio::test]
    async fn the_streamed_reader_reports_a_missing_file() {
        use futures::StreamExt;
        let source = DlqReaderSource::new(
            vec![PathBuf::from("/nonexistent/dlq.jsonl")],
            None,
            DlqDecryptor::default(),
        );
        let ctx = HashMap::new();
        let pages: Vec<_> = source.stream_pages(&ctx, 2).collect().await;
        assert!(pages.iter().any(Result::is_err), "{pages:?}");
    }

    #[test]
    fn expand_location_glob_matches_multiple_files() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a.jsonl", "b.jsonl"] {
            std::fs::write(dir.path().join(name), "\n").unwrap();
        }
        std::fs::write(dir.path().join("skip.txt"), "\n").unwrap();
        let pattern = format!("{}/*.jsonl", dir.path().display());
        let got = expand_location(&pattern).unwrap();
        assert_eq!(got.len(), 2, "glob matches both .jsonl files, not the .txt");
        // A glob that matches nothing errors.
        assert!(expand_location(&format!("{}/*.none", dir.path().display())).is_err());
    }

    #[test]
    fn listings_skip_replay_failures_and_unfinished_files() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "dlq.jsonl",
            "replay-failed.jsonl",
            "dlq.replay-failed.jsonl",
            "dlq.jsonl.faucet-tmp",
            "dlq.jsonl.faucet-purge",
            "dlq.jsonl.faucet-tmp-upload-1",
        ] {
            std::fs::write(dir.path().join(name), "\n").unwrap();
        }
        let only = vec![dir.path().join("dlq.jsonl")];
        assert_eq!(expand_location(dir.path().to_str().unwrap()).unwrap(), only);
        assert_eq!(
            expand_location(&format!("{}/*", dir.path().display())).unwrap(),
            only
        );
        let named = dir.path().join("replay-failed.jsonl");
        assert_eq!(
            expand_location(named.to_str().unwrap()).unwrap(),
            vec![named]
        );
    }

    #[cfg(feature = "compression")]
    #[test]
    fn compressed_and_ndjson_files_are_listed_and_decoded() {
        let dir = tempfile::tempdir().unwrap();
        let line = serde_json::json!({
            "error": {"kind": "QualityFailure", "message": "x"},
            "reason": "quality",
            "payload": {"id": 1},
            "ts_ms": 1,
        })
        .to_string();
        use faucet_core::compression::{Compression, compress_buf};
        let body = format!("{line}\n");
        std::fs::write(
            dir.path().join("a.jsonl.gz"),
            compress_buf(body.as_bytes(), Compression::Gzip).unwrap(),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("b.ndjson.zst"),
            compress_buf(body.as_bytes(), Compression::Zstd).unwrap(),
        )
        .unwrap();
        std::fs::write(dir.path().join("c.ndjson"), format!("{line}\n")).unwrap();
        let files = expand_location(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(files.len(), 3, "{files:?}");
        let scan = scan_files(&files, &DlqDecryptor::default()).unwrap();
        assert_eq!(scan.envelopes.len(), 3);
        assert_eq!(scan.malformed, 0);
    }

    #[test]
    fn expand_location_file_dir_and_missing() {
        let (dir, path) = write_tmp("dlq.jsonl", "\n");
        // single file
        assert_eq!(
            expand_location(path.to_str().unwrap()).unwrap(),
            vec![path.clone()]
        );
        // directory → the .jsonl inside
        let got = expand_location(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(got, vec![path]);
        // missing path → error
        assert!(expand_location(dir.path().join("nope.jsonl").to_str().unwrap()).is_err());
    }

    #[test]
    fn directory_and_glob_locations_skip_discard_archives() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "dlq.jsonl",
            "dlq.jsonl.archived",
            "old.archived.jsonl",
            "other.jsonl",
        ] {
            std::fs::write(dir.path().join(name), "\n").unwrap();
        }
        let names = |files: Vec<PathBuf>| -> Vec<String> {
            files
                .iter()
                .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
                .collect()
        };
        assert_eq!(
            names(expand_location(dir.path().to_str().unwrap()).unwrap()),
            ["dlq.jsonl", "other.jsonl"]
        );
        assert_eq!(
            names(expand_location(&format!("{}/*", dir.path().display())).unwrap()),
            ["dlq.jsonl", "other.jsonl"]
        );
        let explicit = dir.path().join("dlq.jsonl.archived");
        assert_eq!(
            expand_location(explicit.to_str().unwrap()).unwrap(),
            vec![explicit],
            "an archive named explicitly is still read"
        );
        assert!(is_archive(Path::new("a/old.archived.jsonl")));
        assert!(!is_archive(Path::new("a/archived.jsonl.d/x.jsonl")));
    }

    #[cfg(feature = "masking")]
    mod masking_proof {
        use super::*;
        use crate::dlq_replay::proof::ProofCheck;
        use faucet_core::masking::proof::derive_key;

        fn spec(key: &str) -> faucet_core::MaskingSpec {
            serde_json::from_value(json!({
                "key": key,
                "rules": [{"match": {"fields": ["email"]}, "action": {"type": "hash"}}]
            }))
            .unwrap()
        }

        fn own() -> ReplayTarget {
            ReplayTarget {
                pipeline: Some("etl".into()),
                row: "r".into(),
            }
        }

        fn signed(payload: Value, key: &[u8], spec_key: &str) -> Value {
            let mut e = json!({"pipeline": "etl", "row": "r", "payload": payload});
            let rules = faucet_core::masking::proof::rules_fingerprint(
                &crate::dlq_replay::proof::destination_rules(&spec(spec_key), &["out"]),
                Some(spec_key),
                key,
            );
            faucet_core::masking::MaskingProof::new(key.to_vec(), Some("t"), rules).sign(&mut e);
            e
        }

        fn replay_one(e: &Value, check: Option<ProofCheck>) -> Option<Value> {
            let masking = Arc::new(
                faucet_core::CompiledMasking::compile_for_sink(&spec("k1"), &["out"]).unwrap(),
            );
            let foreign = ForeignMasking::new(own(), Some(masking)).with_proof(check);
            replayed(unwrap_envelope(e).unwrap(), Some(&foreign))
        }

        fn check(keys: Vec<Vec<u8>>) -> Option<ProofCheck> {
            Some(ProofCheck::for_tests(spec("k1"), &["out"], Some("t"), keys))
        }

        #[test]
        fn rows_without_a_valid_masking_proof_are_not_hashed_again() {
            let key = derive_key(b"vault", "dlq-masking");
            let bare = json!({"pipeline": "etl", "row": "r", "payload": {"email": "a@b.co"}});
            assert_eq!(replay_one(&bare, check(vec![key.clone()])), None);
            assert_eq!(
                replay_one(&bare, None).unwrap()["email"],
                "a@b.co",
                "local replays trust the row"
            );
            let signed_bare = signed(json!({"email": "a@b.co"}), &key, "k1");
            assert_eq!(
                replay_one(&signed_bare, check(Vec::new())),
                None,
                "no key on the replaying server"
            );
            let other_row = json!({"pipeline": "etl", "row": "other", "payload": {"email": "h"}});
            assert_eq!(replay_one(&other_row, None), None, "another row wrote it");
            let untouched = json!({"pipeline": "etl", "row": "r", "payload": {"id": 1}});
            assert_eq!(
                replay_one(&untouched, check(vec![key])),
                Some(json!({"id": 1})),
                "no hash rule rewrites it"
            );
        }

        #[test]
        fn idempotent_rules_are_applied_again() {
            let spec: faucet_core::MaskingSpec = serde_json::from_value(json!({
                "rules": [
                    {"match": {"fields": ["ssn"]}, "action": {"type": "redact"}},
                    {"match": {"fields": ["card"]}, "action": {"type": "partial", "keep_last": 4}}
                ]
            }))
            .unwrap();
            let masking =
                Arc::new(faucet_core::CompiledMasking::compile_for_sink(&spec, &["out"]).unwrap());
            let foreign = ForeignMasking::new(own(), Some(masking)).with_proof(Some(
                ProofCheck::for_tests(spec, &["out"], Some("t"), Vec::new()),
            ));
            let e = json!({"pipeline": "etl", "row": "r",
                           "payload": {"ssn": "123-45-6789", "card": "4111111111111111"}});
            let env = unwrap_envelope(&e).unwrap();
            assert!(!foreign.refuses(&env));
            let once = replayed(env, Some(&foreign)).unwrap();
            assert_eq!(once["ssn"], "***");
            assert_eq!(once["card"], "************1111");
            let again = json!({"pipeline": "etl", "row": "r", "payload": once.clone()});
            assert_eq!(
                replayed(unwrap_envelope(&again).unwrap(), Some(&foreign)).unwrap(),
                once
            );
        }

        #[test]
        fn replay_keeps_rows_masked_under_the_current_rules() {
            let key = derive_key(b"vault", "dlq-masking");
            let e = signed(json!({"email": "already-hashed"}), &key, "k1");
            assert_eq!(
                replay_one(&e, check(vec![key])).unwrap()["email"],
                "already-hashed"
            );
        }

        #[test]
        fn a_forged_masking_claim_is_not_replayed() {
            let key = derive_key(b"vault", "dlq-masking");
            let mut e = signed(json!({"email": "x"}), &key, "k1");
            e["payload"]["email"] = json!("a@b.co");
            assert_eq!(replay_one(&e, check(vec![key.clone()])), None);
            let mut e = signed(
                json!({"email": "a@b.co"}),
                &derive_key(b"other", "dlq-masking"),
                "k1",
            );
            e["row"] = json!("r");
            assert_eq!(replay_one(&e, check(vec![key])), None);
        }

        #[test]
        fn changed_rules_leave_the_row_out() {
            let key = derive_key(b"vault", "dlq-masking");
            let e = signed(json!({"email": "old-hash"}), &key, "k0");
            assert_eq!(replay_one(&e, check(vec![key])), None);
        }

        #[test]
        fn rotated_keys_still_verify() {
            let old = derive_key(b"old-vault", "dlq-masking");
            let new = derive_key(b"new-vault", "dlq-masking");
            let e = signed(json!({"email": "kept"}), &old, "k1");
            assert_eq!(
                replay_one(&e, check(vec![new, old])).unwrap()["email"],
                "kept"
            );
        }
    }

    #[tokio::test]
    async fn dlq_reader_source_yields_filtered_payloads() {
        let body = format!(
            "{}\n{}\n",
            envelope_line("quality", json!({"id": 1})),
            envelope_line("contract", json!({"id": 2})),
        );
        let (_dir, path) = write_tmp("dlq.jsonl", &body);
        // No filter → both payloads.
        let src = DlqReaderSource::new(vec![path.clone()], None, DlqDecryptor::default());
        let all = src.fetch_all().await.unwrap();
        assert_eq!(all, vec![json!({"id": 1}), json!({"id": 2})]);
        // Reason filter → only matching payloads.
        let src =
            DlqReaderSource::new(vec![path], Some("contract".into()), DlqDecryptor::default());
        let filtered = src.fetch_all().await.unwrap();
        assert_eq!(filtered, vec![json!({"id": 2})]);
    }

    #[test]
    fn replay_target_matches_its_own_rows() {
        let env = |pipeline: Option<&str>, row: Option<&str>| UnwrappedEnvelope {
            payload: json!({}),
            reason: Some("partial".into()),
            error_kind: None,
            error_message: None,
            record_index: None,
            pipeline: pipeline.map(Into::into),
            row: row.map(Into::into),
            sink: None,
            ts_ms: None,
            masking: None,
        };
        let t = ReplayTarget {
            pipeline: Some("etl".into()),
            row: "us".into(),
        };
        assert!(t.matches(&env(Some("etl"), Some("us"))));
        assert!(!t.matches(&env(Some("etl"), Some("eu"))));
        assert!(!t.matches(&env(Some("other"), Some("us"))));
        assert!(t.matches(&env(None, None)), "unlabelled envelopes match");
        assert!(t.matches(&env(Some(""), Some(""))));
        assert!(t.matches(&env(Some("etl"), Some("us::partition::0002"))));
        let part = ReplayTarget {
            pipeline: None,
            row: "us::partition::0001".into(),
        };
        assert!(part.matches(&env(Some("anything"), Some("us::partition::0002"))));
        assert!(part.matches(&env(Some("x"), Some("us"))));
        assert!(!part.matches(&env(Some("x"), Some("usa"))));
        assert!(replay_selects(&env(None, Some("eu")), None, None));
        assert!(!replay_selects(&env(None, Some("eu")), None, Some(&t)));
        assert!(!replay_selects(
            &env(None, Some("us")),
            Some("quality"),
            Some(&t)
        ));
    }

    #[tokio::test]
    async fn dlq_reader_source_skips_other_rows() {
        let other =
            envelope_line("quality", json!({"id": 2})).replace("\"row\":\"\"", "\"row\":\"eu\"");
        let body = format!("{}\n{other}\n", envelope_line("quality", json!({"id": 1})));
        let (_dir, path) = write_tmp("dlq.jsonl", &body);
        let src = DlqReaderSource::new(vec![path], None, DlqDecryptor::default()).with_target(
            Some(ReplayTarget {
                pipeline: Some("etl".into()),
                row: "us".into(),
            }),
        );
        assert_eq!(src.fetch_all().await.unwrap(), vec![json!({"id": 1})]);
    }

    #[test]
    fn source_override_takes_once() {
        struct Dummy;
        #[async_trait]
        impl Source for Dummy {
            async fn fetch_with_context(
                &self,
                _c: &HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(vec![])
            }
        }
        let ov = SourceOverride::new(Box::new(Dummy));
        assert!(ov.take().is_some());
        assert!(ov.take().is_none());
    }

    #[cfg(feature = "encryption")]
    mod sealed_lines {
        use super::*;
        use base64::Engine as _;

        fn seal(key: &str, text: &str) -> String {
            let enc = faucet_core::CompiledEncryption::compile(&faucet_core::EncryptionSpec {
                key: key.into(),
                previous_keys: vec![],
                algorithm: Default::default(),
            })
            .unwrap();
            base64::engine::general_purpose::STANDARD.encode(enc.encrypt(text.as_bytes()))
        }

        #[test]
        fn sealed_envelope_classifies_with_the_right_key() {
            let line = seal("k", &envelope_line("quality", serde_json::json!({"id": 1})));
            let dec = DlqDecryptor::from_keys(&["k".to_string()]).unwrap();
            assert!(matches!(
                classify_line_with(&line, &dec),
                LineOutcome::Envelope(_)
            ));
            // Rotation: the sealing key found among the later candidates.
            let rotated = DlqDecryptor::from_keys(&["new".to_string(), "k".to_string()]).unwrap();
            assert!(matches!(
                classify_line_with(&line, &rotated),
                LineOutcome::Envelope(_)
            ));
        }

        #[test]
        fn sealed_line_without_or_with_wrong_key_is_undecryptable_not_malformed() {
            let line = seal("k", "{\"payload\": {}}");
            assert_eq!(
                classify_line_with(&line, &DlqDecryptor::default()),
                LineOutcome::Undecryptable
            );
            let wrong = DlqDecryptor::from_keys(&["other".to_string()]).unwrap();
            assert_eq!(
                classify_line_with(&line, &wrong),
                LineOutcome::Undecryptable
            );
        }

        #[test]
        fn plain_lines_pass_through_a_keyed_decryptor() {
            let dec = DlqDecryptor::from_keys(&["k".to_string()]).unwrap();
            assert!(matches!(
                classify_line_with(&envelope_line("quality", serde_json::json!({"a": 1})), &dec),
                LineOutcome::Envelope(_)
            ));
            assert_eq!(
                classify_line_with("{not json", &dec),
                LineOutcome::Malformed
            );
            // A line that merely starts with the sealed prefix but is not
            // base64/sealed falls back to normal classification.
            assert_eq!(
                classify_line_with("RkNU-not-really-sealed!!!", &dec),
                LineOutcome::Malformed
            );
        }

        #[test]
        fn bound_lines_classify_and_header_and_trailer_lines_are_blank() {
            use faucet_core::encryption::{
                SEALED_LINE_CONTEXT, SEALED_LINES_HEADER_CONTEXT, SEALED_LINES_TRAILER_CONTEXT,
            };
            let enc = faucet_core::CompiledEncryption::compile(&faucet_core::EncryptionSpec {
                key: "k".into(),
                previous_keys: vec![],
                algorithm: Default::default(),
            })
            .unwrap();
            let b64 = |b: Vec<u8>| base64::engine::general_purpose::STANDARD.encode(b);
            let dec = DlqDecryptor::from_keys(&["k".to_string()]).unwrap();
            let record = envelope_line("quality", serde_json::json!({"id": 1}));
            assert!(matches!(
                classify_line_with(
                    &b64(enc.encrypt_bound(record.as_bytes(), SEALED_LINE_CONTEXT)),
                    &dec
                ),
                LineOutcome::Envelope(_)
            ));
            for ctx in [SEALED_LINES_HEADER_CONTEXT, SEALED_LINES_TRAILER_CONTEXT] {
                assert_eq!(
                    classify_line_with(&b64(enc.encrypt_bound(b"{}", ctx)), &dec),
                    LineOutcome::Blank
                );
            }
        }

        #[test]
        fn from_keys_empty_is_inert_and_from_config_value_none_is_inert() {
            assert!(!DlqDecryptor::from_keys(&[]).unwrap().is_active());
            assert!(!DlqDecryptor::from_config_value(None).unwrap().is_active());
            let v = serde_json::json!({"key": "k"});
            assert!(
                DlqDecryptor::from_config_value(Some(&v))
                    .unwrap()
                    .is_active()
            );
            assert!(
                DlqDecryptor::from_config_value(Some(&serde_json::json!({"nope": 1}))).is_err()
            );
        }
    }
}
