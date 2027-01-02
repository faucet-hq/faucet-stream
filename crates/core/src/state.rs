//! Pluggable state store for incremental replication bookmarks.
//!
//! Sources that support incremental replication need to remember where they
//! left off across runs. This module defines the [`StateStore`] trait that
//! the pipeline orchestrator uses to read and persist that progress, plus two
//! ready-to-use implementations:
//!
//! - [`MemoryStateStore`] — in-process map. Useful for tests and for runs
//!   that intentionally start fresh each time.
//! - [`FileStateStore`] — one JSON file per key, written via atomic rename
//!   so a crash mid-update never leaves the bookmark torn.
//!
//! Heavier backends (Redis, PostgreSQL) live in their own crates so
//! `faucet-core` stays dependency-light. They implement the same trait.

use crate::error::FaucetError;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// Persistent key/value store for replication bookmarks and pipeline checkpoints.
///
/// Implementations must be safe to call from multiple tasks at once. The
/// trait is intentionally minimal — three operations cover every bookmark
/// flow the pipeline orchestrator needs.
#[async_trait]
pub trait StateStore: Send + Sync {
    /// Return the value stored under `key`, or `None` if no entry exists.
    async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError>;

    /// Store `value` under `key`, replacing any previous entry.
    ///
    /// Implementations should make the update durable before returning so a
    /// crash immediately after `put` does not lose the bookmark.
    async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError>;

    /// Remove the entry for `key`. A missing key is not an error.
    async fn delete(&self, key: &str) -> Result<(), FaucetError>;

    /// Run a fast, non-mutating preflight probe (used by `faucet doctor`).
    ///
    /// The default returns
    /// [`CheckReport::not_implemented`](crate::check::CheckReport::not_implemented).
    /// Built-in stores override this with a reachability + sentinel
    /// get/put/delete probe that leaves no residue.
    async fn check(
        &self,
        _ctx: &crate::check::CheckContext,
    ) -> Result<crate::check::CheckReport, FaucetError> {
        Ok(crate::check::CheckReport::not_implemented())
    }

    /// Whether [`list`](Self::list) can enumerate keys. Every built-in store
    /// can; the default is `false` so a third-party store keeps compiling.
    fn supports_list(&self) -> bool {
        false
    }

    /// Every stored key that starts with `prefix`, sorted ascending.
    ///
    /// Used to enumerate a pipeline's namespace (`{name}::…`) for
    /// `faucet state show|export`. The default returns a typed error.
    async fn list(&self, _prefix: &str) -> Result<Vec<String>, FaucetError> {
        Err(FaucetError::State(
            "this state store cannot enumerate its keys".into(),
        ))
    }

    /// Whether [`compare_and_put`](Self::compare_and_put) is atomic.
    fn supports_compare_and_put(&self) -> bool {
        false
    }

    /// Store `value` under `key` only when the entry still equals `expected`
    /// (`None` = no entry). Returns whether it was written. Two holders of one
    /// value (a rotated credential, say) use it so the second writer does not
    /// clobber the first.
    ///
    /// The default reads, compares and writes — not atomic across processes;
    /// stores that can do better override it and
    /// [`supports_compare_and_put`](Self::supports_compare_and_put).
    async fn compare_and_put(
        &self,
        key: &str,
        expected: Option<&Value>,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        if self.get(key).await?.as_ref() != expected {
            return Ok(false);
        }
        self.put(key, value).await?;
        Ok(true)
    }

    /// Whether this store implements atomic conditional deletion.
    fn supports_compare_and_delete(&self) -> bool {
        false
    }

    /// Remove `key` only if its stored value equals `expected`.
    /// Returns false if the key is absent or the value differs.
    async fn compare_and_delete(&self, _key: &str, _expected: &Value) -> Result<bool, FaucetError> {
        Err(FaucetError::State(
            "this state store does not support atomic conditional deletion".into(),
        ))
    }

    /// Whether [`put_batch`](Self::put_batch) commits all-or-nothing.
    fn supports_atomic_batch(&self) -> bool {
        false
    }

    /// Store every entry. When [`supports_atomic_batch`](Self::supports_atomic_batch)
    /// is `true` either all entries land or none do; the default writes them
    /// one by one, so an error can leave a prefix of `entries` written.
    async fn put_batch(&self, entries: &[(String, Value)]) -> Result<(), FaucetError> {
        for (key, value) in entries {
            self.put(key, value).await?;
        }
        Ok(())
    }
}

/// Version of the [`StateExport`] document this build writes and reads.
pub const STATE_EXPORT_VERSION: u32 = 1;

/// The key prefix every state key of pipeline `name` starts with.
pub fn namespace_prefix(pipeline: &str) -> String {
    crate::state_key::StateKey::pipeline(pipeline).children_prefix()
}

/// A portable snapshot of one pipeline's durable state — every key under its
/// namespace (`{pipeline}::…`) with its stored value, exactly as the store
/// holds it (exactly-once envelopes included).
///
/// Serialized as `{ "version": 1, "pipeline": …, "exported_at": …, "keys": {…} }`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StateExport {
    /// Document version — [`STATE_EXPORT_VERSION`] for documents this build writes.
    pub version: u32,
    /// The pipeline whose namespace the keys belong to.
    pub pipeline: String,
    /// When the snapshot was taken (RFC 3339), informational.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exported_at: Option<String>,
    /// Every key and its stored value.
    #[serde(default)]
    pub keys: std::collections::BTreeMap<String, Value>,
}

impl StateExport {
    /// A version-[`STATE_EXPORT_VERSION`] snapshot of `pipeline`.
    pub fn new(pipeline: impl Into<String>) -> Self {
        Self {
            version: STATE_EXPORT_VERSION,
            pipeline: pipeline.into(),
            exported_at: None,
            keys: Default::default(),
        }
    }

    /// Parse and [`validate`](Self::validate) a document. A version newer than
    /// this build understands is refused rather than half-read.
    pub fn from_value(value: Value) -> Result<Self, FaucetError> {
        let version = match value.get("version") {
            None => {
                return Err(FaucetError::State(
                    "state export has no `version` field".into(),
                ));
            }
            Some(v) => v.as_u64().ok_or_else(|| {
                FaucetError::State(format!(
                    "state export `version` must be an integer, got {v}"
                ))
            })?,
        };
        if version == 0 || version > u64::from(STATE_EXPORT_VERSION) {
            return Err(FaucetError::State(format!(
                "state export version {version} is not supported by this build (supported: \
                 {STATE_EXPORT_VERSION}) — import it with the faucet release that wrote it or newer"
            )));
        }
        let export: Self = serde_json::from_value(value)
            .map_err(|e| FaucetError::State(format!("malformed state export: {e}")))?;
        export.validate()?;
        Ok(export)
    }

    /// Every key must be a valid state key inside the pipeline's namespace.
    pub fn validate(&self) -> Result<(), FaucetError> {
        validate_state_key(&self.pipeline)
            .map_err(|e| FaucetError::State(format!("state export pipeline name: {e}")))?;
        let ns = namespace_prefix(&self.pipeline);
        for key in self.keys.keys() {
            validate_state_key(key)?;
            if !key.starts_with(&ns) {
                return Err(FaucetError::State(format!(
                    "state export key '{key}' is outside the namespace '{ns}' of pipeline '{}'",
                    self.pipeline
                )));
            }
        }
        Ok(())
    }
}

/// Read every key under `pipeline`'s namespace into a [`StateExport`].
pub async fn export_namespace(
    store: &dyn StateStore,
    pipeline: &str,
) -> Result<StateExport, FaucetError> {
    let mut export = StateExport::new(pipeline);
    for key in store.list(&namespace_prefix(pipeline)).await? {
        if let Some(value) = store.get(&key).await? {
            export.keys.insert(key, value);
        }
    }
    Ok(export)
}

/// What [`import_namespace`] did.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct ImportReport {
    /// Keys written, in write order.
    pub written: Vec<String>,
    /// Keys that existed in the namespace but not in the export and were
    /// removed (only with `replace`).
    pub deleted: Vec<String>,
    /// Whether the writes went through one all-or-nothing batch.
    pub atomic: bool,
    /// The first failure, if any; with a non-atomic store `written` then lists
    /// exactly what landed before it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Validate and write `export` into `store`. With `replace`, omitted keys
/// directly under the namespace are deleted. Omitted descendant keys are
/// kept because their prefix can also name a different pipeline.
pub async fn import_namespace(
    store: &dyn StateStore,
    export: &StateExport,
    replace: bool,
) -> Result<ImportReport, FaucetError> {
    export.validate()?;
    let entries: Vec<(String, Value)> = export
        .keys
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let stale: Vec<String> = if replace {
        let prefix = namespace_prefix(&export.pipeline);
        store
            .list(&prefix)
            .await?
            .into_iter()
            .filter(|k| {
                !export.keys.contains_key(k)
                    && k.strip_prefix(&prefix)
                        .is_some_and(|tail| !tail.contains("::"))
            })
            .collect()
    } else {
        Vec::new()
    };
    let mut report = ImportReport {
        atomic: stale.is_empty() && store.supports_atomic_batch(),
        ..Default::default()
    };
    if store.supports_atomic_batch() {
        if let Err(e) = store.put_batch(&entries).await {
            report.error = Some(e.to_string());
            return Ok(report);
        }
        report.written = entries.into_iter().map(|(k, _)| k).collect();
    } else {
        for (key, value) in &entries {
            if let Err(e) = store.put(key, value).await {
                report.error = Some(format!("writing '{key}': {e}"));
                return Ok(report);
            }
            report.written.push(key.clone());
        }
    }
    for key in stale {
        if let Err(e) = store.delete(&key).await {
            report.error = Some(format!("deleting stale '{key}': {e}"));
            return Ok(report);
        }
        report.deleted.push(key);
    }
    Ok(report)
}

/// Prefix of the sentinel key used by state-store `check()` probes. Valid per
/// [`validate_state_key`] and deleted after the probe so it leaves no residue.
/// Probes use [`doctor_sentinel_key`], which makes each one unique.
pub const DOCTOR_SENTINEL_KEY: &str = "faucet_doctor_probe";

/// A sentinel key unique to one `check()` probe, so concurrent probes against
/// a shared store never delete each other's sentinel between its put and get
/// (CORE-57).
pub fn doctor_sentinel_key() -> String {
    format!("{DOCTOR_SENTINEL_KEY}.{}", uuid::Uuid::new_v4().simple())
}

/// Exercise a state store's write, readback and cleanup for a health probe.
#[doc(hidden)]
pub async fn probe_state_roundtrip(store: &dyn StateStore) -> Result<(), FaucetError> {
    let probe = serde_json::json!({ "faucet_doctor": true });
    let key = doctor_sentinel_key();
    let readback = async {
        store.put(&key, &probe).await?;
        store.get(&key).await
    }
    .await;
    let cleanup = store.delete(&key).await;
    match readback? {
        Some(value) if value == probe => cleanup,
        _ => Err(FaucetError::State(
            "sentinel readback did not match what was written".into(),
        )),
    }
}

/// Reject keys that could escape the storage namespace or break filename
/// rules on common filesystems. Allowed: ASCII letters, digits, `_`, `-`,
/// `:`, `.`. Empty keys are rejected.
pub fn validate_state_key(key: &str) -> Result<(), FaucetError> {
    if key.is_empty() {
        return Err(FaucetError::State("state key must not be empty".into()));
    }
    if key.len() > 256 {
        return Err(FaucetError::State(format!(
            "state key '{key}' exceeds 256 characters"
        )));
    }
    for (i, c) in key.char_indices() {
        let ok = c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | ':' | '.' | '/');
        if !ok {
            return Err(FaucetError::State(format!(
                "state key '{key}' contains illegal character {c:?} at byte {i}"
            )));
        }
    }
    if key == "." || key == ".." || key.starts_with('.') {
        return Err(FaucetError::State(format!(
            "state key '{key}' must not begin with a dot"
        )));
    }
    // `/` separates a hub owner namespace from a name (`acme/erp::…`);
    // it must never read as a path: no empty, `.` or `..` segments, no
    // leading or trailing separator.
    if key.contains('/')
        && key
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == ".." || seg.starts_with('.'))
    {
        return Err(FaucetError::State(format!(
            "state key '{key}' has a path-like segment — `/` may only separate non-empty, non-dot segments"
        )));
    }
    Ok(())
}

/// How long a compare-and-put waits for another writer's lock.
const LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// An exclusive OS lock (`flock` / `LockFileEx`) on a lock file, released
/// when dropped or when the holding process dies.
///
/// A crashed writer's lock is released by the OS, so no staleness rule is
/// needed (#862 M-009). On Unix `delete` unlinks the lock file while holding
/// it; a waiter that then wins the lock on the unlinked file sees that the path
/// no longer names it and locks the path afresh, so two holders never share a
/// path.
struct LockFile {
    _file: std::fs::File,
}

impl LockFile {
    /// Remove the lock file while holding it (Unix only; Windows keeps it,
    /// because an open file cannot be unlinked there).
    fn remove(&self, path: &Path) -> Result<(), FaucetError> {
        if cfg!(unix) {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(FaucetError::State(format!(
                        "failed to delete state lock {}: {e}",
                        path.display()
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Whether `path` still names the file `file` has open.
#[cfg(unix)]
fn names_open_file(file: &std::fs::File, path: &Path) -> Result<bool, FaucetError> {
    use std::os::unix::fs::MetadataExt;
    let open = file
        .metadata()
        .map_err(|e| FaucetError::State(format!("failed to stat state lock: {e}")))?;
    match std::fs::metadata(path) {
        Ok(m) => Ok(m.dev() == open.dev() && m.ino() == open.ino()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(FaucetError::State(format!(
            "failed to stat state lock {}: {e}",
            path.display()
        ))),
    }
}

#[cfg(not(unix))]
fn names_open_file(_file: &std::fs::File, _path: &Path) -> Result<bool, FaucetError> {
    Ok(true)
}

/// The mode a NEW state file gets (CORE-PIPE-L1). A state directory faucet
/// created is 0700, so its files are 0600; a directory somebody else set up
/// (group-readable, shared) keeps the umask's say, as before.
#[cfg(unix)]
fn new_file_mode(dir: &Path) -> u32 {
    use std::os::unix::fs::MetadataExt;
    match std::fs::metadata(dir) {
        Ok(m) if m.mode() & 0o077 == 0 => 0o600,
        _ => 0o666,
    }
}

/// Open a state file for writing without following a symlink at its last
/// component. `exclusive` creates it new (the unguessable temp file);
/// otherwise an existing file is reused and a new one gets `mode`.
#[cfg(unix)]
fn open_state_file(
    path: &Path,
    exclusive: bool,
    truncate: bool,
    mode: u32,
) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut options = std::fs::OpenOptions::new();
    options
        .write(true)
        .mode(mode)
        .custom_flags(libc::O_NOFOLLOW);
    if exclusive {
        options.create_new(true);
    } else {
        options.create(true).truncate(truncate);
    }
    options.open(path)
}

#[cfg(not(unix))]
fn open_state_file(
    path: &Path,
    exclusive: bool,
    truncate: bool,
    _mode: u32,
) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true);
    if exclusive {
        options.create_new(true);
    } else {
        options.create(true).truncate(truncate);
    }
    options.open(path)
}

#[cfg(not(unix))]
fn new_file_mode(_dir: &Path) -> u32 {
    0o666
}

#[cfg(unix)]
fn is_symlink_refusal(e: &std::io::Error) -> bool {
    e.raw_os_error() == Some(libc::ELOOP)
}

#[cfg(not(unix))]
fn is_symlink_refusal(_e: &std::io::Error) -> bool {
    false
}

/// `e` as a state error, naming a refused symlink plainly.
fn state_open_error(what: &str, path: &Path, e: &std::io::Error) -> FaucetError {
    if is_symlink_refusal(e) {
        return FaucetError::State(format!(
            "failed to {what} {}: refusing to follow a symlink",
            path.display()
        ));
    }
    FaucetError::State(format!("failed to {what} {}: {e}", path.display()))
}

async fn open_lock_file(path: &Path) -> Result<std::fs::File, FaucetError> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mode = owned.parent().map_or(0o666, new_file_mode);
        open_state_file(&owned, false, false, mode)
            .map_err(|e| state_open_error("create state lock", &owned, &e))
    })
    .await
    .map_err(|e| FaucetError::State(format!("state lock open failed: {e}")))?
}

#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn acquire_lock_file(path: &Path) -> Result<LockFile, FaucetError> {
    let started = tokio::time::Instant::now();
    let mut file = open_lock_file(path).await?;
    loop {
        match file.try_lock() {
            Ok(()) => {
                if names_open_file(&file, path)? {
                    return Ok(LockFile { _file: file });
                }
                file = open_lock_file(path).await?;
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                if started.elapsed() > LOCK_WAIT {
                    return Err(FaucetError::State(format!(
                        "state lock {} is held by another writer",
                        path.display()
                    )));
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(std::fs::TryLockError::Error(e)) => {
                return Err(FaucetError::State(format!(
                    "failed to lock state lock {}: {e}",
                    path.display()
                )));
            }
        }
    }
}

// ── MemoryStateStore ────────────────────────────────────────────────────────

/// In-memory `StateStore` for tests and ephemeral pipelines.
#[derive(Default)]
pub struct MemoryStateStore {
    inner: Mutex<HashMap<String, Value>>,
}

impl MemoryStateStore {
    /// Create an empty in-memory store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl StateStore for MemoryStateStore {
    async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
        validate_state_key(key)?;
        Ok(self.inner.lock().await.get(key).cloned())
    }

    async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
        validate_state_key(key)?;
        self.inner
            .lock()
            .await
            .insert(key.to_owned(), value.clone());
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        validate_state_key(key)?;
        self.inner.lock().await.remove(key);
        Ok(())
    }

    fn supports_list(&self) -> bool {
        true
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let mut keys: Vec<String> = self
            .inner
            .lock()
            .await
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        keys.sort();
        Ok(keys)
    }

    fn supports_compare_and_put(&self) -> bool {
        true
    }

    async fn compare_and_put(
        &self,
        key: &str,
        expected: Option<&Value>,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        validate_state_key(key)?;
        let mut map = self.inner.lock().await;
        if map.get(key) != expected {
            return Ok(false);
        }
        map.insert(key.to_owned(), value.clone());
        Ok(true)
    }

    fn supports_compare_and_delete(&self) -> bool {
        true
    }

    async fn compare_and_delete(&self, key: &str, expected: &Value) -> Result<bool, FaucetError> {
        validate_state_key(key)?;
        let mut map = self.inner.lock().await;
        if map.get(key) != Some(expected) {
            return Ok(false);
        }
        map.remove(key);
        Ok(true)
    }

    fn supports_atomic_batch(&self) -> bool {
        true
    }

    async fn put_batch(&self, entries: &[(String, Value)]) -> Result<(), FaucetError> {
        for (key, _) in entries {
            validate_state_key(key)?;
        }
        let mut map = self.inner.lock().await;
        for (key, value) in entries {
            map.insert(key.clone(), value.clone());
        }
        Ok(())
    }

    async fn check(
        &self,
        _ctx: &crate::check::CheckContext,
    ) -> Result<crate::check::CheckReport, FaucetError> {
        // In-process map — always reachable.
        Ok(crate::check::CheckReport::single(
            crate::check::Probe::pass("sentinel", std::time::Duration::ZERO),
        ))
    }
}

// ── FileStateStore ──────────────────────────────────────────────────────────

/// Longest filename stem [`safe_filename`] emits before it hashes the key.
/// The temp name adds `.{32-hex}.{seq}.json.tmp` (at most 63 bytes), so a
/// stem of this length keeps every file the store writes under the 255-byte
/// name limit of common filesystems (CORE-29).
const MAX_STEM: usize = 160;

/// Map a logical state key to a filesystem-safe filename stem.
///
/// - `:` and `/` are percent-encoded as `%3A` / `%2F` (`:` is illegal in an
///   NTFS filename, `/` is a path separator).
/// - Every uppercase ASCII letter is percent-encoded (`A` → `%41`), so the
///   stem holds no uppercase letters outside escapes and two keys that differ
///   only in case can never share a file on a case-insensitive filesystem
///   (APFS, NTFS) (CORE-28).
/// - A stem longer than [`MAX_STEM`] keeps a readable prefix and ends in
///   `~<sha256 of the key>`; `~` never appears in a key or an escape, so the
///   two shapes cannot collide. The full key is kept in a `<stem>.key`
///   sidecar so [`StateStore::list`] can still report it.
///
/// Collision-free because `%` and `~` can never appear in a valid key (see
/// [`validate_state_key`]).
fn safe_filename(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 8);
    for c in key.chars() {
        match c {
            ':' => out.push_str("%3A"),
            '/' => out.push_str("%2F"),
            'A'..='Z' => out.push_str(&format!("%{:02X}", c as u32)),
            other => out.push(other),
        }
    }
    if out.len() <= MAX_STEM {
        return out;
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(key.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let mut cut = MAX_STEM - hex.len() - 1;
    // Never split a `%XX` escape.
    while cut > 0
        && out.as_bytes()[..cut]
            .iter()
            .rev()
            .take(2)
            .any(|b| *b == b'%')
    {
        cut -= 1;
    }
    format!("{}~{hex}", &out[..cut])
}

/// Inverse of [`safe_filename`] for un-hashed stems (both the current and the
/// legacy shape decode); `None` when the stem is hashed or not a valid key.
fn key_from_filename(stem: &str) -> Option<String> {
    if stem.contains('~') {
        return None;
    }
    let bytes = stem.as_bytes();
    let mut key = String::with_capacity(stem.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = stem.get(i + 1..i + 3)?;
            let code = u8::from_str_radix(hex, 16).ok()?;
            key.push(char::from(code));
            i += 3;
        } else {
            key.push(char::from(bytes[i]));
            i += 1;
        }
    }
    validate_state_key(&key).ok().map(|()| key)
}

/// File-backed `StateStore`. Each key maps to a JSON file at
/// `{root}/{safe_filename(key)}.json`, written via atomic rename. The
/// filename stem percent-encodes `:`, `/` and uppercase letters, so keys are
/// valid on Windows and keys differing only in case never share a file on a
/// case-insensitive filesystem; over-long keys are hashed.
///
/// Each `put` writes a temp file, fsyncs it, renames it over the final path,
/// and (on Unix) fsyncs the parent directory — so once `put` returns the
/// bookmark is durable across a crash or power loss, not merely sitting in the
/// page cache.
///
/// The store creates its root directory on first use. Writes of one key are
/// serialized (a fixed set of locks, picked by key), so two concurrent `put`s
/// of the same key land in call order; different keys write side by side.
/// Different processes pointing at the same directory rely on the
/// filesystem's atomic rename guarantee.
pub struct FileStateStore {
    root: PathBuf,
    root_ready: tokio::sync::OnceCell<()>,
    write_locks: std::panic::AssertUnwindSafe<Vec<std::sync::Arc<Mutex<()>>>>,
    synced_sidecars: std::sync::Arc<std::sync::Mutex<HashMap<PathBuf, FileIdentity>>>,
    migrated: tokio::sync::OnceCell<()>,
    /// Optional at-rest encryption (#207). When set, `put` seals the JSON
    /// bytes before the atomic write and `get` unseals; plaintext files
    /// remain readable (and are sealed on their next write).
    #[cfg(feature = "encryption")]
    encryption: Option<crate::encryption::CompiledEncryption>,
}

impl FileStateStore {
    /// Open or create a file-backed state store rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            root_ready: Default::default(),
            write_locks: std::panic::AssertUnwindSafe(
                (0..WRITE_LOCK_SLOTS)
                    .map(|_| std::sync::Arc::new(Mutex::new(())))
                    .collect(),
            ),
            synced_sidecars: Default::default(),
            migrated: tokio::sync::OnceCell::new(),
            #[cfg(feature = "encryption")]
            encryption: None,
        }
    }

    /// Seal bookmark files at rest with the given policy (#207). Reads accept
    /// both sealed and (legacy) plaintext files; every write seals.
    #[cfg(feature = "encryption")]
    pub fn with_encryption(mut self, encryption: crate::encryption::CompiledEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }

    fn entry_path(&self, key: &str) -> PathBuf {
        self.root.join(format!("{}.json", safe_filename(key)))
    }

    /// The file `key` is stored in, so a store that writes the same layout
    /// another way (with tighter permissions, say) reads back through this one.
    pub fn path_for(&self, key: &str) -> PathBuf {
        self.entry_path(key)
    }

    fn temp_path(&self, key: &str) -> PathBuf {
        // Unique per write: a per-process random token + a monotonic counter, so
        // two writers (different processes sharing the directory, or two store
        // instances in one process) never share a temp file. A *fixed* temp name
        // let a second writer `File::create`-truncate the first's half-written
        // temp, which the first could then `rename` over the final path —
        // yielding torn/truncated state JSON that breaks resume (audit #146 H10).
        //
        // The token MUST NOT be derived from the process id: containers on a
        // shared NFS/EFS/host volume routinely reuse the same PID (each starts at
        // PID 1), so a PID + per-process counter collides across processes and
        // reintroduces exactly that torn-bookmark corruption (F50). A random v4
        // UUID minted once per process is unguessable and collision-free across
        // processes regardless of PID; the counter keeps writers within one
        // process distinct. The store's write locks only serialize writers
        // within one process. Orphaned `.tmp` files from an interrupted write are
        // harmless: `get` only ever reads the final `.json` path.
        use std::sync::OnceLock;
        use std::sync::atomic::{AtomicU64, Ordering};
        static PROC_TOKEN: OnceLock<String> = OnceLock::new();
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let token = PROC_TOKEN.get_or_init(|| uuid::Uuid::new_v4().simple().to_string());
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        self.root
            .join(format!("{}.{}.{}.json.tmp", safe_filename(key), token, seq))
    }

    fn lock_path(&self, key: &str) -> PathBuf {
        self.root.join(format!("{}.json.lock", safe_filename(key)))
    }

    async fn ensure_root(&self) -> Result<(), FaucetError> {
        self.root_ready
            .get_or_try_init(|| async {
                let root = self.root.clone();
                tokio::task::spawn_blocking(move || ensure_durable_root(&root))
                    .await
                    .map_err(|e| FaucetError::State(format!("state directory setup failed: {e}")))?
            })
            .await?;
        Ok(())
    }

    async fn read_entry(&self, key: &str, path: &Path) -> Result<Option<Value>, FaucetError> {
        #[cfg(not(feature = "encryption"))]
        let _ = key;
        match tokio::fs::read(path).await {
            Ok(bytes) => {
                #[cfg(feature = "encryption")]
                let bytes: Vec<u8> = if crate::encryption::is_encrypted(&bytes) {
                    match &self.encryption {
                        Some(enc) => enc.decrypt_bound(&bytes, key.as_bytes()).map_err(|e| {
                            // Wrong/rotated key must be a loud, typed error —
                            // treating it as "no bookmark" would silently
                            // trigger a full re-sync.
                            FaucetError::State(format!(
                                "state file {} could not be decrypted: {e}",
                                path.display()
                            ))
                        })?,
                        None => {
                            return Err(FaucetError::State(format!(
                                "state file {} is encrypted but no `encryption` block is \
                                 configured on the file state store — add \
                                 `state.config.encryption` with the original key",
                                path.display()
                            )));
                        }
                    }
                } else {
                    bytes
                };
                #[cfg(not(feature = "encryption"))]
                let bytes = {
                    // Built without the `encryption` feature: refuse to parse a
                    // sealed file as JSON garbage.
                    if bytes.starts_with(b"FCT1") {
                        return Err(FaucetError::State(format!(
                            "state file {} is encrypted but this build of faucet has no \
                             `encryption` feature",
                            path.display()
                        )));
                    }
                    bytes
                };
                let value: Value = serde_json::from_slice(&bytes).map_err(|e| {
                    FaucetError::State(format!(
                        "failed to parse state file {}: {e}",
                        path.display()
                    ))
                })?;
                Ok(Some(value))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(FaucetError::State(format!(
                "failed to read state file {}: {e}",
                path.display()
            ))),
        }
    }

    /// Rename every file written under an older naming scheme (uppercase
    /// letters unescaped, long keys unhashed) to its current name, once per
    /// store. Done eagerly rather than as a read fallback because on a
    /// case-insensitive filesystem the current name of `users:x` would open the
    /// legacy file of `Users:x`.
    async fn migrate_legacy_names(&self) -> Result<(), FaucetError> {
        self.migrated
            .get_or_try_init(|| async {
                let mut dir = match tokio::fs::read_dir(&self.root).await {
                    Ok(d) => d,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                    Err(e) => {
                        return Err(FaucetError::State(format!(
                            "failed to list state dir {}: {e}",
                            self.root.display()
                        )));
                    }
                };
                let mut renames = Vec::new();
                while let Some(entry) = dir.next_entry().await.map_err(|e| {
                    FaucetError::State(format!(
                        "failed to list state dir {}: {e}",
                        self.root.display()
                    ))
                })? {
                    let name = entry.file_name();
                    let Some(stem) = name.to_str().and_then(|n| n.strip_suffix(".json")) else {
                        continue;
                    };
                    if let Some(key) = key_from_filename(stem)
                        && safe_filename(&key) != stem
                    {
                        renames.push((key, entry.path()));
                    }
                }
                for (key, from) in renames {
                    if let Some(sidecar) = self.key_sidecar(&key) {
                        write_synced(&sidecar, key.as_bytes()).await?;
                    }
                    let to = self.entry_path(&key);
                    if tokio::fs::try_exists(&to).await.unwrap_or(false) {
                        let _ = tokio::fs::remove_file(&from).await;
                        continue;
                    }
                    match tokio::fs::rename(&from, &to).await {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            return Err(FaucetError::State(format!(
                                "failed to rename legacy state file {} to {}: {e}",
                                from.display(),
                                to.display()
                            )));
                        }
                    }
                }
                Ok(())
            })
            .await
            .map(|_| ())
    }

    fn key_sidecar(&self, key: &str) -> Option<PathBuf> {
        let stem = safe_filename(key);
        stem.contains('~')
            .then(|| self.root.join(format!("{stem}.key")))
    }

    fn write_lock(&self, key: &str) -> std::sync::Arc<Mutex<()>> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let slot = (hasher.finish() % self.write_locks.len() as u64) as usize;
        std::sync::Arc::clone(&self.write_locks[slot])
    }

    async fn put_locked(
        &self,
        key: &str,
        value: &Value,
        os_lock: Option<LockFile>,
    ) -> Result<(), FaucetError> {
        let held = self.write_lock(key).lock_owned().await;
        self.ensure_root().await?;
        let bytes = serde_json::to_vec(value).map_err(|e| {
            FaucetError::State(format!("failed to serialize state for key '{key}': {e}"))
        })?;
        #[cfg(feature = "encryption")]
        let bytes = match &self.encryption {
            Some(enc) => enc.encrypt_bound(&bytes, key.as_bytes()),
            None => bytes,
        };
        self.migrate_legacy_names().await?;
        let write = EntryWrite {
            root: self.root.clone(),
            final_path: self.entry_path(key),
            tmp_path: self.temp_path(key),
            sidecar: self
                .key_sidecar(key)
                .map(|path| (path, key.as_bytes().to_vec())),
            synced_sidecars: std::sync::Arc::clone(&self.synced_sidecars),
            bytes,
        };
        let final_path = write.final_path.clone();
        // The lock moves into the write, so no later put of this key overtakes it.
        tokio::task::spawn_blocking(move || {
            let _held = (held, os_lock);
            write.run()
        })
        .await
        .map_err(|e| FaucetError::State(format!("state write task failed: {e}")))??;

        tracing::debug!(
            key,
            path = %final_path.display(),
            "state file written"
        );
        Ok(())
    }

    async fn delete_locked(
        &self,
        key: &str,
        lock_path: PathBuf,
        held: LockFile,
    ) -> Result<(), FaucetError> {
        let entry = self.entry_path(key);
        let sidecar = self.key_sidecar(key);
        let root = self.root.clone();
        let write_lock = self.write_lock(key).lock_owned().await;
        tokio::task::spawn_blocking(move || {
            let _write_lock = write_lock;
            let mut removed = false;
            for path in std::iter::once(entry).chain(sidecar) {
                match std::fs::remove_file(&path) {
                    Ok(()) => removed = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(FaucetError::State(format!(
                            "failed to delete state file {}: {e}",
                            path.display()
                        )));
                    }
                }
            }
            if removed {
                sync_dir_blocking(&root)?;
            }
            held.remove(&lock_path)?;
            Ok(())
        })
        .await
        .map_err(|e| FaucetError::State(format!("state delete task failed: {e}")))?
    }

    /// Returns the root directory this store writes into.
    pub fn root(&self) -> &Path {
        &self.root
    }
}

/// Locks a [`FileStateStore`] spreads its keys over.
const WRITE_LOCK_SLOTS: usize = 64;

/// Sidecars remembered as flushed, per store; past this the memory is
/// dropped and each is checked (and flushed) again.
const SYNCED_SIDECARS_MAX: usize = 4096;

/// What identifies one version of a file on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FileIdentity {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    inode: (u64, u64),
}

impl FileIdentity {
    fn of(meta: &std::fs::Metadata) -> Self {
        Self {
            len: meta.len(),
            modified: meta.modified().ok(),
            #[cfg(unix)]
            inode: {
                use std::os::unix::fs::MetadataExt;
                (meta.dev(), meta.ino())
            },
        }
    }
}

/// Write an entry's bytes to its (already created) temp file.
fn write_temp_bytes(
    out: &mut impl std::io::Write,
    bytes: &[u8],
    tmp: &Path,
) -> Result<(), FaucetError> {
    out.write_all(bytes).map_err(|e| {
        FaucetError::State(format!(
            "failed to write temp state file {}: {e}",
            tmp.display()
        ))
    })
}

/// One `put`, done in a single blocking step: sidecar when needed, temp
/// file, fsync, rename, directory fsync.
struct EntryWrite {
    root: PathBuf,
    final_path: PathBuf,
    tmp_path: PathBuf,
    sidecar: Option<(PathBuf, Vec<u8>)>,
    synced_sidecars: std::sync::Arc<std::sync::Mutex<HashMap<PathBuf, FileIdentity>>>,
    bytes: Vec<u8>,
}

impl EntryWrite {
    fn run(&self) -> Result<(), FaucetError> {
        if !self.root.is_dir() {
            ensure_durable_root(&self.root)?;
        }
        if let Some((path, key)) = &self.sidecar {
            self.ensure_sidecar(path, key)?;
        }
        // fsync the temp file before the rename (#78/#8); remove it on failure (CORE-96).
        if let Err(e) = self.write_entry() {
            let _ = std::fs::remove_file(&self.tmp_path);
            return Err(e);
        }
        // The rename is durable only once the directory is flushed too.
        sync_dir_blocking(&self.root)
    }

    fn write_entry(&self) -> Result<(), FaucetError> {
        let tmp = &self.tmp_path;
        // An existing entry keeps its mode (an operator's group-readable
        // file stays so); a new one follows `new_file_mode`.
        let mode = entry_mode(&self.final_path, &self.root);
        let mut file = open_state_file(tmp, true, false, mode)
            .map_err(|e| state_open_error("create temp state file", tmp, &e))?;
        write_temp_bytes(&mut file, &self.bytes, tmp)?;
        file.sync_all().map_err(|e| {
            FaucetError::State(format!(
                "failed to fsync temp state file {}: {e}",
                tmp.display()
            ))
        })?;
        drop(file);
        std::fs::rename(tmp, &self.final_path).map_err(|e| {
            FaucetError::State(format!(
                "failed to commit state file {}: {e}",
                self.final_path.display()
            ))
        })
    }

    /// Leave the sidecar holding `key`, flushed. A sidecar that already holds
    /// it and that this store flushed (same file, unchanged since) is left
    /// alone; one that holds it but was flushed by someone else is flushed
    /// once; anything else is rewritten.
    fn ensure_sidecar(&self, path: &Path, key: &[u8]) -> Result<(), FaucetError> {
        let err = |what: &str, e: std::io::Error| {
            FaucetError::State(format!(
                "failed to {what} state key file {}: {e}",
                path.display()
            ))
        };
        let current = std::fs::metadata(path).ok().map(|m| FileIdentity::of(&m));
        let holds_key = current.is_some() && std::fs::read(path).is_ok_and(|held| held == key);
        if holds_key {
            let known = self
                .synced_sidecars
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(path)
                .cloned();
            if known.is_some() && known == current {
                return Ok(());
            }
            std::fs::File::open(path)
                .and_then(|file| file.sync_all())
                .map_err(|e| err("fsync", e))?;
        } else {
            use std::io::Write as _;
            let mode = path.parent().map_or(0o666, new_file_mode);
            let mut file = open_state_file(path, false, true, mode).map_err(|e| {
                if is_symlink_refusal(&e) {
                    state_open_error("write state key file", path, &e)
                } else {
                    err("write", e)
                }
            })?;
            file.write_all(key).map_err(|e| err("write", e))?;
            file.sync_all().map_err(|e| err("fsync", e))?;
        }
        if let Ok(meta) = std::fs::metadata(path) {
            let mut synced = self
                .synced_sidecars
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if synced.len() >= SYNCED_SIDECARS_MAX {
                synced.clear();
            }
            synced.insert(path.to_path_buf(), FileIdentity::of(&meta));
        }
        Ok(())
    }
}

/// The mode of the entry at `final_path` when it exists, else a new file's.
fn entry_mode(final_path: &Path, root: &Path) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Ok(m) = std::fs::metadata(final_path)
            && m.is_file()
        {
            return m.mode() & 0o777;
        }
    }
    new_file_mode(root)
}

/// Create the state directory. Directories created here are 0700; an existing
/// directory and its ancestors are never changed, and one that other users
/// can write to is warned about (their writes could replace bookmarks).
fn create_state_dir(root: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
        let existed = root.is_dir();
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)?;
        if existed
            && let Ok(m) = std::fs::metadata(root)
            && m.mode() & 0o022 != 0
            && m.mode() & 0o1000 == 0
        {
            tracing::warn!(
                dir = %root.display(),
                "the state directory is writable by other users; bookmarks can be replaced"
            );
        }
        Ok(())
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(root)
}

fn ensure_durable_root(root: &Path) -> Result<(), FaucetError> {
    create_state_dir(root).map_err(|e| {
        FaucetError::State(format!(
            "failed to create state dir {}: {e}",
            root.display()
        ))
    })?;
    #[cfg(unix)]
    {
        let root = std::fs::canonicalize(root).map_err(|e| {
            FaucetError::State(format!(
                "failed to resolve state dir {}: {e}",
                root.display()
            ))
        })?;
        sync_root_ancestors(&root, |dir| std::fs::File::open(dir)?.sync_all())?;
    }
    Ok(())
}

/// Fsync the state root's parent (where creating the root made an entry) and,
/// best effort, the directories above it. An ancestor this process may
/// traverse but not open (a mode 0711 home, a hardened image) or a filesystem
/// refusing a directory fsync must not make the state store unusable.
#[cfg(any(unix, test))]
fn sync_root_ancestors(
    root: &Path,
    mut sync: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    for (index, parent) in root.ancestors().skip(1).enumerate() {
        if let Err(e) = sync(parent) {
            let tolerated = index >= 1
                && matches!(
                    e.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput
                );
            if !tolerated {
                return Err(FaucetError::State(format!(
                    "failed to fsync state dir {}: {e}",
                    parent.display()
                )));
            }
        }
    }
    Ok(())
}

/// Make a directory update durable from a blocking context.
fn sync_dir_blocking(dir: &Path) -> Result<(), FaucetError> {
    #[cfg(unix)]
    {
        let handle = std::fs::File::open(dir).map_err(|e| {
            FaucetError::State(format!(
                "failed to open state dir {} for fsync: {e}",
                dir.display()
            ))
        })?;
        handle.sync_all().map_err(|e| {
            FaucetError::State(format!("failed to fsync state dir {}: {e}", dir.display()))
        })?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// Write `bytes` to `path` and flush them to disk.
async fn write_synced(path: &std::path::Path, bytes: &[u8]) -> Result<(), FaucetError> {
    let err = |what: &str, e: std::io::Error| {
        FaucetError::State(format!(
            "failed to {what} state key file {}: {e}",
            path.display()
        ))
    };
    let owned = path.to_path_buf();
    let file = tokio::task::spawn_blocking(move || {
        let mode = owned.parent().map_or(0o666, new_file_mode);
        open_state_file(&owned, false, true, mode)
    })
    .await
    .map_err(|e| FaucetError::State(format!("state key file open failed: {e}")))?
    .map_err(|e| {
        if is_symlink_refusal(&e) {
            state_open_error("write state key file", path, &e)
        } else {
            err("write", e)
        }
    })?;
    let mut file = tokio::fs::File::from_std(file);
    file.write_all(bytes).await.map_err(|e| err("write", e))?;
    file.sync_all().await.map_err(|e| err("fsync", e))
}

/// Make a rename or removal in `dir` durable. Directory fsync is a POSIX
/// concept; elsewhere it is skipped.
#[cfg(test)]
async fn sync_dir(dir: &std::path::Path) -> Result<(), FaucetError> {
    #[cfg(unix)]
    {
        let handle = tokio::fs::File::open(dir).await.map_err(|e| {
            FaucetError::State(format!(
                "failed to open state dir {} for fsync: {e}",
                dir.display()
            ))
        })?;
        handle.sync_all().await.map_err(|e| {
            FaucetError::State(format!("failed to fsync state dir {}: {e}", dir.display()))
        })?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[async_trait]
impl StateStore for FileStateStore {
    async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
        validate_state_key(key)?;
        self.migrate_legacy_names().await?;
        let path = self.entry_path(key);
        self.read_entry(key, &path).await
    }

    async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
        validate_state_key(key)?;
        let held = if self.key_sidecar(key).is_some() {
            self.ensure_root().await?;
            Some(acquire_lock_file(&self.lock_path(key)).await?)
        } else {
            None
        };
        self.put_locked(key, value, held).await
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        validate_state_key(key)?;
        self.migrate_legacy_names().await?;
        let lock_path = self.lock_path(key);
        match tokio::fs::try_exists(&self.root).await {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(e) => {
                return Err(FaucetError::State(format!(
                    "failed to inspect state dir {}: {e}",
                    self.root.display()
                )));
            }
        }
        let held = acquire_lock_file(&lock_path).await?;
        self.delete_locked(key, lock_path, held).await
    }

    fn supports_compare_and_put(&self) -> bool {
        true
    }

    /// Atomic across processes sharing the directory: the read-compare-write
    /// runs while holding an exclusive OS lock on `<key>.json.lock`, which the
    /// OS releases if the writer dies. Use conditional writes for keys
    /// shared by concurrent holders because plain [`put`](StateStore::put)
    /// takes only an in-process lock.
    async fn compare_and_put(
        &self,
        key: &str,
        expected: Option<&Value>,
        value: &Value,
    ) -> Result<bool, FaucetError> {
        validate_state_key(key)?;
        self.ensure_root().await?;
        let held = acquire_lock_file(&self.lock_path(key)).await?;
        if self.get(key).await?.as_ref() != expected {
            return Ok(false);
        }
        self.put_locked(key, value, Some(held)).await?;
        Ok(true)
    }

    fn supports_compare_and_delete(&self) -> bool {
        true
    }

    async fn compare_and_delete(&self, key: &str, expected: &Value) -> Result<bool, FaucetError> {
        validate_state_key(key)?;
        self.ensure_root().await?;
        let lock_path = self.lock_path(key);
        let held = acquire_lock_file(&lock_path).await?;
        if self.get(key).await?.as_ref() != Some(expected) {
            return Ok(false);
        }
        self.delete_locked(key, lock_path, held).await?;
        Ok(true)
    }

    fn supports_list(&self) -> bool {
        true
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        self.migrate_legacy_names().await?;
        let mut dir = match tokio::fs::read_dir(&self.root).await {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                return Err(FaucetError::State(format!(
                    "failed to list state dir {}: {e}",
                    self.root.display()
                )));
            }
        };
        let mut keys = Vec::new();
        loop {
            let entry = dir.next_entry().await.map_err(|e| {
                FaucetError::State(format!(
                    "failed to list state dir {}: {e}",
                    self.root.display()
                ))
            })?;
            let Some(entry) = entry else { break };
            let name = entry.file_name();
            let Some(stem) = name.to_str().and_then(|n| n.strip_suffix(".json")) else {
                continue;
            };
            let key = if stem.contains('~') {
                tokio::fs::read_to_string(self.root.join(format!("{stem}.key")))
                    .await
                    .ok()
                    .filter(|k| validate_state_key(k).is_ok())
            } else {
                key_from_filename(stem)
            };
            if let Some(key) = key
                && key.starts_with(prefix)
            {
                keys.push(key);
            }
        }
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    async fn check(
        &self,
        _ctx: &crate::check::CheckContext,
    ) -> Result<crate::check::CheckReport, FaucetError> {
        use crate::check::{CheckReport, Probe};
        // Exercise the real put → get → delete cycle on a sentinel key. `put`
        // creates the root dir if needed, so this validates "dir exists +
        // writable" via the actual code path and leaves no residue.
        let start = std::time::Instant::now();
        let probe = match self.sentinel_roundtrip().await {
            Ok(()) => Probe::pass("sentinel", start.elapsed()),
            Err(e) => Probe::fail_hint(
                "sentinel",
                start.elapsed(),
                e.to_string(),
                format!("ensure {} exists and is writable", self.root.display()),
            ),
        };
        Ok(CheckReport::single(probe))
    }
}

impl FileStateStore {
    /// Write, read back, and delete a sentinel key — the body of the `check()`
    /// probe, factored out so the happy path stays linear.
    async fn sentinel_roundtrip(&self) -> Result<(), FaucetError> {
        probe_state_roundtrip(self).await
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    #[test]
    fn unreadable_distant_ancestors_do_not_block_the_state_root() {
        let root = std::path::Path::new("/a/b/c/state");
        let denied = |_: &Path| Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        // Only the root's parent is required.
        let mut seen = Vec::new();
        sync_root_ancestors(root, |dir| {
            seen.push(dir.to_path_buf());
            if dir == Path::new("/a/b/c") {
                Ok(())
            } else {
                denied(dir)
            }
        })
        .unwrap();
        assert_eq!(seen.len(), 4, "every ancestor is still tried: {seen:?}");
        let err = sync_root_ancestors(root, |dir| {
            if dir == Path::new("/a/b/c") {
                denied(dir)
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert!(err.to_string().contains("/a/b/c"), "{err}");
        let err = sync_root_ancestors(root, |dir| {
            if dir == Path::new("/a/b") {
                Err(std::io::Error::other("disk"))
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert!(err.to_string().contains("disk"), "{err}");
    }

    use super::*;

    #[test]
    fn file_state_store_keeps_its_auto_traits() {
        fn assert_auto<T: Send + Sync + Unpin>() {}
        assert_auto::<FileStateStore>();
    }

    fn entry_write(root: &Path, final_path: PathBuf, tmp_path: PathBuf) -> EntryWrite {
        EntryWrite {
            root: root.to_path_buf(),
            final_path,
            tmp_path,
            sidecar: None,
            synced_sidecars: Default::default(),
            bytes: b"{}".to_vec(),
        }
    }

    #[test]
    fn an_entry_write_names_the_step_that_failed() {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let missing = root.join("missing");

        let create = entry_write(root, root.join("k.json"), missing.join("k.tmp"));
        let err = create.write_entry().unwrap_err().to_string();
        assert!(err.contains("failed to create temp state file"), "{err}");

        let tmp = root.join("k.tmp");
        let commit = entry_write(root, missing.join("k.json"), tmp.clone());
        let err = commit.write_entry().unwrap_err().to_string();
        assert!(err.contains("failed to commit state file"), "{err}");

        let mut sidecar = entry_write(root, root.join("k.json"), tmp);
        sidecar.sidecar = Some((missing.join("k.key"), b"k".to_vec()));
        let err = sidecar.run().unwrap_err().to_string();
        assert!(err.contains("failed to write state key file"), "{err}");

        let err = sync_dir_blocking(&missing).unwrap_err().to_string();
        assert!(err.contains("failed to open state dir"), "{err}");
    }

    #[test]
    fn an_entry_write_that_cannot_write_its_bytes_says_so() {
        struct Full;
        impl std::io::Write for Full {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("No space left on device"))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let err = write_temp_bytes(&mut Full, b"{}", Path::new("k.tmp"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to write temp state file"), "{err}");
        assert!(err.contains("No space left"), "{err}");
    }

    #[test]
    fn the_flushed_sidecar_memory_is_dropped_when_full() {
        let dir = TempDir::new().unwrap();
        let mut write = entry_write(
            dir.path(),
            dir.path().join("k.json"),
            dir.path().join("k.tmp"),
        );
        let path = dir.path().join("k.key");
        {
            let mut synced = write.synced_sidecars.lock().unwrap();
            let stale = FileIdentity::of(&std::fs::metadata(dir.path()).unwrap());
            for i in 0..SYNCED_SIDECARS_MAX {
                synced.insert(dir.path().join(format!("other-{i}")), stale.clone());
            }
        }
        write.sidecar = Some((path.clone(), b"k".to_vec()));
        write.run().unwrap();
        let synced = write.synced_sidecars.lock().unwrap();
        assert_eq!(synced.len(), 1);
        assert!(synced.contains_key(&path));
        assert_eq!(std::fs::read(&path).unwrap(), b"k");
    }
    use serde_json::json;
    use std::sync::Arc;
    use tempfile::TempDir;

    // ── key validation ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn a_lock_that_cannot_be_created_is_a_state_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("missing-dir").join("k.lock");
        let err = acquire_lock_file(&path).await.err().unwrap().to_string();
        assert!(err.contains("failed to create state lock"), "{err}");
    }

    #[test]
    fn rejects_empty_key() {
        let err = validate_state_key("").unwrap_err();
        assert!(matches!(err, FaucetError::State(_)));
    }

    #[test]
    fn rejects_path_traversal_segments() {
        for k in [
            "../etc/passwd",
            "a/../b",
            "a/./b",
            "a//b",
            "/a",
            "a/",
            "a/.x",
            "a\\b",
            "..",
            ".",
        ] {
            assert!(validate_state_key(k).is_err(), "expected reject for {k:?}");
        }
        // A `/` that separates a hub owner from a name is fine (#682).
        assert!(validate_state_key("acme/erp::invoices").is_ok());
    }

    #[test]
    fn rejects_leading_dot() {
        assert!(validate_state_key(".hidden").is_err());
    }

    #[test]
    fn rejects_over_long_key() {
        let k = "a".repeat(257);
        assert!(validate_state_key(&k).is_err());
    }

    #[test]
    fn accepts_typical_keys() {
        for k in [
            "github_issues",
            "pipeline:rest:issues",
            "with.dot",
            "with-dash_and_underscore",
            "lower-Case_99",
        ] {
            validate_state_key(k).unwrap_or_else(|e| panic!("expected ok for {k:?}: {e}"));
        }
    }

    // ── MemoryStateStore ────────────────────────────────────────────────────

    #[tokio::test]
    async fn compare_and_put_writes_only_over_the_expected_value() {
        let mem = MemoryStateStore::new();
        assert!(mem.supports_compare_and_put());
        let a = serde_json::json!({"v": 1});
        let b = serde_json::json!({"v": 2});
        assert!(mem.compare_and_put("k", None, &a).await.unwrap());
        assert!(!mem.compare_and_put("k", None, &b).await.unwrap());
        assert!(!mem.compare_and_put("k", Some(&b), &b).await.unwrap());
        assert!(mem.compare_and_put("k", Some(&a), &b).await.unwrap());
        assert_eq!(mem.get("k").await.unwrap(), Some(b.clone()));
        assert!(mem.compare_and_put("bad key!", None, &a).await.is_err());

        let dir = tempfile::tempdir().unwrap();
        let file = FileStateStore::new(dir.path());
        assert!(file.supports_compare_and_put());
        assert!(file.compare_and_put("k", None, &a).await.unwrap());
        assert!(!file.compare_and_put("k", Some(&b), &b).await.unwrap());
        assert!(file.compare_and_put("k", Some(&a), &b).await.unwrap());
        assert_eq!(file.get("k").await.unwrap(), Some(b));
    }

    /// CORE-PIPE-L1: a directory the store creates is 0700 and its files 0600;
    /// an existing entry keeps the mode it has; a planted symlink at a
    /// predictable path is refused and its target left alone.
    #[cfg(unix)]
    #[tokio::test]
    async fn state_files_are_private_and_symlinks_are_refused() {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
        let base = tempfile::tempdir().unwrap();
        let root = base.path().join("fresh/state");
        let store = FileStateStore::new(&root);
        store.put("tenant::pipeline/row", &json!(1)).await.unwrap();
        assert_eq!(std::fs::metadata(&root).unwrap().mode() & 0o777, 0o700);
        for entry in std::fs::read_dir(&root).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                assert_eq!(
                    entry.metadata().unwrap().mode() & 0o777,
                    0o600,
                    "{:?}",
                    entry.path()
                );
            }
        }
        // An existing shared entry keeps its mode across a rewrite.
        let shared = tempfile::tempdir().unwrap();
        let store = FileStateStore::new(shared.path());
        store.put("k", &json!(1)).await.unwrap();
        let entry = store.path_for("k");
        std::fs::set_permissions(&entry, std::fs::Permissions::from_mode(0o644)).unwrap();
        store.put("k", &json!(2)).await.unwrap();
        assert_eq!(std::fs::metadata(&entry).unwrap().mode() & 0o777, 0o644);
        // A symlink planted at the lock path is not followed.
        let victim = shared.path().join("victim");
        std::fs::write(&victim, b"keep").unwrap();
        symlink(&victim, shared.path().join("other.json.lock")).unwrap();
        let err = store
            .compare_and_put("other", None, &json!(1))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("symlink"), "{err}");
        assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
    }

    #[tokio::test]
    async fn conditional_delete_preserves_a_replacement_and_removes_a_match() {
        let dir = tempfile::tempdir().unwrap();
        let file = FileStateStore::new(dir.path());
        let peer = FileStateStore::new(dir.path());
        let memory = MemoryStateStore::new();
        let key = format!("p::{}", "long-name".repeat(22));
        let old = json!({"holder": "old"});
        let next = json!({"holder": "next"});
        for (first, second) in [
            (&file as &dyn StateStore, &peer as &dyn StateStore),
            (&memory, &memory),
        ] {
            assert!(first.supports_compare_and_delete());
            assert!(!first.compare_and_delete(&key, &old).await.unwrap());
            first.put(&key, &old).await.unwrap();
            let (deleted, replaced) = tokio::join!(
                first.compare_and_delete(&key, &old),
                second.compare_and_put(&key, Some(&old), &next),
            );
            let (deleted, replaced) = (deleted.unwrap(), replaced.unwrap());
            assert_ne!(deleted, replaced);
            if replaced {
                assert!(!first.compare_and_delete(&key, &old).await.unwrap());
                assert_eq!(first.get(&key).await.unwrap(), Some(next.clone()));
                assert!(first.compare_and_delete(&key, &next).await.unwrap());
            }
            assert!(first.get(&key).await.unwrap().is_none());
            assert!(first.list("p::").await.unwrap().is_empty());
        }
        assert!(!file.key_sidecar(&key).unwrap().exists());
    }

    #[tokio::test]
    async fn long_key_put_waits_for_the_shared_file_lock() {
        let dir = tempfile::tempdir().unwrap();
        let writer = FileStateStore::new(dir.path());
        let peer = FileStateStore::new(dir.path());
        let key = format!("p::{}", "long-name".repeat(22));
        let held = acquire_lock_file(&peer.lock_path(&key)).await.unwrap();
        let value = json!(7);
        {
            let mut put = std::pin::pin!(writer.put(&key, &value));
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(30), &mut put)
                    .await
                    .is_err()
            );
            assert!(peer.get(&key).await.unwrap().is_none());
            drop(held);
            put.await.unwrap();
        }
        assert_eq!(peer.list("p::").await.unwrap(), vec![key.clone()]);
        assert_eq!(peer.get(&key).await.unwrap(), Some(value));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn file_compare_and_put_is_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let stores: Vec<std::sync::Arc<FileStateStore>> = (0..8)
            .map(|_| std::sync::Arc::new(FileStateStore::new(dir.path())))
            .collect();
        for round in 0..20 {
            let key = format!("lease{round}");
            let tasks: Vec<_> = stores
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let (s, key) = (std::sync::Arc::clone(s), key.clone());
                    tokio::spawn(async move {
                        s.compare_and_put(&key, None, &json!({"by": i}))
                            .await
                            .unwrap()
                    })
                })
                .collect();
            let mut wins = 0;
            for t in tasks {
                wins += usize::from(t.await.unwrap());
            }
            assert_eq!(wins, 1, "exactly one writer takes an absent key");
        }
    }

    /// #862 M-009: a lock file a crashed writer left behind holds no OS lock,
    /// so the next writer takes it at once instead of waiting it out.
    #[tokio::test]
    async fn file_compare_and_put_takes_a_lock_left_by_a_dead_writer() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStateStore::new(dir.path());
        std::fs::write(dir.path().join("lease.json.lock"), b"").unwrap();
        let started = tokio::time::Instant::now();
        assert!(
            store
                .compare_and_put("lease", None, &json!(1))
                .await
                .unwrap()
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(
            store
                .compare_and_put("lease", Some(&json!(1)), &json!(2))
                .await
                .unwrap(),
            "the lock is released after each compare-and-put"
        );
        assert_eq!(store.list("").await.unwrap(), vec!["lease".to_string()]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_delete_removes_the_lock_file_and_the_key_stays_usable() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStateStore::new(dir.path());
        assert!(store.compare_and_put("k", None, &json!(1)).await.unwrap());
        assert!(dir.path().join("k.json.lock").exists());
        store.delete("k").await.unwrap();
        assert!(!dir.path().join("k.json.lock").exists());
        assert!(store.get("k").await.unwrap().is_none());
        assert!(store.compare_and_put("k", None, &json!(2)).await.unwrap());
        assert_eq!(store.get("k").await.unwrap(), Some(json!(2)));
        FileStateStore::new(dir.path().join("never-created"))
            .delete("k")
            .await
            .unwrap();
    }

    /// A waiter that wins the lock on a file `delete` unlinked must not keep
    /// it: a third writer could lock a fresh file at the same path.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_lock_won_on_an_unlinked_file_is_retaken_on_the_path() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k.json.lock");
        let holder = std::fs::File::create(&path).unwrap();
        holder.lock().unwrap();
        let waiter = tokio::spawn({
            let path = path.clone();
            async move { acquire_lock_file(&path).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        std::fs::remove_file(&path).unwrap();
        drop(holder);
        let held = waiter.await.unwrap().unwrap();
        let open = held._file.metadata().unwrap();
        let on_disk = std::fs::metadata(&path).unwrap();
        assert_eq!((open.dev(), open.ino()), (on_disk.dev(), on_disk.ino()));
    }

    #[tokio::test(start_paused = true)]
    async fn file_compare_and_put_gives_up_on_a_live_lock() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStateStore::new(dir.path());
        let held = std::fs::File::create(dir.path().join("k.json.lock")).unwrap();
        held.lock().unwrap();
        let err = store
            .compare_and_put("k", None, &json!(1))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("held by another writer"), "{err}");
        drop(held);
        assert!(store.compare_and_put("k", None, &json!(1)).await.unwrap());
    }

    #[tokio::test]
    async fn memory_get_returns_none_for_missing_key() {
        let s = MemoryStateStore::new();
        assert!(s.get("nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn memory_put_then_get_round_trips() {
        let s = MemoryStateStore::new();
        s.put("k", &json!({"cursor": "abc", "n": 7})).await.unwrap();
        let got = s.get("k").await.unwrap().unwrap();
        assert_eq!(got["cursor"], "abc");
        assert_eq!(got["n"], 7);
    }

    #[tokio::test]
    async fn memory_put_overwrites_previous_value() {
        let s = MemoryStateStore::new();
        s.put("k", &json!(1)).await.unwrap();
        s.put("k", &json!(2)).await.unwrap();
        assert_eq!(s.get("k").await.unwrap().unwrap(), json!(2));
    }

    #[tokio::test]
    async fn memory_delete_makes_get_return_none() {
        let s = MemoryStateStore::new();
        s.put("k", &json!("v")).await.unwrap();
        s.delete("k").await.unwrap();
        assert!(s.get("k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn memory_delete_missing_key_is_ok() {
        let s = MemoryStateStore::new();
        s.delete("absent").await.unwrap();
    }

    #[tokio::test]
    async fn memory_rejects_invalid_keys() {
        let s = MemoryStateStore::new();
        assert!(s.get("a b").await.is_err());
        assert!(s.put("a b", &json!(1)).await.is_err());
        assert!(s.delete("a b").await.is_err());
    }

    // ── FileStateStore ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn file_get_returns_none_for_missing_key() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        assert!(s.get("nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn file_put_creates_root_directory_lazily() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("nested/state");
        let s = FileStateStore::new(&root);
        s.put("k", &json!("v")).await.unwrap();
        assert!(root.is_dir(), "root dir should be created on first put");
    }

    #[tokio::test]
    async fn file_put_then_get_round_trips() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let value = json!({"cursor": "abc", "n": 42, "nested": {"flag": true}});
        s.put("github_issues", &value).await.unwrap();
        let got = s.get("github_issues").await.unwrap().unwrap();
        assert_eq!(got, value);
    }

    #[tokio::test]
    async fn file_round_trip_keeps_every_bit_of_a_float_bookmark() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        for i in (1..3000u32).step_by(37) {
            let f = f64::from(i) / 7.0;
            s.put("floats", &json!({ "cursor": f })).await.unwrap();
            let got = s.get("floats").await.unwrap().unwrap();
            assert_eq!(
                got["cursor"].as_f64().map(f64::to_bits),
                Some(f.to_bits()),
                "{f}"
            );
        }
    }

    #[test]
    fn temp_path_is_unique_and_not_pid_derived() {
        // Regression for F50: the temp filename must not embed the process id.
        // Containers on a shared volume reuse PIDs (each starts at PID 1), so a
        // PID + per-process counter collides across processes and reintroduces
        // the torn-bookmark corruption the unique-temp scheme prevents. The
        // token is a per-process random UUID instead.
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());

        let a = s.temp_path("k");
        let b = s.temp_path("k");
        // Distinct temp paths within one process (the monotonic counter differs).
        assert_ne!(a, b);

        let name_a = a.file_name().unwrap().to_str().unwrap();
        let pid = std::process::id().to_string();
        // The PID must NOT appear as a dotted segment of the temp name.
        assert!(
            !name_a.split('.').any(|seg| seg == pid),
            "temp filename {name_a} must not embed the process id ({pid})"
        );
        assert!(name_a.ends_with(".json.tmp"));
    }

    #[test]
    fn safe_filename_percent_encodes_colon() {
        assert_eq!(
            safe_filename("pipeline:rest:issues"),
            "pipeline%3Arest%3Aissues"
        );
        assert_eq!(safe_filename("plain_key-1.v2"), "plain_key-1.v2");
        // Owner-scoped hub ids (`acme/erp::invoices`) must not become
        // nested directories.
        assert_eq!(
            safe_filename("acme/erp::invoices"),
            "acme%2Ferp%3A%3Ainvoices"
        );
        assert!(validate_state_key("acme/erp::invoices").is_ok());
        assert!(validate_state_key("a b").is_err());
    }

    #[tokio::test]
    async fn file_round_trips_colon_keys_with_safe_filename() {
        // Regression for #78 LOW: the documented `pipeline:rest:issues` key
        // convention must round-trip and produce a Windows-legal filename
        // (no `:` on disk).
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let value = json!({"cursor": "z"});
        s.put("pipeline:rest:issues", &value).await.unwrap();
        assert_eq!(s.get("pipeline:rest:issues").await.unwrap().unwrap(), value);
        // On-disk filename must not contain a colon.
        assert!(dir.path().join("pipeline%3Arest%3Aissues.json").exists());
        let mut has_colon = false;
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            if entry.unwrap().file_name().to_string_lossy().contains(':') {
                has_colon = true;
            }
        }
        assert!(!has_colon, "no state filename may contain ':'");
    }

    #[test]
    fn safe_filename_escapes_uppercase_and_round_trips() {
        assert_eq!(safe_filename("Users::x"), "%55sers%3A%3Ax");
        assert_ne!(
            safe_filename("Users::x").to_lowercase(),
            safe_filename("users::x").to_lowercase()
        );
        for k in ["Users::x", "a/B:c", "plain"] {
            assert_eq!(key_from_filename(&safe_filename(k)).as_deref(), Some(k));
        }
        // Legacy (unescaped) stems still decode.
        assert_eq!(key_from_filename("Users%3Ax").as_deref(), Some("Users:x"));
        assert_eq!(key_from_filename("bad%Z"), None);
        assert_eq!(key_from_filename("a~b"), None);
    }

    #[test]
    fn long_keys_hash_into_a_bounded_stem() {
        let key = format!("p::{}", "A:".repeat(120));
        let stem = safe_filename(&key);
        assert!(stem.len() <= MAX_STEM, "{}", stem.len());
        assert!(stem.contains('~'));
        let other = format!("p::{}B", "A:".repeat(119));
        assert_ne!(safe_filename(&other), stem);
    }

    #[tokio::test]
    async fn keys_differing_only_in_case_keep_separate_files() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        s.put("Users::x", &json!(1)).await.unwrap();
        s.put("users::x", &json!(2)).await.unwrap();
        assert_eq!(s.get("Users::x").await.unwrap(), Some(json!(1)));
        assert_eq!(s.get("users::x").await.unwrap(), Some(json!(2)));
        assert_eq!(s.list("").await.unwrap(), vec!["Users::x", "users::x"]);
    }

    #[tokio::test]
    async fn a_long_key_round_trips_lists_and_deletes() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let key = format!("pipe::row::{}", "parent:".repeat(34));
        assert!(key.len() <= 256);
        s.put(&key, &json!({"c": 1})).await.unwrap();
        assert_eq!(s.get(&key).await.unwrap(), Some(json!({"c": 1})));
        assert_eq!(s.list("pipe").await.unwrap(), vec![key.clone()]);
        s.delete(&key).await.unwrap();
        assert_eq!(s.get(&key).await.unwrap(), None);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn legacy_named_files_are_read_and_migrated() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("Users%3Ax.json"), b"{\"c\":7}").unwrap();
        let s = FileStateStore::new(dir.path());
        // A lowercase key must not read the uppercase key's legacy file.
        assert_eq!(s.get("users:x").await.unwrap(), None);
        assert_eq!(s.get("Users:x").await.unwrap(), Some(json!({"c": 7})));
        s.put("Users:x", &json!({"c": 8})).await.unwrap();
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["%55sers%3Ax.json".to_string()]);
        assert_eq!(s.get("Users:x").await.unwrap(), Some(json!({"c": 8})));
        s.delete("Users:x").await.unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        // A long legacy name is migrated to its hashed name.
        let dir = TempDir::new().unwrap();
        let key = format!("p::{}", "q".repeat(170));
        std::fs::write(
            dir.path().join(format!("p%3A%3A{}.json", "q".repeat(170))),
            b"3",
        )
        .unwrap();
        let s = FileStateStore::new(dir.path());
        assert_eq!(s.list("p").await.unwrap(), vec![key.clone()]);
        assert_eq!(s.get(&key).await.unwrap(), Some(json!(3)));
    }

    /// The write as it was before it became one blocking step.
    async fn put_stepwise(s: &FileStateStore, key: &str, value: &Value) -> Result<(), FaucetError> {
        s.ensure_root().await?;
        let bytes = serde_json::to_vec(value).unwrap();
        s.migrate_legacy_names().await?;
        let final_path = s.entry_path(key);
        let tmp_path = s.temp_path(key);
        if let Some(sidecar) = s.key_sidecar(key) {
            write_synced(&sidecar, key.as_bytes()).await?;
        }
        let mut file = tokio::fs::File::create(&tmp_path).await.unwrap();
        file.write_all(&bytes).await.unwrap();
        file.sync_all().await.unwrap();
        drop(file);
        tokio::fs::rename(&tmp_path, &final_path).await.unwrap();
        sync_dir(&s.root).await
    }

    fn files_of(dir: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| e.path().extension().is_none_or(|ext| ext != "lock"))
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    std::fs::read(e.path()).unwrap(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn put_leaves_the_same_files_as_the_stepwise_write() {
        let long = format!("p::{}", "q".repeat(200));
        let cases = [
            ("plain", json!({"cursor": 7, "ids": [1, 2, 3]})),
            ("Users:x/Y", json!("2026-01-02T03:04:05Z")),
            (long.as_str(), json!({"nested": {"a": null, "b": 1.5}})),
            ("plain", json!({"cursor": 8})),
            (long.as_str(), json!(9)),
        ];
        let (old_dir, new_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let (old, new) = (
            FileStateStore::new(old_dir.path()),
            FileStateStore::new(new_dir.path()),
        );
        for (key, value) in &cases {
            put_stepwise(&old, key, value).await.unwrap();
            new.put(key, value).await.unwrap();
            assert_eq!(files_of(new_dir.path()), files_of(old_dir.path()), "{key}");
        }
        assert_eq!(files_of(new_dir.path()).len(), 4);
    }

    #[tokio::test]
    async fn a_sidecar_is_written_only_when_it_differs() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let key = format!("p::{}", "q".repeat(200));
        let sidecar = s.key_sidecar(&key).unwrap();
        let identity = |p: &std::path::Path| FileIdentity::of(&std::fs::metadata(p).unwrap());

        s.put(&key, &json!(1)).await.unwrap();
        assert_eq!(std::fs::read(&sidecar).unwrap(), key.as_bytes());
        let first = identity(&sidecar);
        assert_eq!(
            s.synced_sidecars.lock().unwrap().get(&sidecar),
            Some(&first)
        );

        s.put(&key, &json!(2)).await.unwrap();
        assert_eq!(
            identity(&sidecar),
            first,
            "an unchanged sidecar is left alone"
        );
        assert_eq!(s.get(&key).await.unwrap(), Some(json!(2)));

        std::fs::write(&sidecar, b"someone else").unwrap();
        s.put(&key, &json!(3)).await.unwrap();
        assert_eq!(std::fs::read(&sidecar).unwrap(), key.as_bytes());

        std::fs::remove_file(&sidecar).unwrap();
        s.put(&key, &json!(4)).await.unwrap();
        assert_eq!(std::fs::read(&sidecar).unwrap(), key.as_bytes());
        assert_eq!(s.list("p").await.unwrap(), vec![key.clone()]);

        s.delete(&key).await.unwrap();
        assert!(!sidecar.exists());
        s.put(&key, &json!(5)).await.unwrap();
        assert_eq!(std::fs::read(&sidecar).unwrap(), key.as_bytes());
    }

    #[tokio::test]
    async fn a_sidecar_another_store_wrote_is_flushed_once_and_remembered() {
        let dir = TempDir::new().unwrap();
        let key = format!("p::{}", "q".repeat(200));
        FileStateStore::new(dir.path())
            .put(&key, &json!(1))
            .await
            .unwrap();
        let s = FileStateStore::new(dir.path());
        let sidecar = s.key_sidecar(&key).unwrap();
        let before = std::fs::metadata(&sidecar).unwrap().modified().unwrap();
        assert!(s.synced_sidecars.lock().unwrap().is_empty());
        s.put(&key, &json!(2)).await.unwrap();
        assert_eq!(
            std::fs::metadata(&sidecar).unwrap().modified().unwrap(),
            before,
            "its content was right, so it is not rewritten"
        );
        assert_eq!(s.synced_sidecars.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_sidecar_memory_is_bounded() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        {
            let mut synced = s.synced_sidecars.lock().unwrap();
            for i in 0..SYNCED_SIDECARS_MAX {
                let meta = std::fs::metadata(dir.path()).unwrap();
                synced.insert(PathBuf::from(format!("/x/{i}")), FileIdentity::of(&meta));
            }
        }
        let key = format!("p::{}", "q".repeat(200));
        s.put(&key, &json!(1)).await.unwrap();
        assert_eq!(s.synced_sidecars.lock().unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn puts_of_different_keys_run_side_by_side_and_all_land() {
        let dir = TempDir::new().unwrap();
        let s = std::sync::Arc::new(FileStateStore::new(dir.path()));
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..200u32 {
            let s = std::sync::Arc::clone(&s);
            tasks.spawn(async move {
                for round in 0..3u32 {
                    s.put(&format!("row::{i}"), &json!({"i": i, "round": round}))
                        .await
                        .unwrap();
                }
            });
        }
        while let Some(done) = tasks.join_next().await {
            done.unwrap();
        }
        for i in 0..200u32 {
            assert_eq!(
                s.get(&format!("row::{i}")).await.unwrap(),
                Some(json!({"i": i, "round": 2}))
            );
        }
        assert!(!has_tmp_residue(dir.path()));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 200);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_abandoned_put_never_lands_after_a_later_one() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        s.put("k", &json!(0)).await.unwrap();
        for round in 1..=50u32 {
            let stale = json!({"stale": round});
            let _ = tokio::time::timeout(
                std::time::Duration::from_micros(u64::from(round) * 20),
                async { s.put("k", &stale).await },
            )
            .await;
            s.put("k", &json!({"fresh": round})).await.unwrap();
            assert_eq!(s.get("k").await.unwrap(), Some(json!({"fresh": round})));
        }
        assert!(!has_tmp_residue(dir.path()));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_file_cas_cannot_overwrite_a_second_store() {
        let dir = TempDir::new().unwrap();
        let first = FileStateStore::new(dir.path());
        let second = FileStateStore::new(dir.path());
        let before = json!(0);
        let abandoned = json!(1);
        let successor = json!(2);
        for round in 0..12 {
            let key = format!("lease-{round}");
            first.put(&key, &before).await.unwrap();
            let _ = tokio::time::timeout(
                std::time::Duration::from_micros(50 * (round + 1)),
                first.compare_and_put(&key, Some(&before), &abandoned),
            )
            .await;
            if !second
                .compare_and_put(&key, Some(&before), &successor)
                .await
                .unwrap()
            {
                assert!(
                    second
                        .compare_and_put(&key, Some(&abandoned), &successor)
                        .await
                        .unwrap()
                );
            }
            assert_eq!(first.get(&key).await.unwrap().as_ref(), Some(&successor));
        }
    }

    #[tokio::test]
    async fn a_root_that_cannot_be_created_keeps_its_error() {
        let dir = TempDir::new().unwrap();
        let blocker = dir.path().join("file");
        std::fs::write(&blocker, b"x").unwrap();
        let s = FileStateStore::new(blocker.join("state"));
        let first = s.put("k", &json!(1)).await.unwrap_err().to_string();
        assert!(
            first.starts_with("State error: failed to create state dir"),
            "{first}"
        );

        // After the first put the root is created inside the write itself.
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("state");
        let s = FileStateStore::new(&root);
        s.put("k", &json!(1)).await.unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        s.put("k", &json!(2)).await.unwrap();
        assert_eq!(s.get("k").await.unwrap(), Some(json!(2)));
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::write(&root, b"x").unwrap();
        let later = s.put("k", &json!(3)).await.unwrap_err().to_string();
        assert!(later.contains("failed to create state dir"), "{later}");
    }

    #[tokio::test]
    async fn a_failed_put_leaves_no_temp_file() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        // A directory where the final file should be makes the rename fail.
        std::fs::create_dir(dir.path().join("k.json")).unwrap();
        std::fs::write(dir.path().join("k.json").join("x"), b"x").unwrap();
        assert!(s.put("k", &json!(1)).await.is_err());
        assert!(!has_tmp_residue(dir.path()));
    }

    #[test]
    fn doctor_sentinel_keys_are_unique_and_valid() {
        let a = doctor_sentinel_key();
        assert_ne!(a, doctor_sentinel_key());
        assert!(a.starts_with(DOCTOR_SENTINEL_KEY));
        validate_state_key(&a).unwrap();
    }

    #[tokio::test]
    async fn doctor_sentinel_attempts_cleanup_and_reports_failures() {
        struct ProbeStore {
            put_fails_after_write: bool,
            read_fails: bool,
            delete_fails: bool,
            inner: MemoryStateStore,
        }

        #[async_trait]
        impl StateStore for ProbeStore {
            async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
                if self.read_fails {
                    return Err(FaucetError::State("read failed".into()));
                }
                self.inner.get(key).await
            }

            async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
                self.inner.put(key, value).await?;
                if self.put_fails_after_write {
                    return Err(FaucetError::State("write failed after publication".into()));
                }
                Ok(())
            }

            async fn delete(&self, key: &str) -> Result<(), FaucetError> {
                self.inner.delete(key).await?;
                if self.delete_fails {
                    return Err(FaucetError::State("cleanup failed".into()));
                }
                Ok(())
            }
        }

        for (put_fails_after_write, read_fails, delete_fails, expected) in [
            (false, false, false, None),
            (true, false, false, Some("write failed after publication")),
            (false, true, false, Some("read failed")),
            (false, true, true, Some("read failed")),
            (false, false, true, Some("cleanup failed")),
        ] {
            let store = ProbeStore {
                put_fails_after_write,
                read_fails,
                delete_fails,
                inner: MemoryStateStore::new(),
            };
            let result = probe_state_roundtrip(&store).await;
            match expected {
                Some(expected) => assert!(result.unwrap_err().to_string().contains(expected)),
                None => result.unwrap(),
            }
            assert!(
                store
                    .inner
                    .list(DOCTOR_SENTINEL_KEY)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    /// True if any `.json.tmp` residue remains in `dir`. Temp names are unique
    /// per write since #146 H10, so we glob for the suffix rather than check a
    /// fixed name (which would never exist now and pass vacuously).
    fn has_tmp_residue(dir: &std::path::Path) -> bool {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().ends_with(".json.tmp"))
    }

    #[tokio::test]
    async fn file_put_overwrites_previous_value_atomically() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        s.put("k", &json!({"v": 1})).await.unwrap();
        s.put("k", &json!({"v": 2})).await.unwrap();
        assert_eq!(s.get("k").await.unwrap().unwrap(), json!({"v": 2}));
        // No temp file left behind.
        assert!(!has_tmp_residue(dir.path()), "no temp residue after put");
    }

    #[test]
    fn file_temp_paths_are_unique_per_write() {
        // H10 (audit #146): the temp path must be unique per write so two
        // writers (different processes, or two store instances in one process
        // with independent write_locks) never `File::create`-truncate a shared
        // temp that the other then renames over the final file (torn state).
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let a = s.temp_path("k");
        let b = s.temp_path("k");
        assert_ne!(a, b, "each write must get a distinct temp path");
        // The committed (final) path stays stable across writes.
        assert_eq!(s.entry_path("k"), s.entry_path("k"));
    }

    #[tokio::test]
    async fn file_put_writes_complete_durable_file_with_no_temp_residue() {
        // Regression for #78/#8. `put` must produce a fully-written, parseable
        // file and leave no temp file behind. (The fsync that makes this
        // durable across a power loss can't be observed on a healthy
        // filesystem, but a regression in the write/rename path — truncation,
        // a leftover .tmp, or an unwritten file — is caught here.) A large
        // payload makes a partial/unflushed write detectable on read-back.
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let big: Vec<Value> = (0..1_000)
            .map(|i| json!({"i": i, "s": "x".repeat(20)}))
            .collect();
        let value = json!({"cursor": "abc", "rows": big});

        s.put("github_issues", &value).await.unwrap();

        // Read the raw file directly (bypassing get) to confirm it is complete.
        let raw = tokio::fs::read(dir.path().join("github_issues.json"))
            .await
            .expect("state file must exist after put");
        assert!(!raw.is_empty(), "state file must not be zero-length");
        let parsed: Value = serde_json::from_slice(&raw).expect("state file must be valid JSON");
        assert_eq!(parsed, value);

        // No temp file left behind.
        assert!(!has_tmp_residue(dir.path()), "no temp residue after put");
    }

    #[tokio::test]
    async fn file_delete_removes_file() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        s.put("k", &json!("v")).await.unwrap();
        s.delete("k").await.unwrap();
        assert!(s.get("k").await.unwrap().is_none());
        assert!(!dir.path().join("k.json").exists());
    }

    #[tokio::test]
    async fn synced_writes_and_directory_syncs() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("k.key");
        write_synced(&path, b"key").await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"key");
        sync_dir(dir.path()).await.unwrap();
        let missing = dir.path().join("missing");
        assert!(write_synced(&missing.join("x"), b"x").await.is_err());
        #[cfg(unix)]
        assert!(matches!(
            sync_dir(&missing).await,
            Err(FaucetError::State(m)) if m.contains("for fsync")
        ));
    }

    #[tokio::test]
    async fn file_delete_missing_key_is_ok() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        s.delete("absent").await.unwrap();
    }

    #[tokio::test]
    async fn file_get_returns_error_for_corrupt_json() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        tokio::fs::create_dir_all(dir.path()).await.unwrap();
        tokio::fs::write(dir.path().join("bad.json"), b"not json")
            .await
            .unwrap();
        let err = s.get("bad").await.unwrap_err();
        match err {
            FaucetError::State(msg) => assert!(msg.contains("bad.json")),
            other => panic!("expected State error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn file_concurrent_puts_do_not_corrupt_or_leak_temp() {
        let dir = TempDir::new().unwrap();
        let s = Arc::new(FileStateStore::new(dir.path()));
        let mut handles = vec![];
        for i in 0..50 {
            let s = Arc::clone(&s);
            handles.push(tokio::spawn(async move {
                s.put("k", &json!({"i": i})).await.unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        // The final value must be one of the 50 we wrote.
        let got = s.get("k").await.unwrap().unwrap();
        let i = got["i"].as_i64().unwrap();
        assert!((0..50).contains(&i));
        // And no temp file should remain.
        assert!(
            !has_tmp_residue(dir.path()),
            "no temp residue after concurrent puts"
        );
    }

    #[tokio::test]
    async fn file_store_works_through_trait_object() {
        let dir = TempDir::new().unwrap();
        let s: Box<dyn StateStore> = Box::new(FileStateStore::new(dir.path()));
        s.put("k", &json!(1)).await.unwrap();
        assert_eq!(s.get("k").await.unwrap().unwrap(), json!(1));
    }

    // ── check() ──────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn memory_check_passes() {
        let s = MemoryStateStore::new();
        let report = s
            .check(&crate::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 0);
        assert!(
            report
                .probes
                .iter()
                .all(|p| matches!(p.status, crate::check::ProbeStatus::Pass))
        );
    }

    #[tokio::test]
    async fn file_check_passes_for_writable_root() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        let report = s
            .check(&crate::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 0, "writable root should pass");
        // The sentinel probe must leave no residue.
        let leftovers: Vec<_> = std::fs::read_dir(dir.path()).unwrap().collect();
        assert!(leftovers.is_empty(), "check() must not leave files behind");
    }

    #[tokio::test]
    async fn file_store_root_returns_configured_directory() {
        let dir = TempDir::new().unwrap();
        let s = FileStateStore::new(dir.path());
        assert_eq!(s.root(), dir.path());
    }

    #[tokio::test]
    async fn default_check_reports_not_implemented() {
        // A StateStore that does not override `check()` falls back to the
        // trait default, which yields a single not-implemented (skipped) probe.
        struct BareStore;
        #[async_trait]
        impl StateStore for BareStore {
            async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
                Ok(None)
            }
            async fn put(&self, _key: &str, _value: &Value) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
                Ok(())
            }
        }
        let s = BareStore;
        let report = s
            .check(&crate::check::CheckContext::default())
            .await
            .unwrap();
        // not_implemented() reports no failures and is not a pass.
        assert_eq!(report.failed_count(), 0);
        assert!(
            report
                .probes
                .iter()
                .any(|p| matches!(p.status, crate::check::ProbeStatus::Skip { .. })),
            "default check must surface a skipped (not-implemented) probe"
        );
    }

    #[tokio::test]
    async fn file_check_fails_when_root_unusable() {
        // Root whose parent is a regular file → create_dir_all fails.
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("not_a_dir");
        std::fs::write(&file, b"x").unwrap();
        let s = FileStateStore::new(file.join("state"));
        let report = s
            .check(&crate::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1, "unusable root should fail");
    }

    #[cfg(feature = "encryption")]
    mod encryption_at_rest {
        use super::*;
        use crate::encryption::{CompiledEncryption, EncryptionSpec, is_encrypted};
        use serde_json::json;

        fn enc(key: &str) -> CompiledEncryption {
            CompiledEncryption::compile(&EncryptionSpec {
                key: key.into(),
                previous_keys: vec![],
                algorithm: Default::default(),
            })
            .unwrap()
        }

        #[tokio::test]
        async fn encrypted_round_trip_and_ciphertext_on_disk() {
            let dir = tempfile::tempdir().unwrap();
            let store = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            store.put("bk", &json!({"lsn": 42})).await.unwrap();
            assert_eq!(store.get("bk").await.unwrap(), Some(json!({"lsn": 42})));

            // On disk it is ciphertext, not JSON.
            let raw = std::fs::read(dir.path().join("bk.json")).unwrap();
            assert!(is_encrypted(&raw));
            assert!(serde_json::from_slice::<Value>(&raw).is_err());

            store.delete("bk").await.unwrap();
            assert_eq!(store.get("bk").await.unwrap(), None);
        }

        #[tokio::test]
        async fn plaintext_file_stays_readable_and_is_sealed_on_next_write() {
            let dir = tempfile::tempdir().unwrap();
            // A pre-encryption bookmark written by an older config.
            let plain = FileStateStore::new(dir.path());
            plain.put("bk", &json!("legacy")).await.unwrap();
            let before = std::fs::read(dir.path().join("bk.json")).unwrap();
            assert!(!is_encrypted(&before));

            let sealed = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            assert_eq!(sealed.get("bk").await.unwrap(), Some(json!("legacy")));
            sealed.put("bk", &json!("updated")).await.unwrap();
            let after = std::fs::read(dir.path().join("bk.json")).unwrap();
            assert!(is_encrypted(&after), "next write must seal the file");
            assert_eq!(sealed.get("bk").await.unwrap(), Some(json!("updated")));
        }

        #[tokio::test]
        async fn wrong_key_is_a_typed_error_not_a_missing_bookmark() {
            let dir = tempfile::tempdir().unwrap();
            let a = FileStateStore::new(dir.path()).with_encryption(enc("right"));
            a.put("bk", &json!(1)).await.unwrap();

            let b = FileStateStore::new(dir.path()).with_encryption(enc("wrong"));
            let err = b.get("bk").await.unwrap_err();
            assert!(matches!(err, FaucetError::State(_)));
            assert!(err.to_string().contains("could not be decrypted"), "{err}");
        }

        #[tokio::test]
        async fn encrypted_file_with_unconfigured_store_is_a_typed_error() {
            let dir = tempfile::tempdir().unwrap();
            let sealed = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            sealed.put("bk", &json!(1)).await.unwrap();

            let plain = FileStateStore::new(dir.path());
            let err = plain.get("bk").await.unwrap_err();
            assert!(err.to_string().contains("no `encryption` block"), "{err}");
        }

        #[tokio::test]
        async fn rotation_reads_old_key_files() {
            let dir = tempfile::tempdir().unwrap();
            let old = FileStateStore::new(dir.path()).with_encryption(enc("old"));
            old.put("bk", &json!("v1")).await.unwrap();

            let rotated = FileStateStore::new(dir.path()).with_encryption(
                CompiledEncryption::compile(&EncryptionSpec {
                    key: "new".into(),
                    previous_keys: vec!["old".into()],
                    algorithm: Default::default(),
                })
                .unwrap(),
            );
            assert_eq!(rotated.get("bk").await.unwrap(), Some(json!("v1")));
            // Re-seal under the new key; a store knowing only "new" can read it.
            rotated.put("bk", &json!("v2")).await.unwrap();
            let new_only = FileStateStore::new(dir.path()).with_encryption(enc("new"));
            assert_eq!(new_only.get("bk").await.unwrap(), Some(json!("v2")));
        }

        #[tokio::test]
        async fn a_legacy_unbound_file_is_read_unchanged_and_bound_on_next_write() {
            let dir = tempfile::tempdir().unwrap();
            let store = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            store.put("bk", &json!({"v": 1})).await.unwrap();
            let path = store.entry_path("bk");
            let legacy = enc("k1").encrypt(br#"{"v":1}"#);
            std::fs::write(&path, &legacy).unwrap();
            assert!(crate::encryption::is_unbound(&legacy));
            // A read never writes: a concurrent writer in another process
            // could otherwise be overwritten with the value read.
            assert_eq!(store.get("bk").await.unwrap(), Some(json!({"v": 1})));
            assert_eq!(std::fs::read(&path).unwrap(), legacy);
            store.put("bk", &json!({"v": 2})).await.unwrap();
            let after = std::fs::read(&path).unwrap();
            assert!(is_encrypted(&after));
            assert!(!crate::encryption::is_unbound(&after));
            assert_eq!(store.get("bk").await.unwrap(), Some(json!({"v": 2})));
        }

        #[tokio::test]
        async fn a_legacy_unbound_file_is_bound_by_compare_and_put() {
            let dir = tempfile::tempdir().unwrap();
            let store = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            store.put("bk", &json!(1)).await.unwrap();
            let path = store.entry_path("bk");
            std::fs::write(&path, enc("k1").encrypt(b"1")).unwrap();
            assert!(
                store
                    .compare_and_put("bk", Some(&json!(1)), &json!(2))
                    .await
                    .unwrap()
            );
            let after = std::fs::read(&path).unwrap();
            assert!(!crate::encryption::is_unbound(&after));
            assert_eq!(store.get("bk").await.unwrap(), Some(json!(2)));
        }

        #[tokio::test]
        async fn no_temp_files_left_behind() {
            let dir = tempfile::tempdir().unwrap();
            let store = FileStateStore::new(dir.path()).with_encryption(enc("k1"));
            store.put("bk", &json!(1)).await.unwrap();
            let leftovers: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.path().to_string_lossy().ends_with(".tmp"))
                .collect();
            assert!(
                leftovers.is_empty(),
                "atomic write must leave no temp files"
            );
        }
    }
}

#[cfg(test)]
mod list_export_tests {
    use super::*;
    use serde_json::json;

    struct Bare(MemoryStateStore);

    #[async_trait]
    impl StateStore for Bare {
        async fn get(&self, key: &str) -> Result<Option<Value>, FaucetError> {
            self.0.get(key).await
        }
        async fn put(&self, key: &str, value: &Value) -> Result<(), FaucetError> {
            if key.ends_with("::boom") {
                return Err(FaucetError::State("disk full".into()));
            }
            self.0.put(key, value).await
        }
        async fn delete(&self, key: &str) -> Result<(), FaucetError> {
            if key.ends_with("::stuck") {
                return Err(FaucetError::State("locked".into()));
            }
            self.0.delete(key).await
        }
    }

    #[tokio::test]
    async fn defaults_cannot_list_and_batch_sequentially() {
        let s = Bare(MemoryStateStore::new());
        assert!(!s.supports_list());
        assert!(!s.supports_atomic_batch());
        assert!(s.list("p::").await.is_err());
        s.put_batch(&[("p::a".into(), json!(1)), ("p::b".into(), json!(2))])
            .await
            .unwrap();
        assert_eq!(s.get("p::b").await.unwrap(), Some(json!(2)));
        let err = s
            .put_batch(&[("p::c".into(), json!(1)), ("p::boom".into(), json!(2))])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("disk full"));
        assert_eq!(
            s.get("p::c").await.unwrap(),
            Some(json!(1)),
            "prefix landed"
        );
    }

    #[tokio::test]
    async fn memory_lists_by_prefix_sorted_and_batches_atomically() {
        let s = MemoryStateStore::new();
        for k in ["p::b", "p::a", "q::a", "p::a::__sla__"] {
            s.put(k, &json!(k)).await.unwrap();
        }
        assert!(s.supports_list());
        assert_eq!(
            s.list("p::").await.unwrap(),
            vec!["p::a", "p::a::__sla__", "p::b"]
        );
        assert!(s.supports_atomic_batch());
        let err = s
            .put_batch(&[("p::x".into(), json!(1)), ("../bad".into(), json!(2))])
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::State(_)));
        assert!(s.get("p::x").await.unwrap().is_none(), "nothing written");
        s.put_batch(&[("p::x".into(), json!(1))]).await.unwrap();
        assert_eq!(s.get("p::x").await.unwrap(), Some(json!(1)));
    }

    #[tokio::test]
    async fn file_lists_decoded_keys_ignoring_temp_and_foreign_files() {
        let dir = tempfile::tempdir().unwrap();
        let s = FileStateStore::new(dir.path());
        assert!(s.list("p::").await.unwrap().is_empty(), "missing root");
        for k in ["p::a", "p::a::__sla__", "acme/p::x", "q::a"] {
            s.put(k, &json!(1)).await.unwrap();
        }
        std::fs::write(dir.path().join("p%3A%3Az.json.tmp"), b"{}").unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"x").unwrap();
        std::fs::write(dir.path().join(".hidden.json"), b"{}").unwrap();
        assert!(s.supports_list());
        assert_eq!(s.list("p::").await.unwrap(), vec!["p::a", "p::a::__sla__"]);
        assert_eq!(s.list("acme/").await.unwrap(), vec!["acme/p::x"]);
        assert!(!s.supports_atomic_batch());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn file_list_reports_unreadable_root() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let s = FileStateStore::new(&file);
        let err = s.list("p::").await.unwrap_err();
        assert!(
            err.to_string().contains("failed to list state dir"),
            "{err}"
        );
    }

    #[test]
    fn export_document_parses_and_validates() {
        let ok = json!({
            "version": 1,
            "pipeline": "orders",
            "exported_at": "2026-09-26T00:00:00Z",
            "keys": {"orders::a": {"id": 3}, "orders::a::__sla__": {}}
        });
        let e = StateExport::from_value(ok).unwrap();
        assert_eq!(e.keys.len(), 2);
        assert_eq!(namespace_prefix("orders"), "orders::");

        let cases = [
            (json!({"pipeline": "o", "keys": {}}), "no `version`"),
            (
                json!({"version": "1", "pipeline": "o"}),
                "must be an integer",
            ),
            (json!({"version": 2, "pipeline": "o"}), "not supported"),
            (json!({"version": 0, "pipeline": "o"}), "not supported"),
            (json!({"version": 1}), "malformed"),
            (json!({"version": 1, "pipeline": "../o"}), "pipeline name"),
            (
                json!({"version": 1, "pipeline": "o", "keys": {"other::a": 1}}),
                "outside the namespace",
            ),
            (
                json!({"version": 1, "pipeline": "o", "keys": {"o::a b": 1}}),
                "illegal character",
            ),
        ];
        for (doc, needle) in cases {
            let err = StateExport::from_value(doc.clone())
                .unwrap_err()
                .to_string();
            assert!(err.contains(needle), "{doc} → {err}");
        }
    }

    #[tokio::test]
    async fn export_then_import_round_trips_and_replace_drops_stale_keys() {
        let from = MemoryStateStore::new();
        from.put("o::a", &json!({"c": 1})).await.unwrap();
        from.put("o::b", &json!(2)).await.unwrap();
        from.put("other::a", &json!(9)).await.unwrap();
        let export = export_namespace(&from, "o").await.unwrap();
        assert_eq!(export.keys.len(), 2);

        let to = MemoryStateStore::new();
        to.put("o::stale", &json!(0)).await.unwrap();
        to.put("o::nested::bookmark", &json!(6)).await.unwrap();
        let r = import_namespace(&to, &export, false).await.unwrap();
        assert!(r.atomic && r.error.is_none());
        assert_eq!(r.written, vec!["o::a", "o::b"]);
        assert!(
            to.get("o::stale").await.unwrap().is_some(),
            "kept without replace"
        );

        let r = import_namespace(&to, &export, true).await.unwrap();
        assert!(!r.atomic);
        assert_eq!(r.deleted, vec!["o::stale"]);
        assert!(to.get("o::stale").await.unwrap().is_none());
        assert_eq!(to.get("o::nested::bookmark").await.unwrap(), Some(json!(6)));
        assert_eq!(to.get("o::a").await.unwrap(), Some(json!({"c": 1})));
    }

    #[tokio::test]
    async fn import_reports_partial_progress_on_a_non_atomic_store() {
        let mut export = StateExport::new("o");
        export.keys.insert("o::a".into(), json!(1));
        export.keys.insert("o::boom".into(), json!(2));
        let s = Bare(MemoryStateStore::new());
        let r = import_namespace(&s, &export, false).await.unwrap();
        assert!(!r.atomic);
        assert_eq!(r.written, vec!["o::a"]);
        assert!(r.error.unwrap().contains("o::boom"));

        let mut bad = StateExport::new("o");
        bad.keys.insert("x::a".into(), json!(1));
        assert!(import_namespace(&s, &bad, false).await.is_err());
    }

    #[tokio::test]
    async fn import_reports_batch_and_delete_failures() {
        struct Failing;
        #[async_trait]
        impl StateStore for Failing {
            async fn get(&self, _: &str) -> Result<Option<Value>, FaucetError> {
                Ok(None)
            }
            async fn put(&self, _: &str, _: &Value) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn delete(&self, _: &str) -> Result<(), FaucetError> {
                Ok(())
            }
            fn supports_atomic_batch(&self) -> bool {
                true
            }
            async fn put_batch(&self, _: &[(String, Value)]) -> Result<(), FaucetError> {
                Err(FaucetError::State("tx aborted".into()))
            }
        }
        assert_eq!(Failing.get("o::a").await.unwrap(), None);
        Failing.put("o::a", &json!(1)).await.unwrap();
        Failing.delete("o::a").await.unwrap();
        let mut export = StateExport::new("o");
        export.keys.insert("o::a".into(), json!(1));
        let r = import_namespace(&Failing, &export, false).await.unwrap();
        assert!(r.written.is_empty());
        assert!(r.error.unwrap().contains("tx aborted"));

        // A replace needs to list the namespace first.
        assert!(import_namespace(&Failing, &export, true).await.is_err());

        let s = Bare(MemoryStateStore::new());
        struct Listing(Bare);
        #[async_trait]
        impl StateStore for Listing {
            async fn get(&self, k: &str) -> Result<Option<Value>, FaucetError> {
                self.0.get(k).await
            }
            async fn put(&self, k: &str, v: &Value) -> Result<(), FaucetError> {
                self.0.put(k, v).await
            }
            async fn delete(&self, k: &str) -> Result<(), FaucetError> {
                self.0.delete(k).await
            }
            async fn list(&self, p: &str) -> Result<Vec<String>, FaucetError> {
                self.0.0.list(p).await
            }
        }
        s.put("o::stuck", &json!(1)).await.unwrap();
        let listing = Listing(s);
        assert_eq!(listing.get("o::stuck").await.unwrap(), Some(json!(1)));
        let r = import_namespace(&listing, &export, true).await.unwrap();
        assert_eq!(r.written, vec!["o::a"]);
        assert!(r.error.unwrap().contains("deleting stale 'o::stuck'"));
    }

    /// A store that does not implement conditional deletion says so, rather
    /// than deleting unconditionally.
    #[tokio::test]
    async fn the_default_conditional_delete_is_refused() {
        struct Plain;
        #[async_trait]
        impl StateStore for Plain {
            async fn get(&self, _: &str) -> Result<Option<Value>, FaucetError> {
                Ok(Some(json!(1)))
            }
            async fn put(&self, _: &str, _: &Value) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn delete(&self, _: &str) -> Result<(), FaucetError> {
                Ok(())
            }
        }
        assert_eq!(Plain.get("k").await.unwrap(), Some(json!(1)));
        Plain.put("k", &json!(1)).await.unwrap();
        Plain.delete("k").await.unwrap();
        assert!(!Plain.supports_compare_and_delete());
        let err = Plain.compare_and_delete("k", &json!(1)).await.unwrap_err();
        assert!(err.to_string().contains("conditional deletion"), "{err}");
    }

    /// A probe whose readback differs from what it wrote fails, after its
    /// sentinel is cleaned up.
    #[tokio::test]
    async fn a_probe_readback_that_differs_fails() {
        struct Lossy(std::sync::Mutex<Vec<String>>);
        #[async_trait]
        impl StateStore for Lossy {
            async fn get(&self, _: &str) -> Result<Option<Value>, FaucetError> {
                Ok(Some(json!({"faucet_doctor": false})))
            }
            async fn put(&self, _: &str, _: &Value) -> Result<(), FaucetError> {
                Ok(())
            }
            async fn delete(&self, key: &str) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push(key.to_string());
                Ok(())
            }
        }
        let store = Lossy(Default::default());
        let err = probe_state_roundtrip(&store).await.unwrap_err();
        assert!(err.to_string().contains("sentinel readback"), "{err}");
        let deleted = store.0.lock().unwrap().clone();
        assert_eq!(deleted.len(), 1);
        assert!(deleted[0].starts_with(DOCTOR_SENTINEL_KEY));
    }

    /// A state file that cannot be removed (here: a directory in its place)
    /// fails the delete instead of reporting it done.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_state_file_that_cannot_be_removed_fails_the_delete() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileStateStore::new(dir.path());
        store.put("p::a", &json!(1)).await.unwrap();
        let path = store.path_for("p::a");
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join("inner"), b"x").unwrap();
        let err = store.delete("p::a").await.unwrap_err();
        assert!(
            err.to_string().contains("failed to delete state file"),
            "{err}"
        );
        assert!(path.is_dir());
    }
}
