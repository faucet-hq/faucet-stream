//! [`SftpBackend`]: the shared file writer's storage on an SFTP server (#777,
//! #886), over the SFTP [`ObjectClient`].
//!
//! A file is uploaded to a hidden temporary name beside its destination and
//! renamed into place, so a reader never sees a partial file. A server with
//! `posix-rename@openssh.com` replaces an existing file atomically; plain
//! SFTP v3 has no replacing rename, so there an existing file is removed
//! first. A new name (the default naming never reuses one) is published
//! atomically either way.
//!
//! The SSH session is opened lazily on first use and reused; after a failed
//! operation a session that no longer answers is dropped, so the next one
//! reconnects. Only the server's typed "no such file" status means "missing";
//! every other stat or remove failure is an error (#783).

use crate::{
    DEFAULT_MAX_LISTED_ENTRIES, SftpConnection, SftpConnectionConfig, SftpError,
    connect_with_extensions, is_no_such_file,
};
use async_trait::async_trait;
use faucet_common_file::write::{NameTemplate, ObjectClient, RemoteBackend};
use faucet_core::FaucetError;
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::observability::RoundtripRecorder;
use russh_sftp::protocol::OpenFlags;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// Copy buffer for uploads and downloads. Larger than any server's
/// `max_write_len` (the protocol default packet is 256 KiB), so each `WRITE`
/// carries a full packet instead of an 8 KiB slice.
const COPY_BUF: usize = 1024 * 1024;
const UPLOAD_SCRATCH_PREFIX: &str = ".faucet-tmp-upload-sftp-";

struct SftpObjects {
    connection: SftpConnectionConfig,
    session: Mutex<Option<Arc<SftpConnection>>>,
    /// Directories known to exist, so an upload does not stat its parents
    /// again.
    dirs: Mutex<HashSet<String>>,
    /// Use `posix-rename` when the server has it (off only in tests, to
    /// cover the plain-`RENAME` fallback against a server that has it).
    posix_rename: bool,
    /// Entries one directory listing may scan (`max_listed_entries`).
    max_listed_entries: usize,
    /// The run's call context (#880): every operation runs through it, once.
    calls: Arc<faucet_core::CallSlot>,
}

/// How long the liveness probe after a failed operation may take.
const LIVENESS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// A probe that timed out or failed below the protocol (I/O, a closed
/// channel) means the session is gone; a server status reply means it lives.
fn session_is_dead<T>(probe: &Result<Result<T, SftpError>, tokio::time::error::Elapsed>) -> bool {
    match probe {
        Err(_) => true,
        Ok(Ok(_)) | Ok(Err(SftpError::Status(_))) => false,
        Ok(Err(_)) => true,
    }
}

fn err(what: &str, path: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("SFTP {what} '{path}' failed: {e}"))
}

/// `Ok(false)` for the server's typed "no such file", the error otherwise.
/// Suffix of the old file while a plain-RENAME replacement is in flight.
use faucet_common_file::write::REPLACED_SUFFIX;

fn missing(what: &str, path: &str, e: SftpError) -> Result<bool, FaucetError> {
    if is_no_such_file(&e) {
        Ok(false)
    } else {
        Err(err(what, path, e))
    }
}

/// The directory and file-name prefix of a key prefix.
fn split_prefix(prefix: &str) -> (String, &str) {
    match prefix.rfind('/') {
        Some(0) => ("/".to_string(), &prefix[1..]),
        Some(i) => (prefix[..i].to_string(), &prefix[i + 1..]),
        None => (".".to_string(), prefix),
    }
}

fn parent(path: &str) -> Option<&str> {
    path.rfind('/')
        .map(|i| &path[..i])
        .filter(|p| !p.is_empty())
}

fn upload_scratch(key: &str, id: uuid::Uuid) -> String {
    let dir = key.rfind('/').map_or("", |i| &key[..=i]);
    format!("{dir}{UPLOAD_SCRATCH_PREFIX}{}", id.simple())
}

fn check_upload_destination(name: &str) -> Result<(), FaucetError> {
    if name.starts_with(UPLOAD_SCRATCH_PREFIX) {
        return Err(FaucetError::Config(format!(
            "SFTP output names beginning with '{UPLOAD_SCRATCH_PREFIX}' are reserved for uploads"
        )));
    }
    Ok(())
}

/// Every ancestor of `dir`, outermost first, ending with `dir` itself.
fn ancestors(dir: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut at = String::new();
    for seg in dir.split('/') {
        if seg.is_empty() {
            if at.is_empty() {
                at.push('/');
            }
            continue;
        }
        if !at.is_empty() && !at.ends_with('/') {
            at.push('/');
        }
        at.push_str(seg);
        out.push(at.clone());
    }
    out
}

impl SftpObjects {
    fn new(connection: SftpConnectionConfig) -> Self {
        Self {
            connection,
            session: Mutex::new(None),
            dirs: Mutex::new(HashSet::new()),
            posix_rename: true,
            max_listed_entries: DEFAULT_MAX_LISTED_ENTRIES,
            calls: Arc::new(faucet_core::CallSlot::new(
                faucet_core::CallContext::new()
                    .without_timeout()
                    .without_retry(),
            )),
        }
    }

    /// The cached connection, or a new one when there is none or one of its
    /// channels refused a packet (that channel is closed).
    async fn connection(&self) -> Result<Arc<SftpConnection>, FaucetError> {
        let mut guard = self.session.lock().await;
        if let Some(s) = guard.as_ref() {
            if s.refusals() == (0, 0) {
                return Ok(s.clone());
            }
            *guard = None;
        }
        let s = Arc::new(Box::pin(connect_with_extensions(&self.connection)).await?);
        *guard = Some(s.clone());
        Ok(s)
    }

    /// Run `op`; when it fails, drop the cached session if one of its
    /// channels refused a packet during `op`, or if it no longer answers, so
    /// the next operation reconnects instead of reusing a dead transport. A
    /// refusal by the SFTP session replaces `op`'s error with the refusal's;
    /// an operation sharing that session at the same time may report it too.
    async fn guarded<T>(
        &self,
        op: impl std::future::Future<Output = Result<T, FaucetError>>,
    ) -> Result<T, FaucetError> {
        let before = self.session.lock().await.clone();
        let before = before.map(|c| {
            let counts = c.refusals();
            (c, counts)
        });
        let result = op.await;
        if result.is_err() {
            let Some(conn) = self.session.lock().await.clone() else {
                return result;
            };
            let (session0, raw0) = match &before {
                Some((c, counts)) if Arc::ptr_eq(c, &conn) => *counts,
                _ => (0, 0),
            };
            let (session, raw) = conn.refusals();
            if session > session0 || raw > raw0 {
                self.forget(&conn).await;
                return match conn.refusal().filter(|_| session > session0) {
                    Some(refusal) => Err(FaucetError::Sink(refusal)),
                    None => result,
                };
            }
            self.drop_if_dead().await;
        }
        result
    }

    /// Drop `conn` from the cache, if it is still the cached one.
    async fn forget(&self, conn: &Arc<SftpConnection>) {
        let mut guard = self.session.lock().await;
        if guard.as_ref().is_some_and(|s| Arc::ptr_eq(s, conn)) {
            *guard = None;
        }
    }

    /// The names in `dir` that `keep` accepts, bounded by
    /// `max_listed_entries`; a missing directory lists as empty.
    async fn list_names(
        &self,
        conn: &SftpConnection,
        dir: &str,
        keep: impl FnMut(&str, &crate::SftpMetadata) -> bool + Send,
    ) -> Result<Vec<String>, FaucetError> {
        match conn.list_dir(dir, self.max_listed_entries, keep).await {
            Ok(entries) => Ok(entries.into_iter().map(|e| e.name).collect()),
            Err(e) if e.is_no_such_file() => Ok(Vec::new()),
            Err(e) => Err(FaucetError::Sink(e.to_string())),
        }
    }

    async fn drop_if_dead(&self) {
        let Some(conn) = self.session.lock().await.clone() else {
            return;
        };
        let probe = tokio::time::timeout(LIVENESS_TIMEOUT, conn.session().canonicalize(".")).await;
        if session_is_dead(&probe) {
            tracing::warn!(
                host = %self.connection.host,
                "SFTP: the session stopped answering; the next operation reconnects"
            );
            self.forget(&conn).await;
        }
    }

    /// Whether `path` is an existing directory; `false` when it is missing.
    async fn is_dir(conn: &SftpConnection, path: &str) -> Result<bool, FaucetError> {
        match conn.session().metadata(path).await {
            Ok(m) => Ok(m.file_type().is_dir()),
            Err(e) => missing("stat", path, e),
        }
    }

    /// Create `dir` and its parents. A directory created or seen once is
    /// cached, so later uploads into it cost no round trip.
    async fn create_dirs(&self, conn: &SftpConnection, dir: &str) -> Result<(), FaucetError> {
        if self.dirs.lock().await.contains(dir) {
            return Ok(());
        }
        if !Self::is_dir(conn, dir).await? {
            for at in ancestors(dir) {
                if self.dirs.lock().await.contains(&at) {
                    continue;
                }
                if let Err(e) = conn.session().create_dir(at.as_str()).await
                    && !Self::is_dir(conn, &at).await?
                {
                    return Err(err("create directory", &at, e));
                }
                self.dirs.lock().await.insert(at);
            }
        }
        self.dirs.lock().await.insert(dir.to_string());
        Ok(())
    }

    /// Move `from` to `to` with POSIX rename or standard create-only RENAME.
    async fn replace(
        &self,
        conn: &SftpConnection,
        from: &str,
        to: &str,
    ) -> Result<(), FaucetError> {
        if self.posix_rename && conn.supports_posix_rename() {
            return conn
                .posix_rename(from, to)
                .await
                .map_err(|e| err("replace", to, e));
        }
        // Plain SFTP v3 RENAME refuses an existing target. Not atomic for
        // readers: between moving the old file aside and renaming the new one
        // in, `to` does not exist, so a concurrent reader can see no file (use
        // a server with `posix-rename@openssh.com` where readers must never
        // see a gap). Never remove the
        // old file first (a failure between the two calls would leave neither
        // version): move it aside, rename into place, then delete the aside,
        // and put the old file back when the second rename fails.
        let aside = format!("{to}{REPLACED_SUFFIX}");
        let first = match conn.session().rename(from, to).await {
            Ok(()) => {
                // A copy an earlier crash left aside is older than what is
                // now in place: clean it up on this next write to the path.
                if let Err(e) = conn.session().remove_file(aside.as_str()).await
                    && !is_no_such_file(&e)
                {
                    tracing::warn!(path = %aside, error = %e, "SFTP: could not delete a leftover replaced copy");
                }
                return Ok(());
            }
            Err(e) => e,
        };
        // Nothing to move: the failure is the source's, not the target's.
        if !conn
            .session()
            .try_exists(from)
            .await
            .map_err(|e| err("stat", from, e))?
        {
            return Err(err(
                "rename into place without POSIX replacement",
                to,
                first,
            ));
        }
        let present = conn
            .session()
            .try_exists(to)
            .await
            .map_err(|e| err("stat", to, e))?;
        if !present {
            return Err(err(
                "rename into place without POSIX replacement",
                to,
                first,
            ));
        }
        // An aside left by a crash while `to` exists is an older version.
        if let Err(e) = conn.session().remove_file(aside.as_str()).await
            && !is_no_such_file(&e)
        {
            return Err(err("clear the earlier replaced copy of", &aside, e));
        }
        conn.session()
            .rename(to, aside.as_str())
            .await
            .map_err(|e| err("move the old file aside", to, e))?;
        if let Err(e) = conn.session().rename(from, to).await {
            if let Err(restore) = conn.session().rename(aside.as_str(), to).await {
                return Err(FaucetError::Sink(format!(
                    "SFTP: replacing '{to}' failed ({e}) and the old file could not be put back \
                     ({restore}); it is kept as '{aside}'"
                )));
            }
            return Err(err("rename into place without POSIX replacement", to, e));
        }
        if let Err(e) = conn.session().remove_file(aside.as_str()).await
            && !is_no_such_file(&e)
        {
            tracing::warn!(path = %aside, error = %e, "SFTP: could not delete the replaced copy");
        }
        Ok(())
    }
}

#[async_trait]
impl ObjectClient for SftpObjects {
    fn describe(&self, key: &str) -> String {
        format!(
            "sftp://{}:{}/{}",
            self.connection.host,
            self.connection.port,
            key.trim_start_matches('/')
        )
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        self.calls
            .call_once("list", self.guarded(self.list_now(prefix)))
            .await
    }

    async fn exists(&self, key: &str) -> Result<bool, FaucetError> {
        self.calls
            .call_once("head", self.guarded(self.exists_now(key)))
            .await
    }

    /// The directories in `prefix`'s directory whose names start with the
    /// rest of it (a listing returns files only).
    async fn list_dirs(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        self.calls
            .call_once("list", self.guarded(self.list_dirs_now(prefix)))
            .await
    }

    async fn remove_empty_dir(&self, dir: &str) -> Result<(), FaucetError> {
        self.calls
            .call_once("delete", self.guarded(self.remove_dir_now(dir)))
            .await
    }

    async fn download(&self, key: &str, to: &Path) -> Result<(), FaucetError> {
        self.calls
            .call_once("get", self.guarded(self.download_now(key, to)))
            .await
    }

    async fn upload(&self, from: &Path, key: &str) -> Result<(), FaucetError> {
        self.calls
            .call_once(
                "put",
                self.guarded(self.upload_now(from, key, uuid::Uuid::new_v4())),
            )
            .await
    }

    fn supports_create_new(&self) -> bool {
        true
    }

    async fn create_new(&self, key: &str, bytes: &[u8]) -> Result<bool, FaucetError> {
        self.calls
            .call_once("claim", self.guarded(self.create_new_now(key, bytes)))
            .await
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        self.calls
            .call_once("delete", self.guarded(self.delete_now(key)))
            .await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<(), FaucetError> {
        self.calls
            .call_once("copy", self.guarded(self.rename_now(from, to)))
            .await
    }

    fn set_roundtrip_recorder(&self, recorder: Arc<RoundtripRecorder>) {
        self.calls.install_recorder(recorder);
    }

    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    /// Open (or reuse) the SSH session: the server is reachable, its host
    /// key is trusted and the credentials work. Writes nothing.
    async fn check(&self, ctx: &CheckContext) -> Result<Option<CheckReport>, FaucetError> {
        let started = std::time::Instant::now();
        let connected = tokio::time::timeout(
            ctx.timeout,
            self.calls
                .call_once("head", async { self.connection().await.map(|_| ()) }),
        )
        .await;
        let probe = match connected {
            Ok(Ok(())) => Probe::pass("auth", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                e.to_string(),
                "check host, port, credentials, host-key policy, and network",
            ),
            Err(_) => Probe::fail("network", started.elapsed(), "timed out"),
        };
        Ok(Some(CheckReport::single(probe)))
    }
}

/// The operations behind [`ObjectClient`], each run as one call.
impl SftpObjects {
    async fn list_now(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let conn = self.connection().await?;
        let (dir, start) = split_prefix(prefix);
        let base = &prefix[..prefix.len() - start.len()];
        let names = self
            .list_names(&conn, &dir, |name, meta| {
                meta.file_type().is_file() && name.starts_with(start)
            })
            .await?;
        Ok(names.into_iter().map(|n| format!("{base}{n}")).collect())
    }

    async fn exists_now(&self, key: &str) -> Result<bool, FaucetError> {
        let conn = self.connection().await?;
        conn.session()
            .try_exists(key)
            .await
            .map_err(|e| err("stat", key, e))
    }

    async fn download_now(&self, key: &str, to: &Path) -> Result<(), FaucetError> {
        let conn = self.connection().await?;
        let remote = conn
            .session()
            .open(key)
            .await
            .map_err(|e| err("open", key, e))?;
        let mut local = tokio::fs::File::create(to)
            .await
            .map_err(|e| err("create local copy of", key, e))?;
        let mut remote = tokio::io::BufReader::with_capacity(COPY_BUF, remote);
        tokio::io::copy_buf(&mut remote, &mut local)
            .await
            .map_err(|e| err("download", key, e))?;
        local.flush().await.map_err(|e| err("download", key, e))
    }

    async fn upload_now(&self, from: &Path, key: &str, id: uuid::Uuid) -> Result<(), FaucetError> {
        let name = key.rsplit('/').next().unwrap_or(key);
        check_upload_destination(name)?;
        let local = tokio::fs::File::open(from)
            .await
            .map_err(|e| err("open local file for", key, e))?;
        let mut local = tokio::io::BufReader::with_capacity(COPY_BUF, local);
        let conn = self.connection().await?;
        if let Some(dir) = parent(key) {
            self.create_dirs(&conn, dir).await?;
        }
        let tmp = upload_scratch(key, id);
        let sftp = conn.session();
        let remote = sftp
            .open_with_flags(
                tmp.as_str(),
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
            .map_err(|e| err("open for write", &tmp, e))?;
        let result = async {
            let mut remote = remote;
            tokio::io::copy_buf(&mut local, &mut remote)
                .await
                .map_err(|e| err("write", &tmp, e))?;
            remote.flush().await.map_err(|e| err("flush", &tmp, e))?;
            remote.shutdown().await.map_err(|e| err("close", &tmp, e))?;
            self.replace(&conn, &tmp, key).await
        }
        .await;
        if result.is_err() {
            let _ = sftp.remove_file(tmp.as_str()).await;
        }
        result
    }

    /// Create `key` with `bytes` only when absent (`SSH_FXF_EXCL`). SFTP v3
    /// reports an existing file as a generic failure, so a failed exclusive
    /// open on a key that exists means "exists".
    async fn create_new_now(&self, key: &str, bytes: &[u8]) -> Result<bool, FaucetError> {
        let conn = self.connection().await?;
        if let Some(dir) = parent(key) {
            self.create_dirs(&conn, dir).await?;
        }
        let sftp = conn.session();
        let mut remote = match sftp
            .open_with_flags(
                key,
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            )
            .await
        {
            Ok(f) => f,
            Err(e) => {
                return match sftp.try_exists(key).await {
                    Ok(true) => Ok(false),
                    _ => Err(err("create", key, e)),
                };
            }
        };
        remote
            .write_all(bytes)
            .await
            .map_err(|e| err("write", key, e))?;
        remote.flush().await.map_err(|e| err("flush", key, e))?;
        remote.shutdown().await.map_err(|e| err("close", key, e))?;
        Ok(true)
    }

    async fn list_dirs_now(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let conn = self.connection().await?;
        let (dir, start) = split_prefix(prefix);
        let base = &prefix[..prefix.len() - start.len()];
        let names = self
            .list_names(&conn, &dir, |name, meta| {
                meta.file_type().is_dir() && name.starts_with(start)
            })
            .await?;
        Ok(names.into_iter().map(|n| format!("{base}{n}")).collect())
    }

    async fn remove_dir_now(&self, dir: &str) -> Result<(), FaucetError> {
        let conn = self.connection().await?;
        let removed = match conn.session().remove_dir(dir).await {
            Ok(()) => Ok(()),
            Err(e) => missing("delete", dir, e).map(|_| ()),
        };
        if removed.is_ok() {
            // The directory no longer exists: forget it and anything cached
            // below it, so a later upload creates it again.
            let below = format!("{}/", dir.trim_end_matches('/'));
            self.dirs
                .lock()
                .await
                .retain(|d| d != dir && !d.starts_with(&below));
        }
        removed
    }

    async fn delete_now(&self, key: &str) -> Result<(), FaucetError> {
        let conn = self.connection().await?;
        match conn.session().remove_file(key).await {
            Ok(()) => Ok(()),
            Err(e) => missing("delete", key, e).map(|_| ()),
        }
    }

    async fn rename_now(&self, from: &str, to: &str) -> Result<(), FaucetError> {
        let conn = self.connection().await?;
        if let Some(dir) = parent(to) {
            self.create_dirs(&conn, dir).await?;
        }
        self.replace(&conn, from, to).await
    }
}

/// A [`StorageBackend`](faucet_common_file::write::StorageBackend) on a
/// directory of an SFTP server.
///
/// Each file is built in a local scratch file and uploaded to a hidden
/// temporary name beside its destination, then renamed into place
/// (`posix-rename` when the server has it), so a reader never sees a partial
/// file. Missing directories are created. The SSH session is opened on first
/// use and reused; one that stops answering is replaced on the next call.
///
/// Every operation runs through the run's call context (#880) and reports
/// to its round-trip recorder; the preflight probe opens the session.
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
pub struct SftpBackend {
    remote: RemoteBackend,
    objects: Arc<SftpObjects>,
}

faucet_common_file::delegate_storage_backend!(SftpBackend, remote);

impl SftpBackend {
    /// Start building a backend on the server `connection` names. Opens no
    /// connection.
    pub fn builder(connection: SftpConnectionConfig) -> SftpBackendBuilder {
        SftpBackendBuilder {
            connection,
            concurrency: 1,
            scratch_dir: None,
            max_listed_entries: DEFAULT_MAX_LISTED_ENTRIES,
        }
    }

    /// The connection config.
    pub fn connection(&self) -> &SftpConnectionConfig {
        &self.objects.connection
    }

    /// The generic remote backend this one is built on.
    pub fn remote(&self) -> &RemoteBackend {
        &self.remote
    }
}

impl std::fmt::Debug for SftpBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SftpBackend")
            .field("host", &self.objects.connection.host)
            .field("port", &self.objects.connection.port)
            .field("base", &self.remote.base())
            .finish()
    }
}

/// Builds an [`SftpBackend`].
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
#[must_use]
pub struct SftpBackendBuilder {
    connection: SftpConnectionConfig,
    concurrency: usize,
    scratch_dir: Option<PathBuf>,
    max_listed_entries: usize,
}

impl SftpBackendBuilder {
    /// Entries one directory listing may scan before it fails. Default
    /// [`DEFAULT_MAX_LISTED_ENTRIES`].
    pub fn max_listed_entries(mut self, n: usize) -> Self {
        self.max_listed_entries = n;
        self
    }

    /// Files uploaded at once over the one session. Default 1.
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n;
        self
    }

    /// Where files are built before they are uploaded. Default: the system
    /// temporary directory.
    pub fn scratch_dir(mut self, dir: Option<&Path>) -> Self {
        self.scratch_dir = dir.map(Path::to_path_buf);
        self
    }

    /// The backend for remote paths `base` + a name `template` produces.
    pub fn build(
        self,
        base: impl Into<String>,
        template: &NameTemplate,
    ) -> Result<SftpBackend, FaucetError> {
        check_upload_destination(&template.name)?;
        let mut objects = SftpObjects::new(self.connection);
        objects.max_listed_entries = self.max_listed_entries;
        let objects = Arc::new(objects);
        let remote =
            RemoteBackend::new(objects.clone(), base, template, self.scratch_dir.as_deref())?
                .with_upload_concurrency(self.concurrency);
        Ok(SftpBackend { remote, objects })
    }
}

#[cfg(test)]
mod tests;
