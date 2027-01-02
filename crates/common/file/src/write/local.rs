//! The local-filesystem backend: scratch files beside the destination,
//! fsync, and an atomic rename into place. File-system calls run on Tokio's
//! blocking pool, so a hung disk never blocks an async worker and dropping
//! the caller's future stops waiting on it.

use super::backend::{Area, SideCreate, StorageBackend};
use super::layout::{COMMIT_LEDGER_SUFFIX, NameTemplate, TMP_SUFFIX, io_err, tmp_path};
#[cfg(unix)]
use super::lock::ExecutionFence;
use super::lock::ExecutionFenceAttempt;
use faucet_core::FaucetError;
use std::path::{Path, PathBuf};

const EXECUTION_FENCE_FILE: &str = ".execution-fence";

/// Files in one local directory; overwrite runs keep their files in a hidden
/// swap directory inside it.
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
#[derive(Debug, Clone)]
pub struct LocalBackend {
    dir: PathBuf,
    swap: PathBuf,
    /// The joined overwrite run's own swap directory (see
    /// [`StorageBackend::join_overwrite_run`]).
    run_swap: std::sync::OnceLock<PathBuf>,
    template: NameTemplate,
    create_dirs: bool,
    /// This writer's own scratch directory, shared by its clones.
    scratch: std::sync::Arc<OwnedScratch>,
    /// Set once the filesystem refused advisory locks: the writer then
    /// coordinates through the lease lock's side files alone, as remote
    /// backends do.
    fence_unavailable: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// This backend is the view of the output under its earlier release's
    /// names (see [`StorageBackend::legacy_view`]).
    legacy_names: bool,
}

/// The scratch directory one writer builds destination files in, beside the
/// destination so publishing is a rename. Removed when the last clone of
/// its backend is dropped.
#[derive(Debug)]
struct OwnedScratch {
    dir: PathBuf,
    owner: std::sync::Mutex<Option<Option<std::fs::File>>>,
}

impl Drop for OwnedScratch {
    fn drop(&mut self) {
        let made = self.owner.get_mut().map(|o| o.is_some()).unwrap_or(true);
        if made {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

impl OwnedScratch {
    /// Create the directory and lock its owner file, once; and remove every
    /// other writer's scratch directory of this output whose writer is gone.
    fn make(&self, parent: &Path, template: &NameTemplate) -> Result<(), FaucetError> {
        let mut owner = self.owner.lock().unwrap_or_else(|p| p.into_inner());
        if owner.is_some() && self.dir.is_dir() {
            return Ok(());
        }
        super::scratch::sweep_orphaned(parent, &scratch_dir_prefix(template), Some(&self.dir));
        faucet_core::path_guard::check(&self.dir)?;
        match std::fs::create_dir(&self.dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io_err("creating the scratch directory", &self.dir, e)),
        }
        refuse_linked_dir(&self.dir)?;
        let lock = super::scratch::lock_owner(&self.dir)
            .map_err(|e| io_err("locking the scratch directory", &self.dir, e))?;
        *owner = Some(lock);
        Ok(())
    }
}

/// The prefix of every writer's scratch directory name for `template`.
fn scratch_dir_prefix(template: &NameTemplate) -> String {
    format!("{}.scratch-", template.swap_dir_name())
}

impl LocalBackend {
    /// Write `template`'s files into `dir` (`""` = the working directory),
    /// keeping overwrite runs in `dir/<template.swap_dir_name()>`. With
    /// `create_dirs` false a missing `dir` is an error rather than created.
    pub fn new(dir: &str, template: &NameTemplate, create_dirs: bool) -> Self {
        let dir = if dir.is_empty() {
            PathBuf::from(".")
        } else {
            PathBuf::from(dir)
        };
        let id = uuid::Uuid::new_v4().simple().to_string();
        Self {
            swap: dir.join(template.swap_dir_name()),
            run_swap: std::sync::OnceLock::new(),
            scratch: std::sync::Arc::new(OwnedScratch {
                dir: dir.join(format!("{}{}", scratch_dir_prefix(template), &id[..12])),
                owner: std::sync::Mutex::new(None),
            }),
            dir,
            template: template.clone(),
            create_dirs,
            fence_unavailable: std::sync::Arc::default(),
            legacy_names: false,
        }
    }

    /// This backend as a client that has no advisory locks: it coordinates
    /// through the lease lock only. For tests of mixed fence and lease-only
    /// writers on one output.
    #[cfg(test)]
    pub(crate) fn without_fence(self) -> Self {
        self.fence_unavailable
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self
    }

    /// The directory this writer builds destination files in before they
    /// are renamed into place (`<dir>/.faucet-overwrite-<tag>.scratch-<id>/`).
    pub fn scratch_dir(&self) -> &Path {
        &self.scratch.dir
    }

    fn side_dir(&self) -> PathBuf {
        self.dir
            .join(self.template.commit_ledger_dir_name_in(self.legacy_names))
    }

    /// The destination directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The overwrite swap directory (the joined run's own, once joined).
    pub fn swap_dir(&self) -> &Path {
        self.run_swap.get().unwrap_or(&self.swap)
    }

    fn swap_run_dir(&self, run: Option<&str>) -> Result<PathBuf, FaucetError> {
        if let Some(token) = run {
            faucet_core::idempotency::check_overwrite_run_token(token)?;
        }
        Ok(self
            .dir
            .join(self.template.swap_run_dir_name_in(run, self.legacy_names)))
    }

    fn area(&self, area: Area) -> &Path {
        match area {
            Area::Destination => &self.dir,
            Area::Swap => self.swap_dir(),
        }
    }

    fn path(&self, area: Area, name: &str) -> PathBuf {
        self.area(area).join(name)
    }

    async fn fs<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> Result<T, FaucetError> + Send + 'static,
    ) -> Result<T, FaucetError> {
        #[cfg(unix)]
        if let Some(fence) = ExecutionFence::current() {
            let dir = self.dir.clone();
            // The fence is this output's current one, whichever names the
            // backend (a legacy view included) reads its files under.
            let lock_path = self
                .dir
                .join(self.template.commit_ledger_dir_name())
                .join(EXECUTION_FENCE_FILE);
            return fs(move || {
                fence.check_family(&dir, &lock_path)?;
                let result = f();
                drop(fence);
                result
            })
            .await;
        }
        fs(f).await
    }
}

/// Run `f` on the blocking pool.
async fn fs<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, FaucetError> + Send + 'static,
) -> Result<T, FaucetError> {
    tokio::task::spawn_blocking(f).await.map_err(|e| {
        FaucetError::Sink(format!("file sink: a file-system task did not finish: {e}"))
    })?
}

fn sync_directory(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    return std::fs::File::open(if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    })?
    .sync_all();

    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

fn parent(path: &Path) -> &Path {
    path.parent().unwrap_or_else(|| Path::new("."))
}

#[derive(Debug)]
struct UncertainRename(FaucetError);

impl std::fmt::Display for UncertainRename {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for UncertainRename {}

pub(crate) fn rename_outcome_uncertain(error: &FaucetError) -> bool {
    matches!(error, FaucetError::Custom(error) if error.is::<UncertainRename>())
}

fn sync_existing_ancestor(dir: &Path) -> std::io::Result<()> {
    let mut result = sync_directory(dir);
    for ancestor in dir.ancestors().skip(1) {
        if !result
            .as_ref()
            .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            break;
        }
        result = sync_directory(ancestor);
    }
    result
}

fn rename_durably(
    from: &Path,
    to: &Path,
    mut sync: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    std::fs::File::open(from)
        .and_then(|f| f.sync_all())
        .map_err(|e| io_err("syncing", from, e))?;
    std::fs::rename(from, to).map_err(|e| io_err("renaming into place", to, e))?;
    let destination = parent(to);
    let source = parent(from);
    let mut post_rename = || {
        sync(destination)
            .map_err(|e| io_err("syncing destination directory after rename", destination, e))?;
        if source != destination {
            sync(source).map_err(|e| io_err("syncing source directory after rename", source, e))?;
        }
        Ok(())
    };
    post_rename().map_err(|e| FaucetError::Custom(Box::new(UncertainRename(e))))
}

fn create_durable_side_file(
    path: &Path,
    text: &str,
    sync: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<SideCreate, FaucetError> {
    use std::io::Write as _;
    let mut file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(SideCreate::Exists),
        Err(e) => return Err(io_err("creating", path, e)),
    };
    file.write_all(text.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| io_err("writing", path, e))?;
    let dir = parent(path);
    sync(dir).map_err(|e| io_err("syncing side-file directory after create", dir, e))?;
    Ok(SideCreate::Created)
}

fn remove_durable_file(
    path: &Path,
    sync: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io_err("removing earlier output", path, e)),
    }
    let dir = parent(path);
    sync(dir).map_err(|e| io_err("syncing directory after deletion", dir, e))
}

fn remove_swap_file(
    path: &Path,
    swap: &Path,
    mut sync: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io_err("removing earlier output", path, e)),
    }
    match std::fs::remove_dir(swap) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => match sync(swap) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(io_err(
                    "syncing overwrite swap directory after deletion",
                    swap,
                    e,
                ));
            }
        },
        Err(e) => return Err(io_err("removing empty overwrite swap area", swap, e)),
    }
    let dir = parent(swap);
    sync(dir).map_err(|e| io_err("syncing destination after swap directory removal", dir, e))
}

fn remove_swap_directory(
    swap: &Path,
    sync: impl FnOnce(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    match std::fs::remove_dir_all(swap) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(io_err("removing an overwrite swap area", swap, e)),
    }
    let dir = parent(swap);
    sync(dir).map_err(|e| io_err("syncing destination after swap directory removal", dir, e))
}

fn prepare_directory(
    dir: &Path,
    create: bool,
    sync: impl FnOnce(&Path) -> Result<(), FaucetError>,
) -> Result<bool, FaucetError> {
    let existed = dir.is_dir();
    if !existed {
        if !create {
            return Err(FaucetError::Sink(format!(
                "file sink: directory '{}' does not exist and `create_dirs` is off",
                dir.display()
            )));
        }
        std::fs::create_dir_all(dir).map_err(|e| io_err("creating directory", dir, e))?;
    }
    sync(dir)?;
    Ok(existed)
}

fn sync_prepared_directory(dir: &Path) -> Result<(), FaucetError> {
    #[cfg(unix)]
    sync_prepared_ancestors(dir, |path| std::fs::File::open(path)?.sync_all())?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(unix)]
fn sync_prepared_ancestors(
    dir: &Path,
    mut sync: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<(), FaucetError> {
    let absolute = std::path::absolute(dir)
        .map_err(|e| io_err("resolving directory for preparation", dir, e))?;
    let mut synced = std::collections::HashSet::new();
    let mut attempted = 0_usize;
    // Resolve each prefix because a symlink or `..` can leave the final directory's ancestry.
    for prefix in absolute.ancestors() {
        let resolved = prefix
            .canonicalize()
            .map_err(|e| io_err("resolving directory for preparation", prefix, e))?;
        for parent in resolved.ancestors() {
            if !synced.insert(parent.to_path_buf()) {
                break;
            }
            // The directory and its parent are the ones this process may have
            // created. Further up, an ancestor it cannot open (mode 0711 home,
            // hardened volume) or a filesystem refusing a directory fsync is
            // not a reason to refuse the output.
            attempted += 1;
            if let Err(e) = sync(parent) {
                let tolerated = attempted > 2
                    && matches!(
                        e.kind(),
                        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput
                    );
                if !tolerated {
                    return Err(io_err("syncing directory for preparation", parent, e));
                }
            }
        }
        if prefix == resolved.as_path() {
            break;
        }
    }
    Ok(())
}

/// Write `bytes` to a new file at `path`, fsynced. Whatever is at `path`
/// already (a stale file or a link) is removed, never followed.
pub(crate) fn write_fresh(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// Refuse a directory that is a link: side files are only written in real
/// directories of the output.
fn refuse_linked_dir(dir: &Path) -> Result<(), FaucetError> {
    match std::fs::symlink_metadata(dir) {
        Ok(m) if m.file_type().is_symlink() => Err(FaucetError::Sink(format!(
            "file sink: '{}' is a link, not a directory",
            dir.display()
        ))),
        _ => Ok(()),
    }
}

fn check_swap_directory(dir: &Path) -> Result<(), FaucetError> {
    if dir
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.to_ascii_lowercase().ends_with(COMMIT_LEDGER_SUFFIX))
    {
        return Err(FaucetError::Sink(format!(
            "file sink: overwrite swap area '{}' conflicts with a commit ledger",
            dir.display()
        )));
    }
    refuse_linked_dir(dir)
}

fn check_side_file_name(name: &str, operation: &str) -> Result<(), FaucetError> {
    if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name))
        || name.eq_ignore_ascii_case(EXECUTION_FENCE_FILE)
    {
        return Err(FaucetError::Sink(format!(
            "file sink: {operation} side file: invalid or reserved name '{name}'"
        )));
    }
    Ok(())
}

/// Whether a lock failure is the filesystem's definite "advisory locks are not
/// implemented" (`ENOSYS`, `EOPNOTSUPP`/`ENOTSUP`, which std reports as
/// [`std::io::ErrorKind::Unsupported`] on every unix), rather than a fault or a
/// transient one worth failing the write for. Raw errno numbers are not used:
/// they differ per OS (`ENOLCK` is 37 on Linux, a different error on macOS) and
/// `ENOLCK` is transient on NFS when the lock daemon flaps, so it is never a
/// reason to leave the fence.
#[cfg(unix)]
fn lock_unsupported(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::Unsupported
}

#[cfg(unix)]
fn open_execution_fence(path: &Path) -> Result<std::fs::File, FaucetError> {
    use std::io::ErrorKind;
    use std::os::unix::fs::MetadataExt as _;

    match std::fs::File::create_new(path) {
        Ok(file) => Ok(file),
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            let meta = std::fs::symlink_metadata(path)
                .map_err(|e| io_err("checking the execution fence", path, e))?;
            if !meta.is_file() || meta.nlink() != 1 {
                return Err(FaucetError::Sink(format!(
                    "file sink: execution fence '{}' must be a regular file with one link",
                    path.display()
                )));
            }
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .map_err(|e| io_err("opening the execution fence", path, e))
        }
        Err(e) => Err(io_err("creating the execution fence", path, e)),
    }
}

fn read_recovery_text(dir: &Path, path: &Path, op: &str) -> Result<Option<String>, FaucetError> {
    refuse_linked_dir(dir)?;
    faucet_core::path_guard::check(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => std::fs::read_to_string(path)
            .map(Some)
            .map_err(|e| io_err(op, path, e)),
        Ok(_) => Err(FaucetError::Sink(format!(
            "file sink: {op}: '{}' is not a regular file",
            path.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err(op, path, e)),
    }
}

fn read_durable_commit_record(
    dir: &Path,
    path: &Path,
    mut sync: impl FnMut(&Path) -> std::io::Result<()>,
) -> Result<Option<String>, FaucetError> {
    let record = read_recovery_text(dir, path, "reading the overwrite commit ledger")?;
    if record.is_some() {
        sync(dir).map_err(|e| io_err("syncing the overwrite commit ledger directory", dir, e))?;
        let output = parent(dir);
        sync(output)
            .map_err(|e| io_err("syncing the overwrite commit ledger parent", output, e))?;
    }
    Ok(record)
}

/// Remove the scratch files of `template` a crashed run left in `dir`.
fn remove_stale_scratch(dir: &Path, template: &NameTemplate) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|n| template.owns_scratch(n))
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[faucet_core::async_trait]
impl StorageBackend for LocalBackend {
    fn describe(&self, area: Area, name: &str) -> String {
        self.path(area, name).display().to_string()
    }

    fn local_path(&self, area: Area, name: &str) -> Option<PathBuf> {
        Some(self.path(area, name))
    }

    fn requires_execution_fence(&self) -> bool {
        // Advisory file locks need the std lock API's platform support and a
        // filesystem that grants them; without either, the lease lock's side
        // files (created exclusively on every platform) coordinate writers.
        cfg!(unix)
            && !self
                .fence_unavailable
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn try_execution_fence(&self) -> Result<ExecutionFenceAttempt, FaucetError> {
        #[cfg(unix)]
        {
            let dir = self.dir.clone();
            let create_dirs = self.create_dirs;
            let ledger_name = self.template.commit_ledger_dir_name();
            let ledger = dir.join(&ledger_name);
            let lock_name = PathBuf::from(ledger_name).join(EXECUTION_FENCE_FILE);
            let lock_path = dir.join(&lock_name);
            let flag = self.fence_unavailable.clone();
            fs(move || {
                faucet_core::path_guard::check(&dir)?;
                let directory = match std::fs::File::open(&dir) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && create_dirs => {
                        std::fs::create_dir_all(&dir)
                            .map_err(|e| io_err("creating the fenced directory", &dir, e))?;
                        std::fs::File::open(&dir)
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        return Err(FaucetError::Sink(format!(
                            "file sink: directory '{}' is missing (create_dirs is false)",
                            dir.display()
                        )));
                    }
                    other => other,
                }
                .map_err(|e| io_err("opening the directory for locking", &dir, e))?;
                if !directory
                    .metadata()
                    .map_err(|e| io_err("checking the directory for locking", &dir, e))?
                    .is_dir()
                {
                    return Err(FaucetError::Sink(format!(
                        "file sink: '{}' is not a directory",
                        dir.display()
                    )));
                }
                faucet_core::path_guard::check(&ledger)?;
                refuse_linked_dir(&ledger)?;
                match std::fs::create_dir(&ledger) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(io_err("creating the fence's commit ledger", &ledger, e)),
                }
                refuse_linked_dir(&ledger)?;
                faucet_core::path_guard::check(&lock_path)?;
                let file = open_execution_fence(&lock_path)?;
                match file.try_lock() {
                    Ok(()) => {
                        let fence = ExecutionFence::from_locked_file(directory, file, lock_name)
                            .map_err(|e| {
                                io_err("identifying the execution fence", &lock_path, e)
                            })?;
                        fence.check_directory(&dir)?;
                        Ok(ExecutionFenceAttempt::Held(fence))
                    }
                    Err(std::fs::TryLockError::WouldBlock) => Ok(ExecutionFenceAttempt::Busy),
                    Err(std::fs::TryLockError::Error(e)) if lock_unsupported(&e) => {
                        if !flag.swap(true, std::sync::atomic::Ordering::Relaxed) {
                            tracing::warn!(
                                dir = %dir.display(),
                                error = %e,
                                "file sink: this filesystem does not support advisory locks; \
                                 writers of this output on this mount are coordinated by the \
                                 lease lock alone"
                            );
                        }
                        Ok(ExecutionFenceAttempt::Unsupported)
                    }
                    Err(std::fs::TryLockError::Error(e)) => {
                        Err(io_err("locking the output family", &lock_path, e))
                    }
                }
            })
            .await
        }
        #[cfg(not(unix))]
        Ok(ExecutionFenceAttempt::Unsupported)
    }

    fn scratch_path(&self, area: Area, name: &str) -> PathBuf {
        if area == Area::Swap && self.template.part_of(name).is_none() {
            return tmp_path(&self.path(area, name), TMP_SUFFIX);
        }
        tmp_path(&self.scratch.dir.join(name), TMP_SUFFIX)
    }

    async fn prepare(&self, area: Area) -> Result<(), FaucetError> {
        let dir = self.area(area).to_path_buf();
        let template = self.template.clone();
        let create = area == Area::Swap || self.create_dirs;
        let scratch = self.scratch.clone();
        let destination = self.dir.clone();
        self.fs(move || {
            faucet_core::path_guard::check(&dir)?;
            if area == Area::Swap {
                check_swap_directory(&dir)?;
            }
            if prepare_directory(&dir, create, sync_prepared_directory)? {
                remove_stale_scratch(&dir, &template);
            }
            scratch.make(&destination, &template)?;
            Ok(())
        })
        .await
    }

    async fn list(&self, area: Area) -> Result<Vec<String>, FaucetError> {
        let dir = self.area(area).to_path_buf();
        self.fs(move || {
            if area == Area::Swap {
                check_swap_directory(&dir)?;
            }
            let entries = match std::fs::read_dir(&dir) {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err("listing", &dir, e)),
            };
            let mut out = Vec::new();
            for entry in entries {
                let entry = entry.map_err(|e| io_err("listing", &dir, e))?;
                let is_file = entry
                    .file_type()
                    .map_err(|e| io_err("listing", &entry.path(), e))?
                    .is_file();
                match (is_file, entry.file_name().to_str()) {
                    (true, Some(name)) => out.push(name.to_owned()),
                    _ if area == Area::Swap => {
                        return Err(FaucetError::Sink(format!(
                            "file sink: invalid entry in overwrite swap area '{}'",
                            dir.display()
                        )));
                    }
                    _ => {}
                }
            }
            Ok(out)
        })
        .await
    }

    async fn exists(&self, area: Area, name: &str) -> Result<bool, FaucetError> {
        let path = self.path(area, name);
        self.fs(move || path.try_exists().map_err(|e| io_err("checking", &path, e)))
            .await
    }

    async fn fetch(&self, area: Area, name: &str, to: &Path) -> Result<(), FaucetError> {
        let from = self.path(area, name);
        let to = to.to_path_buf();
        self.fs(move || {
            std::fs::copy(&from, &to)
                .map(|_| ())
                .map_err(|e| io_err("copying", &from, e))
        })
        .await
    }

    async fn publish(&self, scratch: &Path, area: Area, name: &str) -> Result<(), FaucetError> {
        let dest = self.path(area, name);
        let scratch = scratch.to_path_buf();
        let swap = (area == Area::Swap).then(|| self.swap_dir().to_path_buf());
        self.fs(move || {
            if let Some(swap) = swap {
                check_swap_directory(&swap)?;
            }
            faucet_core::path_guard::check(&dest)?;
            rename_durably(&scratch, &dest, sync_directory)
        })
        .await
    }

    async fn delete(&self, area: Area, name: &str) -> Result<(), FaucetError> {
        let path = self.path(area, name);
        let swap = (area == Area::Swap).then(|| self.swap_dir().to_path_buf());
        self.fs(move || {
            if let Some(swap) = swap {
                check_swap_directory(&swap)?;
                return remove_swap_file(&path, &swap, sync_directory);
            }
            remove_durable_file(&path, sync_existing_ancestor)
        })
        .await
    }

    fn join_overwrite_run(&self, token: &str) -> Result<(), FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        let dir = self.dir.join(
            self.template
                .swap_run_dir_name_in(Some(token), self.legacy_names),
        );
        if self.run_swap.get_or_init(|| dir.clone()) != &dir {
            return Err(FaucetError::Config(
                "file sink: already joined another overwrite run".into(),
            ));
        }
        Ok(())
    }

    fn legacy_view(&self) -> Option<std::sync::Arc<dyn StorageBackend>> {
        if self.legacy_names
            || self.template.legacy_swap_dir_name() == self.template.swap_dir_name()
        {
            return None;
        }
        let mut view = self.clone();
        view.legacy_names = true;
        view.swap = self.dir.join(self.template.legacy_swap_dir_name());
        view.run_swap = std::sync::OnceLock::new();
        Some(std::sync::Arc::new(view))
    }

    async fn legacy_swap_areas(&self) -> Result<Vec<String>, FaucetError> {
        let legacy = self.template.legacy_swap_dir_name();
        if self.legacy_names || legacy == self.template.swap_dir_name() {
            return Ok(Vec::new());
        }
        let dir = self.dir.clone();
        self.fs(move || {
            let entries = match std::fs::read_dir(&dir) {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err("listing", &dir, e)),
            };
            let mut found: Vec<String> = entries
                .filter_map(Result::ok)
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| {
                    n.strip_prefix(&legacy)
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
                })
                .collect();
            found.sort();
            Ok(found)
        })
        .await
    }

    async fn swap_runs(&self) -> Result<Vec<String>, FaucetError> {
        let dir = self.dir.clone();
        let template = self.template.clone();
        let legacy = self.legacy_names;
        self.fs(move || {
            let entries = match std::fs::read_dir(&dir) {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err("listing", &dir, e)),
            };
            let mut runs = Vec::new();
            for entry in entries {
                let entry = entry.map_err(|e| io_err("listing", &dir, e))?;
                let name = entry.file_name();
                let Some(token) = name
                    .to_str()
                    .and_then(|name| template.swap_run_token_in(name, legacy))
                else {
                    continue;
                };
                if !entry
                    .file_type()
                    .map_err(|e| io_err("listing", &entry.path(), e))?
                    .is_dir()
                {
                    return Err(FaucetError::Sink(format!(
                        "file sink: invalid overwrite swap area '{}'",
                        entry.path().display()
                    )));
                }
                runs.push(token);
            }
            Ok(runs)
        })
        .await
    }

    async fn drop_swap_run(&self, run: Option<&str>) -> Result<(), FaucetError> {
        let dir = self.swap_run_dir(run)?;
        self.fs(move || {
            check_swap_directory(&dir)?;
            match std::fs::symlink_metadata(&dir) {
                Ok(meta) if meta.is_dir() => {
                    remove_durable_file(&dir.join(super::SWAP_MARKER), sync_existing_ancestor)?;
                }
                Ok(_) => {
                    return Err(io_err(
                        "removing an overwrite swap area",
                        &dir,
                        std::io::ErrorKind::NotADirectory.into(),
                    ));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err("reading an overwrite swap area", &dir, e)),
            }
            remove_swap_directory(&dir, sync_directory)
        })
        .await
    }

    async fn read_swap_run_marker(
        &self,
        run: Option<&str>,
        name: &str,
    ) -> Result<Option<String>, FaucetError> {
        let dir = self.swap_run_dir(run)?;
        let path = dir.join(name);
        self.fs(move || {
            check_swap_directory(&dir)?;
            read_recovery_text(&dir, &path, "reading the overwrite marker")
        })
        .await
    }

    async fn list_swap_run(&self, run: Option<&str>) -> Result<Vec<String>, FaucetError> {
        let view = Self {
            run_swap: std::sync::OnceLock::from(self.swap_run_dir(run)?),
            ..self.clone()
        };
        view.list(Area::Swap).await
    }

    async fn promote_from_swap_run(
        &self,
        run: Option<&str>,
        name: &str,
    ) -> Result<(), FaucetError> {
        let dir = self.swap_run_dir(run)?;
        let from = dir.join(name);
        let dest = self.path(Area::Destination, name);
        self.fs(move || {
            check_swap_directory(&dir)?;
            faucet_core::path_guard::check(&dest)?;
            rename_durably(&from, &dest, sync_directory)
        })
        .await
    }

    async fn create_side_file(&self, name: &str, text: &str) -> Result<SideCreate, FaucetError> {
        check_side_file_name(name, "creating")?;
        let dir = self.side_dir();
        let text = text.to_owned();
        let path = dir.join(name);
        self.fs(move || {
            faucet_core::path_guard::check(&dir)?;
            refuse_linked_dir(&dir)?;
            prepare_directory(&dir, true, sync_prepared_directory)?;
            faucet_core::path_guard::check(&path)?;
            create_durable_side_file(&path, &text, sync_directory)
        })
        .await
    }

    fn can_confirm_side_create_error(&self) -> bool {
        false
    }

    async fn read_side_file(&self, name: &str) -> Result<Option<String>, FaucetError> {
        let path = self.side_dir().join(name);
        self.fs(move || match std::fs::read_to_string(&path) {
            Ok(text) => Ok(Some(text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err("reading", &path, e)),
        })
        .await
    }

    async fn write_side_file(&self, name: &str, text: &str) -> Result<(), FaucetError> {
        check_side_file_name(name, "writing")?;
        let dir = self.side_dir();
        let text = text.to_string();
        let name = name.to_string();
        self.fs(move || {
            faucet_core::path_guard::check(&dir)?;
            refuse_linked_dir(&dir)?;
            prepare_directory(&dir, true, sync_prepared_directory)?;
            let path = dir.join(&name);
            let tmp = dir.join(format!(
                ".{name}.{}.tmp",
                &uuid::Uuid::new_v4().simple().to_string()[..12]
            ));
            faucet_core::path_guard::check(&tmp)?;
            faucet_core::path_guard::check(&path)?;
            write_fresh(&tmp, text.as_bytes()).map_err(|e| io_err("writing", &tmp, e))?;
            let result = rename_durably(&tmp, &path, sync_directory);
            if result.is_err() {
                let _ = std::fs::remove_file(&tmp);
            }
            result
        })
        .await
    }

    async fn delete_side_file(&self, name: &str) -> Result<(), FaucetError> {
        check_side_file_name(name, "removing")?;
        let dir = self.side_dir();
        let path = dir.join(name);
        self.fs(move || {
            refuse_linked_dir(&dir)?;
            remove_durable_file(&path, sync_existing_ancestor)
        })
        .await
    }

    async fn list_side_files(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let dir = self.side_dir();
        let prefix = prefix.to_string();
        self.fs(move || {
            let entries = match std::fs::read_dir(&dir) {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(io_err("listing", &dir, e)),
            };
            let mut names = Vec::new();
            for entry in entries {
                let entry = entry.map_err(|e| io_err("listing", &dir, e))?;
                let name = entry.file_name();
                if let Some(name) = name.to_str()
                    && name.starts_with(&prefix)
                    && !name.starts_with('.')
                {
                    names.push(name.to_owned());
                }
            }
            Ok(names)
        })
        .await
    }

    async fn read_commit_record(&self) -> Result<Option<String>, FaucetError> {
        let dir = self.side_dir();
        let path = dir.join(super::layout::COMMIT_LEDGER_FILE);
        self.fs(move || read_durable_commit_record(&dir, &path, sync_directory))
            .await
    }

    async fn write_commit_record(&self, text: &str) -> Result<(), FaucetError> {
        self.write_side_file(super::layout::COMMIT_LEDGER_FILE, text)
            .await
    }

    async fn sync_destination(&self) -> Result<(), FaucetError> {
        let dir = self.dir.clone();
        self.fs(move || {
            sync_existing_ancestor(&dir)
                .map_err(|e| io_err("syncing destination directory", &dir, e))
        })
        .await
    }

    async fn promote(&self, name: &str) -> Result<(), FaucetError> {
        let dir = self.swap_dir().to_path_buf();
        let from = dir.join(name);
        let dest = self.path(Area::Destination, name);
        self.fs(move || {
            check_swap_directory(&dir)?;
            faucet_core::path_guard::check(&dest)?;
            rename_durably(&from, &dest, sync_directory)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn promotion_returns_barrier_errors_and_cannot_retry_from_visible_destination() {
        for fail_source_sync in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let swap = dir.path().join("swap");
            let from = swap.join("file");
            let to = dir.path().join("file");
            std::fs::create_dir(&swap).unwrap();
            std::fs::write(&from, b"intended").unwrap();
            std::fs::write(&to, b"prior").unwrap();
            let mut called = Vec::new();
            let result = rename_durably(&from, &to, |path| {
                called.push(path.to_path_buf());
                if (path == swap) == fail_source_sync {
                    return Err(std::io::Error::other("injected sync failure"));
                }
                Ok(())
            });
            let err = result.unwrap_err();
            assert!(rename_outcome_uncertain(&err));
            assert!(err.to_string().contains("after rename"), "{err}");
            assert_eq!(called[0], dir.path());
            if fail_source_sync {
                assert_eq!(called, [dir.path().to_path_buf(), swap]);
            } else {
                assert_eq!(called.len(), 1);
            }
            assert_eq!(std::fs::read(&to).unwrap(), b"intended");
            assert!(!from.exists());
            // A retry from the visible destination finds the source gone: an
            // error here; the writer decides from its own record whether the
            // file was moved.
            let err = rename_durably(&from, &to, |_| panic!("no rename")).unwrap_err();
            assert!(!rename_outcome_uncertain(&err));
        }
    }

    #[test]
    fn destination_delete_retries_the_barrier_when_the_file_is_already_gone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stale");
        std::fs::write(&path, b"stale").unwrap();
        let err = remove_durable_file(&path, |parent| {
            assert_eq!(parent, dir.path());
            Err(std::io::Error::other("injected sync failure"))
        })
        .unwrap_err();
        assert!(err.to_string().contains("injected sync failure"));
        assert!(!path.exists());
        let mut retried = false;
        remove_durable_file(&path, |parent| {
            assert_eq!(parent, dir.path());
            retried = true;
            Ok(())
        })
        .unwrap();
        assert!(retried);
    }

    #[test]
    fn swap_deletion_retries_the_barrier_after_the_unlink_is_visible() {
        for keep_swap in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let swap = dir.path().join("swap");
            std::fs::create_dir(&swap).unwrap();
            let path = swap.join("part");
            std::fs::write(&path, b"staged").unwrap();
            if keep_swap {
                std::fs::write(swap.join("other"), b"keep").unwrap();
            }
            let expected = if keep_swap {
                swap.as_path()
            } else {
                dir.path()
            };
            let result = remove_swap_file(&path, &swap, |parent| {
                assert_eq!(parent, expected);
                Err(std::io::Error::other("injected sync failure"))
            });
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("injected sync failure")
            );
            assert!(!path.exists());
            assert_eq!(swap.exists(), keep_swap);
            let mut retried = false;
            remove_swap_file(&path, &swap, |parent| {
                assert_eq!(parent, expected);
                retried = true;
                Ok(())
            })
            .unwrap();
            assert!(retried);
        }
    }

    #[test]
    fn visible_side_file_does_not_resolve_a_failed_create_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("side");
        let err = create_durable_side_file(&path, "owner=first", |_| {
            Err(std::io::Error::other("injected sync failure"))
        })
        .unwrap_err();
        assert!(err.to_string().contains("injected sync failure"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "owner=first");
        assert!(!backend(dir.path(), true).can_confirm_side_create_error());
        assert!(matches!(
            create_durable_side_file(&path, "owner=second", |_| panic!("no create")).unwrap(),
            SideCreate::Exists
        ));
    }

    #[test]
    fn visible_ledger_requires_successful_directory_barriers_on_read() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = dir.path().join("ledger");
        std::fs::create_dir(&ledger).unwrap();
        let path = ledger.join("last");
        assert_eq!(
            read_durable_commit_record(&ledger, &path, |_| panic!("no ledger")).unwrap(),
            None
        );
        write_fresh(&path, b"2").unwrap();
        let err = read_durable_commit_record(&ledger, &path, |directory| {
            if directory == dir.path() {
                Err(std::io::Error::other("injected sync failure"))
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert!(err.to_string().contains("injected sync failure"));
        let mut synced = Vec::new();
        let record = read_durable_commit_record(&ledger, &path, |directory| {
            synced.push(directory.to_path_buf());
            Ok(())
        })
        .unwrap();
        assert_eq!(synced, [ledger, dir.path().to_path_buf()]);
        assert_eq!(record.as_deref(), Some("2"));
    }

    #[test]
    fn dropped_swap_area_retries_the_surviving_parent_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let swap = dir.path().join("swap");
        std::fs::create_dir(&swap).unwrap();
        std::fs::write(swap.join("part"), b"staged").unwrap();
        let err = remove_swap_directory(&swap, |parent| {
            assert_eq!(parent, dir.path());
            Err(std::io::Error::other("injected sync failure"))
        })
        .unwrap_err();
        assert!(err.to_string().contains("injected sync failure"));
        assert!(!swap.exists());
        let mut retried = false;
        remove_swap_directory(&swap, |parent| {
            assert_eq!(parent, dir.path());
            retried = true;
            Ok(())
        })
        .unwrap();
        assert!(retried);
    }

    #[tokio::test]
    async fn legacy_swap_areas_are_listed_only_for_a_changed_tag() {
        let dir = tempfile::tempdir().unwrap();
        // A safe template keeps its tag: nothing is ever "legacy".
        std::fs::create_dir(dir.path().join(template().legacy_swap_dir_name())).unwrap();
        assert!(
            backend(dir.path(), false)
                .legacy_swap_areas()
                .await
                .unwrap()
                .is_empty()
        );
        // An unsafe character adds a digest, so the old lossy name is reported.
        let odd = NameTemplate {
            name: "x y-{part}.jsonl".into(),
        };
        let old = odd.legacy_swap_dir_name();
        assert_ne!(old, odd.swap_dir_name());
        std::fs::create_dir(dir.path().join(&old)).unwrap();
        std::fs::create_dir(dir.path().join(format!("{old}.run-67000000abcdef"))).unwrap();
        std::fs::create_dir(dir.path().join(format!("{old}x"))).unwrap();
        let b = LocalBackend::new(&dir.path().to_string_lossy(), &odd, false);
        assert_eq!(
            b.legacy_swap_areas().await.unwrap(),
            vec![old.clone(), format!("{old}.run-67000000abcdef")]
        );
        let empty = LocalBackend::new(&dir.path().join("none").to_string_lossy(), &odd, false);
        assert!(empty.legacy_swap_areas().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn overwrite_runs_join_once_and_surface_listing_and_removal_errors() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path(), true);
        let a = faucet_core::idempotency::new_overwrite_run_token();
        let other = faucet_core::idempotency::new_overwrite_run_token();
        b.join_overwrite_run(&a).unwrap();
        b.join_overwrite_run(&a).unwrap();
        let e = b.join_overwrite_run(&other).unwrap_err();
        assert!(e.to_string().contains("already joined"), "{e}");
        // A missing output directory has no swap runs.
        let missing = backend(&dir.path().join("nope"), false);
        assert!(missing.swap_runs().await.unwrap().is_empty());
        // A file where the directory should be fails the listing.
        std::fs::write(dir.path().join("f"), b"").unwrap();
        let file = backend(&dir.path().join("f"), false);
        let e = file.swap_runs().await.unwrap_err();
        assert!(e.to_string().contains("listing"), "{e}");
        // A file where a swap area should be fails its removal.
        let area = dir.path().join(template().swap_run_dir_name(Some(&a)));
        std::fs::write(&area, b"").unwrap();
        let e = b.drop_swap_run(Some(&a)).await.unwrap_err();
        assert!(e.to_string().contains("overwrite swap area"), "{e}");
    }
    use super::*;

    fn template() -> NameTemplate {
        NameTemplate {
            name: "f-{part}".into(),
        }
    }

    fn backend(dir: &Path, create: bool) -> LocalBackend {
        LocalBackend::new(&dir.to_string_lossy(), &template(), create)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_same_family_aliases_share_the_fence() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("shared");
        std::fs::create_dir(&dir).unwrap();
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&dir, &alias).unwrap();
        let first = backend(&dir, false);
        let second = backend(&alias, false);
        let colliding = LocalBackend::new(
            &dir.to_string_lossy(),
            &NameTemplate {
                name: "f-_part_".into(),
            },
            false,
        );

        let ExecutionFenceAttempt::Held(fence) = first.try_execution_fence().await.unwrap() else {
            panic!("the first family lock should be available");
        };
        assert!(matches!(
            second.try_execution_fence().await.unwrap(),
            ExecutionFenceAttempt::Busy
        ));
        // A literal `f-_part_` is a different output from `f-{part}`: its swap
        // area carries a digest now, so it no longer shares the fence (FILES-L9;
        // the aliasing this used to assert was the defect).
        assert!(matches!(
            colliding.try_execution_fence().await.unwrap(),
            ExecutionFenceAttempt::Held(_)
        ));
        fence
            .scope(fence.scope(second.write_side_file("ledger", "held")))
            .await
            .unwrap();
        assert_eq!(
            second.read_side_file("ledger").await.unwrap().as_deref(),
            Some("held")
        );
        drop(fence);
        assert!(matches!(
            second.try_execution_fence().await.unwrap(),
            ExecutionFenceAttempt::Held(_)
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_distinct_families_publish_while_both_writers_are_live() {
        use super::super::{FileWriter, WriteSettings};
        use faucet_core::{Compression, FileFormat, io::CallContext, json};
        use std::{sync::Arc, time::Duration};

        let dir = tempfile::tempdir().unwrap();
        let writer = |name: &str| {
            let template = NameTemplate { name: name.into() };
            let backend = LocalBackend::new(&dir.path().to_string_lossy(), &template, false);
            let writer = FileWriter::new(
                WriteSettings::new(FileFormat::JsonLines, Compression::None),
                template,
                Arc::new(backend),
            )
            .unwrap();
            writer.set_call_context(
                CallContext::new()
                    .with_deadline(tokio::time::Instant::now() + Duration::from_secs(5)),
            );
            writer
        };
        let left = writer("left.jsonl");
        let right = writer("right.jsonl");
        left.write_rows(&[json!({"row": 1})]).await.unwrap();
        left.flush().await.unwrap();
        right.write_rows(&[json!({"row": 2})]).await.unwrap();
        right.flush().await.unwrap();
        left.write_rows(&[json!({"row": 3})]).await.unwrap();
        right.write_rows(&[json!({"row": 4})]).await.unwrap();
        left.flush().await.unwrap();
        right.flush().await.unwrap();
        left.complete().await.unwrap();
        right.complete().await.unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("left.jsonl")).unwrap(),
            b"{\"row\":1}\n{\"row\":3}\n"
        );
        assert_eq!(
            std::fs::read(dir.path().join("right.jsonl")).unwrap(),
            b"{\"row\":2}\n{\"row\":4}\n"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_swap_and_side_file_cleanup_cannot_replace_the_fence() {
        let dir = tempfile::tempdir().unwrap();
        let owner = backend(dir.path(), false);
        let conflicting = LocalBackend::new(
            &dir.path().to_string_lossy(),
            &NameTemplate {
                name: format!("{}{}", template().name, COMMIT_LEDGER_SUFFIX),
            },
            false,
        );
        let ExecutionFenceAttempt::Held(fence) = owner.try_execution_fence().await.unwrap() else {
            panic!("the family lock should be available");
        };
        assert_eq!(conflicting.swap_dir(), owner.side_dir());
        assert!(conflicting.prepare(Area::Swap).await.is_err());
        assert!(
            conflicting
                .delete(Area::Swap, EXECUTION_FENCE_FILE)
                .await
                .is_err()
        );
        assert!(
            conflicting
                .promote_from_swap_run(None, EXECUTION_FENCE_FILE)
                .await
                .is_err()
        );
        let error = conflicting.drop_swap_run(None).await.unwrap_err();
        assert!(
            error.to_string().contains("conflicts with a commit ledger"),
            "{error}"
        );
        assert!(
            owner
                .create_side_file(EXECUTION_FENCE_FILE, "other")
                .await
                .is_err()
        );
        assert!(
            owner
                .write_side_file(EXECUTION_FENCE_FILE, "other")
                .await
                .is_err()
        );
        assert!(owner.delete_side_file(EXECUTION_FENCE_FILE).await.is_err());
        assert!(owner.list_side_files("").await.unwrap().is_empty());
        fence.check_directory(dir.path()).unwrap();

        drop(fence);
        assert!(matches!(
            owner.try_execution_fence().await.unwrap(),
            ExecutionFenceAttempt::Held(_)
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_rebound_fence_file_is_refused_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let local = backend(dir.path(), false);
        let ExecutionFenceAttempt::Held(fence) = local.try_execution_fence().await.unwrap() else {
            panic!("the family lock should be available");
        };
        let lock_path = local.side_dir().join(EXECUTION_FENCE_FILE);
        std::fs::rename(&lock_path, local.side_dir().join("previous")).unwrap();
        std::fs::File::create_new(lock_path).unwrap();
        let output = dir.path().join("untouched");
        std::fs::write(&output, b"keep").unwrap();

        let error = fence
            .scope(local.delete(Area::Destination, "untouched"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("execution fence"), "{error}");
        assert_eq!(std::fs::read(output).unwrap(), b"keep");
        assert!(fence.check_directory(dir.path()).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_dispatched_rename_keeps_the_fence_after_cancellation() {
        use faucet_core::io::CallContext;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let first = backend(dir.path(), false);
        let second = backend(dir.path(), false);
        let from = dir.path().join("first");
        let destination = dir.path().join("final");
        let live = destination.clone();
        std::fs::write(&from, b"first").unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (resume, suspended) = std::sync::mpsc::channel();
        let ExecutionFenceAttempt::Held(fence) = first.try_execution_fence().await.unwrap() else {
            panic!("the first family lock should be available");
        };
        let task = tokio::spawn(async move {
            fence
                .scope(first.fs(move || {
                    entered.send(()).unwrap();
                    suspended.recv().unwrap();
                    std::fs::rename(from, live).map_err(|e| FaucetError::Sink(e.to_string()))
                }))
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        let ctx = CallContext::new();
        let refused = ExecutionFence::acquire(
            &second,
            "final",
            Duration::from_millis(50),
            Duration::from_millis(5),
            &ctx,
        )
        .await;
        assert!(
            matches!(refused, Err(FaucetError::Timeout { .. })),
            "{refused:?}"
        );
        assert!(!destination.exists());

        resume.send(()).unwrap();
        let next = ExecutionFence::acquire(
            &second,
            "final",
            Duration::from_secs(5),
            Duration::from_millis(5),
            &ctx,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"first");
        let next_file = dir.path().join("second");
        std::fs::write(&next_file, b"second").unwrap();
        next.scope(second.publish(&next_file, Area::Destination, "final"))
            .await
            .unwrap();
        assert_eq!(std::fs::read(&destination).unwrap(), b"second");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_rebound_directory_is_refused_before_mutation() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("shared");
        let previous = root.path().join("previous");
        std::fs::create_dir(&dir).unwrap();
        let local = backend(&dir, false);
        let ExecutionFenceAttempt::Held(fence) = local.try_execution_fence().await.unwrap() else {
            panic!("the first family lock should be available");
        };
        std::fs::rename(&dir, &previous).unwrap();
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("untouched"), b"replacement").unwrap();

        let error = fence
            .scope(local.delete(Area::Destination, "untouched"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("has changed"), "{error}");
        assert_eq!(
            std::fs::read(dir.join("untouched")).unwrap(),
            b"replacement"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn r372_acquisition_honors_cancellation_and_create_dirs() {
        use faucet_core::{CancellationToken, io::CallContext};
        use std::time::Duration;

        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("missing");
        let no_create = backend(&dir, false);
        assert!(no_create.try_execution_fence().await.is_err());
        assert!(!dir.exists());

        let local = backend(&dir, true);
        let ExecutionFenceAttempt::Held(_fence) = local.try_execution_fence().await.unwrap() else {
            panic!("the new directory should be lockable");
        };
        let cancel = CancellationToken::new();
        cancel.cancel();
        let result = ExecutionFence::acquire(
            &local,
            "final",
            Duration::from_secs(5),
            Duration::from_millis(5),
            &CallContext::new().with_cancel(cancel),
        )
        .await;
        assert!(
            matches!(result, Err(FaucetError::Cancelled { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn side_file_failures_name_what_failed() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path(), true);
        assert!(b.scratch_dir().starts_with(dir.path()));
        let side = dir.path().join(template().commit_ledger_dir_name());
        let e = b.create_side_file("missing/x", "t").await.unwrap_err();
        assert!(e.to_string().contains("creating"), "{e}");
        std::fs::create_dir_all(side.join("taken").join("inner")).unwrap();
        let e = b.write_side_file("taken", "t").await.unwrap_err();
        assert!(e.to_string().contains("renaming into place"), "{e}");
        let e = b.read_side_file("taken").await.unwrap_err();
        assert!(e.to_string().contains("reading"), "{e}");
        let e = b.delete_side_file("taken").await.unwrap_err();
        assert!(e.to_string().contains("removing"), "{e}");
        b.delete_side_file("absent").await.unwrap();
        std::fs::remove_dir_all(&side).unwrap();
        std::fs::write(&side, b"").unwrap();
        let e = b.list_side_files("lock-").await.unwrap_err();
        assert!(e.to_string().contains("listing"), "{e}");
    }

    #[tokio::test]
    async fn lists_files_only_and_tolerates_a_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path(), false);
        assert!(b.list(Area::Swap).await.unwrap().is_empty());
        std::fs::write(dir.path().join("a"), b"").unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        assert_eq!(b.list(Area::Destination).await.unwrap(), vec!["a"]);
        let file = backend(&dir.path().join("a"), false);
        let e = file.list(Area::Destination).await.unwrap_err();
        assert!(e.to_string().contains("listing"), "{e}");
        assert!(b.exists(Area::Destination, "a").await.unwrap());
        assert_eq!(
            b.local_path(Area::Destination, "a"),
            Some(dir.path().join("a"))
        );
        assert!(b.describe(Area::Swap, "x").contains(".faucet-overwrite-"));
        assert_eq!(
            LocalBackend::new("", &template(), true).dir(),
            Path::new(".")
        );
    }

    #[tokio::test]
    async fn prepare_respects_create_dirs_and_clears_only_our_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("m");
        let strict = backend(&missing, false);
        let e = strict.prepare(Area::Destination).await.unwrap_err();
        assert!(e.to_string().contains("create_dirs"), "{e}");
        assert!(!missing.exists());
        strict.prepare(Area::Swap).await.unwrap();
        assert!(strict.swap_dir().is_dir());
        strict.prepare(Area::Destination).await.unwrap();
        let lax = backend(&dir.path().join("n"), true);
        lax.prepare(Area::Destination).await.unwrap();
        for n in [
            "f-00001.faucet-tmp",
            "f-00002.faucet-tmp-old",
            "g.faucet-tmp",
        ] {
            std::fs::write(dir.path().join("n").join(n), b"").unwrap();
        }
        lax.prepare(Area::Destination).await.unwrap();
        let mut left = lax.list(Area::Destination).await.unwrap();
        left.sort();
        assert_eq!(left, ["g.faucet-tmp"]);
    }

    #[cfg(unix)]
    #[test]
    fn prepare_retries_the_barrier_for_existing_directories() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let parent = root.join("parent");
        let dir = parent.join("out");
        let mut synced = Vec::new();
        let error = prepare_directory(&dir, true, |dir| {
            sync_prepared_ancestors(dir, |path| {
                synced.push(path.to_path_buf());
                if path == parent.as_path() {
                    return Err(std::io::Error::other("directory sync failed"));
                }
                Ok(())
            })
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("directory sync failed"),
            "{error}"
        );
        assert!(matches!(error, FaucetError::Sink(_)));
        assert!(dir.is_dir());
        assert_eq!(synced, [dir.clone(), parent.clone()]);

        synced.clear();
        let existed = prepare_directory(&dir, true, |dir| {
            sync_prepared_ancestors(dir, |path| {
                synced.push(path.to_path_buf());
                Ok(())
            })
        })
        .unwrap();
        assert!(existed);
        assert_eq!(
            synced,
            dir.ancestors().map(Path::to_path_buf).collect::<Vec<_>>()
        );
    }

    #[cfg(unix)]
    #[test]
    fn prepare_tolerates_unreadable_distant_ancestors_only() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let dir = root.join("a").join("out");
        std::fs::create_dir_all(&dir).unwrap();
        // Everything above the directory and its parent refuses to open.
        sync_prepared_ancestors(&dir, |path| {
            if path == dir.as_path() || path == dir.parent().unwrap() {
                Ok(())
            } else {
                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
            }
        })
        .unwrap();
        // The parent itself failing is still an error.
        let error = sync_prepared_ancestors(&dir, |path| {
            if path == dir.parent().unwrap() {
                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
            } else {
                Ok(())
            }
        })
        .unwrap_err();
        assert!(matches!(error, FaucetError::Sink(_)), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn prepare_follows_the_filesystem_through_a_link_and_parent() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let aliases = root.join("aliases");
        let target = root.join("physical").join("target");
        std::fs::create_dir(&aliases).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, aliases.join("link")).unwrap();
        let dir = aliases.join("link").join("..").join("out");
        let mut synced = Vec::new();
        prepare_directory(&dir, true, |dir| {
            sync_prepared_ancestors(dir, |path| {
                synced.push(path.to_path_buf());
                Ok(())
            })
        })
        .unwrap();
        let out = root.join("physical").join("out");
        assert!(out.is_dir());
        assert!(!aliases.join("out").exists());
        assert_eq!(synced.first(), Some(&out));
        assert!(synced.contains(&target));
        assert!(synced.contains(&aliases));
    }

    #[tokio::test]
    async fn publish_fetch_delete_and_promote() {
        let dir = tempfile::tempdir().unwrap();
        let b = backend(dir.path(), true);
        b.prepare(Area::Destination).await.unwrap();
        let scratch = b.scratch_path(Area::Destination, "f");
        assert!(scratch.ends_with("f.faucet-tmp"));
        std::fs::write(&scratch, b"one").unwrap();
        b.publish(&scratch, Area::Destination, "f").await.unwrap();
        let copy = dir.path().join("copy");
        b.fetch(Area::Destination, "f", &copy).await.unwrap();
        assert_eq!(std::fs::read(&copy).unwrap(), b"one");
        assert!(b.fetch(Area::Destination, "nope", &copy).await.is_err());
        let gone = b.scratch_path(Area::Destination, "gone");
        assert!(b.publish(&gone, Area::Destination, "gone").await.is_err());
        b.delete(Area::Destination, "f").await.unwrap();
        b.delete(Area::Destination, "f").await.unwrap();

        b.prepare(Area::Swap).await.unwrap();
        std::fs::write(b.swap_dir().join("g"), b"two").unwrap();
        std::fs::write(b.swap_dir().join("h"), b"three").unwrap();
        b.promote("g").await.unwrap();
        assert!(b.promote("g").await.is_err());
        assert_eq!(std::fs::read(dir.path().join("g")).unwrap(), b"two");
        b.delete(Area::Swap, "h").await.unwrap();
        assert!(!b.swap_dir().exists(), "the empty swap area is removed");
        assert!(!b.exists(Area::Swap, "h").await.unwrap());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_planted_symlink_at_the_ledger_is_not_followed() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, b"keep").unwrap();
        let b = backend(&dir.path().join("out"), true);
        let ledger = dir
            .path()
            .join("out")
            .join(template().commit_ledger_dir_name());
        std::fs::create_dir_all(&ledger).unwrap();
        std::fs::write(ledger.join(super::super::layout::COMMIT_LEDGER_FILE), b"0").unwrap();
        let tmp = ledger.join(format!("{}.tmp", super::super::layout::COMMIT_LEDGER_FILE));
        std::os::unix::fs::symlink(&victim, &tmp).unwrap();
        b.write_commit_record("7").await.unwrap();
        assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
        assert_eq!(b.read_commit_record().await.unwrap().as_deref(), Some("7"));
        assert!(
            std::fs::symlink_metadata(&tmp).is_ok(),
            "the ledger is written through a private temporary name, never the planted one"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn side_files_replace_links_and_linked_swap_areas_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, b"keep").unwrap();
        let marker = dir.path().join("marker.faucet-tmp");
        std::os::unix::fs::symlink(&victim, &marker).unwrap();
        write_fresh(&marker, b"m").unwrap();
        assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
        assert_eq!(std::fs::read(&marker).unwrap(), b"m");
        write_fresh(&marker, b"n").unwrap();
        assert_eq!(std::fs::read(&marker).unwrap(), b"n");
        assert!(write_fresh(&dir.path().join("no/such"), b"x").is_err());
        let as_dir = dir.path().join("d");
        std::fs::create_dir_all(as_dir.join("x")).unwrap();
        assert!(write_fresh(&as_dir, b"x").is_err());

        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        let b = backend(&out, true);
        std::os::unix::fs::symlink(dir.path(), b.swap_dir()).unwrap();
        let e = b.prepare(Area::Swap).await.unwrap_err();
        assert!(e.to_string().contains("is a link"), "{e}");
        b.prepare(Area::Destination).await.unwrap();

        let other = dir.path().join("other");
        std::fs::create_dir(&other).unwrap();
        let ledger = other.join(template().commit_ledger_dir_name());
        std::os::unix::fs::symlink(dir.path(), &ledger).unwrap();
        let e = backend(&other, true)
            .write_commit_record("1")
            .await
            .unwrap_err();
        assert!(e.to_string().contains("is a link"), "{e}");
    }

    #[tokio::test]
    async fn deleting_a_directory_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("d")).unwrap();
        let b = backend(dir.path(), false);
        let e = b.delete(Area::Destination, "d").await.unwrap_err();
        assert!(e.to_string().contains("removing earlier output"), "{e}");
        assert!(dir.path().join("d").is_dir());
        assert_eq!(parent(Path::new("no-directory-part")), Path::new(""));
        assert!(sync_directory(Path::new("")).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn only_an_unsupported_error_means_advisory_locks_are_not_implemented() {
        assert!(lock_unsupported(&std::io::Error::from(
            std::io::ErrorKind::Unsupported
        )));
        assert!(!lock_unsupported(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!lock_unsupported(&std::io::Error::from(
            std::io::ErrorKind::WouldBlock
        )));
    }
}
