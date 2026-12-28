//! The local-filesystem backend: scratch files beside the destination,
//! fsync, and an atomic rename into place. File-system calls run on Tokio's
//! blocking pool, so a hung disk never blocks an async worker and dropping
//! the caller's future stops waiting on it.

use super::backend::{Area, SideCreate, StorageBackend};
use super::layout::{NameTemplate, TMP_SUFFIX, io_err, tmp_path};
#[cfg(unix)]
use super::lock::ExecutionFence;
use super::lock::ExecutionFenceAttempt;
use faucet_core::FaucetError;
use std::path::{Path, PathBuf};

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
        }
    }

    /// The directory this writer builds destination files in before they
    /// are renamed into place (`<dir>/.faucet-overwrite-<tag>.scratch-<id>/`).
    pub fn scratch_dir(&self) -> &Path {
        &self.scratch.dir
    }

    fn side_dir(&self) -> PathBuf {
        self.dir.join(self.template.commit_ledger_dir_name())
    }

    /// The destination directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The overwrite swap directory (the joined run's own, once joined).
    pub fn swap_dir(&self) -> &Path {
        self.run_swap.get().unwrap_or(&self.swap)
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
            return fs(move || {
                fence.check_directory(&dir)?;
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

/// Fsync `dir`, so a rename or delete in it survives a crash. Best effort; a
/// no-op off Unix.
fn sync_directory(dir: &Path) {
    #[cfg(unix)]
    if let Ok(d) = std::fs::File::open(if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }) {
        let _ = d.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

/// Fsync the directory holding `path`.
fn sync_parent(path: &Path) {
    if let Some(dir) = path.parent() {
        sync_directory(dir);
    }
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
    // Resolve each prefix because a symlink or `..` can leave the final directory's ancestry.
    for prefix in absolute.ancestors() {
        let resolved = prefix
            .canonicalize()
            .map_err(|e| io_err("resolving directory for preparation", prefix, e))?;
        for parent in resolved.ancestors() {
            if !synced.insert(parent.to_path_buf()) {
                break;
            }
            sync(parent).map_err(|e| io_err("syncing directory for preparation", parent, e))?;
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

    async fn try_execution_fence(&self) -> Result<ExecutionFenceAttempt, FaucetError> {
        #[cfg(unix)]
        {
            let dir = self.dir.clone();
            let create_dirs = self.create_dirs;
            fs(move || {
                faucet_core::path_guard::check(&dir)?;
                let file = match std::fs::File::open(&dir) {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound && create_dirs => {
                        std::fs::create_dir_all(&dir)
                            .map_err(|e| io_err("creating the fenced directory", &dir, e))?;
                        std::fs::File::open(&dir)
                    }
                    other => other,
                }
                .map_err(|e| io_err("opening the directory for locking", &dir, e))?;
                if !file
                    .metadata()
                    .map_err(|e| io_err("checking the directory for locking", &dir, e))?
                    .is_dir()
                {
                    return Err(FaucetError::Sink(format!(
                        "file sink: '{}' is not a directory",
                        dir.display()
                    )));
                }
                match file.try_lock() {
                    Ok(()) => {
                        let fence = ExecutionFence::from_locked_directory(file)
                            .map_err(|e| io_err("identifying the fenced directory", &dir, e))?;
                        fence.check_directory(&dir)?;
                        Ok(ExecutionFenceAttempt::Held(fence))
                    }
                    Err(std::fs::TryLockError::WouldBlock) => Ok(ExecutionFenceAttempt::Busy),
                    Err(std::fs::TryLockError::Error(e)) => {
                        Err(io_err("locking the destination directory", &dir, e))
                    }
                }
            })
            .await
        }
        #[cfg(not(unix))]
        Err(FaucetError::Sink(
            "file sink: local execution fencing is unsupported on this platform".into(),
        ))
    }

    fn scratch_path(&self, area: Area, name: &str) -> PathBuf {
        match area {
            Area::Destination => tmp_path(&self.scratch.dir.join(name), TMP_SUFFIX),
            Area::Swap => tmp_path(&self.path(area, name), TMP_SUFFIX),
        }
    }

    async fn prepare(&self, area: Area) -> Result<(), FaucetError> {
        let dir = self.area(area).to_path_buf();
        let template = self.template.clone();
        let create = area == Area::Swap || self.create_dirs;
        let scratch = (area == Area::Destination).then(|| self.scratch.clone());
        self.fs(move || {
            faucet_core::path_guard::check(&dir)?;
            if area == Area::Swap {
                refuse_linked_dir(&dir)?;
            }
            if prepare_directory(&dir, create, sync_prepared_directory)? {
                remove_stale_scratch(&dir, &template);
            }
            if let Some(scratch) = scratch {
                scratch.make(&dir, &template)?;
            }
            Ok(())
        })
        .await
    }

    async fn list(&self, area: Area) -> Result<Vec<String>, FaucetError> {
        let dir = self.area(area).to_path_buf();
        self.fs(move || {
            if area == Area::Swap {
                refuse_linked_dir(&dir)?;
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
        self.fs(move || {
            faucet_core::path_guard::check(&dest)?;
            std::fs::File::open(&scratch)
                .and_then(|f| f.sync_all())
                .map_err(|e| io_err("syncing", &scratch, e))?;
            std::fs::rename(&scratch, &dest)
                .map_err(|e| io_err("renaming into place", &dest, e))?;
            sync_parent(&dest);
            Ok(())
        })
        .await
    }

    async fn delete(&self, area: Area, name: &str) -> Result<(), FaucetError> {
        let path = self.path(area, name);
        let swap = (area == Area::Swap).then(|| self.swap_dir().to_path_buf());
        self.fs(move || {
            match std::fs::remove_file(&path) {
                Ok(()) => sync_parent(&path),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err("removing earlier output", &path, e)),
            }
            if let Some(dir) = swap
                && std::fs::remove_dir(&dir).is_ok()
            {
                sync_parent(&dir);
            }
            Ok(())
        })
        .await
    }

    fn join_overwrite_run(&self, token: &str) -> Result<(), FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        let dir = self.dir.join(self.template.swap_run_dir_name(Some(token)));
        if self.run_swap.get_or_init(|| dir.clone()) != &dir {
            return Err(FaucetError::Config(
                "file sink: already joined another overwrite run".into(),
            ));
        }
        Ok(())
    }

    async fn swap_runs(&self) -> Result<Vec<String>, FaucetError> {
        let dir = self.dir.clone();
        let template = self.template.clone();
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
                let Some(token) = name.to_str().and_then(|name| template.swap_run_token(name))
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
        let dir = self.dir.join(self.template.swap_run_dir_name(run));
        self.fs(move || match std::fs::remove_dir_all(&dir) {
            Ok(()) => {
                sync_parent(&dir);
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("removing an overwrite swap area", &dir, e)),
        })
        .await
    }

    async fn read_swap_run_marker(
        &self,
        run: Option<&str>,
        name: &str,
    ) -> Result<Option<String>, FaucetError> {
        let dir = self.dir.join(self.template.swap_run_dir_name(run));
        let path = dir.join(name);
        self.fs(move || read_recovery_text(&dir, &path, "reading the overwrite marker"))
            .await
    }

    async fn list_swap_run(&self, run: Option<&str>) -> Result<Vec<String>, FaucetError> {
        let view = Self {
            run_swap: std::sync::OnceLock::from(
                self.dir.join(self.template.swap_run_dir_name(run)),
            ),
            ..self.clone()
        };
        view.list(Area::Swap).await
    }

    async fn promote_from_swap_run(
        &self,
        run: Option<&str>,
        name: &str,
    ) -> Result<(), FaucetError> {
        let from = self
            .dir
            .join(self.template.swap_run_dir_name(run))
            .join(name);
        let dest = self.path(Area::Destination, name);
        self.fs(move || {
            faucet_core::path_guard::check(&dest)?;
            std::fs::rename(&from, &dest).map_err(|e| io_err("moving into place", &dest, e))?;
            sync_parent(&dest);
            Ok(())
        })
        .await
    }

    async fn create_side_file(&self, name: &str, text: &str) -> Result<SideCreate, FaucetError> {
        let dir = self.side_dir();
        let text = text.to_string();
        let name = name.to_string();
        self.fs(move || {
            use std::io::Write as _;
            faucet_core::path_guard::check(&dir)?;
            std::fs::create_dir_all(&dir)
                .map_err(|e| io_err("creating the side-file directory", &dir, e))?;
            refuse_linked_dir(&dir)?;
            let path = dir.join(&name);
            faucet_core::path_guard::check(&path)?;
            let mut f = match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Ok(SideCreate::Exists);
                }
                Err(e) => return Err(io_err("creating", &path, e)),
            };
            f.write_all(text.as_bytes())
                .and_then(|()| f.sync_all())
                .map_err(|e| io_err("writing", &path, e))?;
            sync_parent(&path);
            Ok(SideCreate::Created)
        })
        .await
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
        let dir = self.side_dir();
        let text = text.to_string();
        let name = name.to_string();
        self.fs(move || {
            faucet_core::path_guard::check(&dir)?;
            std::fs::create_dir_all(&dir)
                .map_err(|e| io_err("creating the side-file directory", &dir, e))?;
            refuse_linked_dir(&dir)?;
            let path = dir.join(&name);
            let tmp = dir.join(format!(
                ".{name}.{}.tmp",
                &uuid::Uuid::new_v4().simple().to_string()[..12]
            ));
            faucet_core::path_guard::check(&tmp)?;
            faucet_core::path_guard::check(&path)?;
            write_fresh(&tmp, text.as_bytes()).map_err(|e| io_err("writing", &tmp, e))?;
            if let Err(e) = std::fs::rename(&tmp, &path) {
                let _ = std::fs::remove_file(&tmp);
                return Err(io_err("writing", &path, e));
            }
            sync_parent(&path);
            Ok(())
        })
        .await
    }

    async fn delete_side_file(&self, name: &str) -> Result<(), FaucetError> {
        let path = self.side_dir().join(name);
        self.fs(move || match std::fs::remove_file(&path) {
            Ok(()) => {
                sync_parent(&path);
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(io_err("removing", &path, e)),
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
        self.fs(move || read_recovery_text(&dir, &path, "reading the overwrite commit ledger"))
            .await
    }

    async fn write_commit_record(&self, text: &str) -> Result<(), FaucetError> {
        self.write_side_file(super::layout::COMMIT_LEDGER_FILE, text)
            .await
    }

    async fn promote(&self, name: &str) -> Result<(), FaucetError> {
        let from = self.path(Area::Swap, name);
        let dest = self.path(Area::Destination, name);
        self.fs(move || {
            faucet_core::path_guard::check(&dest)?;
            std::fs::rename(&from, &dest).map_err(|e| io_err("moving into place", &dest, e))?;
            sync_parent(&dest);
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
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
    async fn r372_filesystem_aliases_and_overlapping_templates_share_the_fence() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("shared");
        std::fs::create_dir(&dir).unwrap();
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&dir, &alias).unwrap();
        let first = backend(&dir, false);
        let second = LocalBackend::new(
            &alias.to_string_lossy(),
            &NameTemplate {
                name: "f-00001".into(),
            },
            false,
        );

        let ExecutionFenceAttempt::Held(fence) = first.try_execution_fence().await.unwrap() else {
            panic!("the first directory lock should be available");
        };
        assert!(matches!(
            second.try_execution_fence().await.unwrap(),
            ExecutionFenceAttempt::Busy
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
            panic!("the first directory lock should be available");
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
            panic!("the first directory lock should be available");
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
        assert!(e.to_string().contains("writing"), "{e}");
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
        sync_parent(Path::new("no-directory-part"));
        sync_directory(Path::new(""));
    }
}
