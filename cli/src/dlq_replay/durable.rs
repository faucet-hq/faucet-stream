//! Durable, private file replacement for the DLQ rewrite paths (#1190
//! CLI-CMD-M2). A purge replaces the only copy of the dead letters, so the
//! replacement must be complete and on disk before it takes the original's
//! place, must not be a predictable name a planted link could redirect, and
//! must not be more readable than the file it replaces.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// A leftover temp file of a crashed purge is removed once it is this old, so
/// a purge running right now is never disturbed.
const STALE_AFTER: Duration = Duration::from_secs(60);

/// The permission bits a new file next to `like` gets: `like`'s own, or
/// owner-only when it is gone.
#[cfg(unix)]
fn mode_like(like: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(like).map_or(0o600, |m| m.permissions().mode() & 0o777)
}

/// A fresh, unpredictable temp name beside `original`:
/// `<name>.<stem>.<pid>.<random>`.
pub(crate) fn temp_path(original: &Path, stem: &str) -> PathBuf {
    let name = original
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("dlq.jsonl");
    original.with_file_name(format!(
        "{name}.{stem}.{}.{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ))
}

/// Create `path` exclusively (an existing file or a link at that name is an
/// error, never followed), with the permission bits of `like`.
pub(crate) fn create_like(path: &Path, like: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode_like(like));
        // Never follow a link planted at the archive path (E-S-9).
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(not(unix))]
    let _ = like;
    options.open(path)
}

/// Make `dir`'s entry changes (a rename into it) durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        })?
        .sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

/// Replace `dest` with the fully written `tmp`: the temp file is synced
/// first, then renamed over `dest`, then the directory entry is synced. A
/// crash before the rename leaves `dest` untouched; after it, the replacement
/// is durable.
pub(crate) fn publish(tmp: &Path, dest: &Path) -> io::Result<()> {
    File::open(tmp)?.sync_all()?;
    std::fs::rename(tmp, dest)?;
    sync_dir(dest.parent().unwrap_or_else(|| Path::new(".")))
}

/// Write `bytes` to `tmp` (new, private) and sync it.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn write_new(tmp: &Path, like: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut f = create_like(tmp, like)?;
    f.write_all(bytes)?;
    f.sync_all()
}

/// Open `path` for appending, creating it with the permission bits of `like`
/// when it is new. An existing file keeps its own mode.
pub(crate) fn open_append_like(path: &Path, like: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode_like(like));
        // Never follow a link planted at the archive path (E-S-9).
        options.custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(not(unix))]
    let _ = like;
    options.open(path)
}

/// Remove the temp files an earlier, interrupted purge of `original` left:
/// `<name>.faucet-purge` (the old fixed name) and `<name>.faucet-purge.*`,
/// only when older than a minute. Only names of our own pattern are touched.
pub(crate) fn sweep_stale(original: &Path) {
    let Some(name) = original.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    let Ok(dir) = std::fs::read_dir(original.parent().unwrap_or_else(|| Path::new("."))) else {
        return;
    };
    let fixed = format!("{name}.faucet-purge");
    let prefix = format!("{fixed}.");
    for entry in dir.flatten() {
        let candidate = entry.file_name();
        let Some(candidate) = candidate.to_str() else {
            continue;
        };
        if candidate != fixed && !candidate.starts_with(&prefix) {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|m| SystemTime::now().duration_since(m).ok())
            .is_some_and(|age| age >= STALE_AFTER);
        if old && entry.file_type().is_ok_and(|t| t.is_file()) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Removes its file on drop unless [`disarm`](Self::disarm)ed: a purge that
/// fails after creating its temp file leaves none behind.
pub(crate) struct TempGuard(Option<PathBuf>);

impl TempGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    pub(crate) fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for TempGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A link planted at the archive path is refused, not written through (E-S-9).
    #[cfg(unix)]
    #[test]
    fn the_archive_is_not_opened_through_a_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("elsewhere");
        std::fs::write(&target, "keep").unwrap();
        let archive = dir.path().join("dlq.archived");
        std::os::unix::fs::symlink(&target, &archive).unwrap();
        let like = dir.path().join("like");
        std::fs::write(&like, "").unwrap();
        assert!(open_append_like(&archive, &like).is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");
        // A regular path still opens.
        assert!(open_append_like(&dir.path().join("fresh.archived"), &like).is_ok());
    }

    #[test]
    fn a_temp_name_is_unique_and_beside_the_original() {
        let a = temp_path(Path::new("/d/dlq.jsonl"), "faucet-purge");
        let b = temp_path(Path::new("/d/dlq.jsonl"), "faucet-purge");
        assert_ne!(a, b);
        assert_eq!(a.parent(), Some(Path::new("/d")));
        assert!(
            a.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("dlq.jsonl.faucet-purge.")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_new_file_takes_the_mode_of_the_original_and_never_follows_a_link() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("dlq.jsonl");
        std::fs::write(&original, "x\n").unwrap();
        std::fs::set_permissions(&original, std::fs::Permissions::from_mode(0o640)).unwrap();
        let tmp = dir.path().join("new");
        write_new(&tmp, &original, b"data").unwrap();
        assert_eq!(
            std::fs::metadata(&tmp).unwrap().permissions().mode() & 0o777,
            0o640
        );
        // Gone original: owner-only.
        let lonely = dir.path().join("lonely");
        write_new(&lonely, &dir.path().join("absent"), b"d").unwrap();
        assert_eq!(
            std::fs::metadata(&lonely).unwrap().permissions().mode() & 0o777,
            0o600
        );
        // A planted link at the temp name is an error, not followed.
        let target = dir.path().join("victim");
        std::fs::write(&target, "keep").unwrap();
        let planted = dir.path().join("planted");
        std::os::unix::fs::symlink(&target, &planted).unwrap();
        assert!(write_new(&planted, &original, b"overwrite").is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");
    }

    #[test]
    fn publish_replaces_the_destination_and_an_append_keeps_an_existing_mode() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("dlq.jsonl");
        std::fs::write(&dest, "old\n").unwrap();
        let tmp = temp_path(&dest, "faucet-purge");
        write_new(&tmp, &dest, b"new\n").unwrap();
        publish(&tmp, &dest).unwrap();
        assert_eq!(std::fs::read_to_string(&dest).unwrap(), "new\n");
        assert!(!tmp.exists());
        use std::io::Write;
        let archive = dir.path().join("dlq.jsonl.archived");
        open_append_like(&archive, &dest)
            .unwrap()
            .write_all(b"a\n")
            .unwrap();
        open_append_like(&archive, &dest)
            .unwrap()
            .write_all(b"b\n")
            .unwrap();
        assert_eq!(std::fs::read_to_string(&archive).unwrap(), "a\nb\n");
    }

    #[test]
    fn only_old_leftovers_of_our_own_pattern_are_swept() {
        let dir = tempfile::tempdir().unwrap();
        let original = dir.path().join("dlq.jsonl");
        std::fs::write(&original, "x\n").unwrap();
        let fresh = dir.path().join("dlq.jsonl.faucet-purge.1.aaaa");
        let legacy = dir.path().join("dlq.jsonl.faucet-purge");
        let other = dir.path().join("dlq.jsonl.keep");
        for p in [&fresh, &legacy, &other] {
            std::fs::write(p, "t").unwrap();
        }
        let old = SystemTime::now() - Duration::from_secs(3600);
        File::options()
            .write(true)
            .open(&legacy)
            .unwrap()
            .set_modified(old)
            .unwrap();
        sweep_stale(&original);
        assert!(fresh.exists(), "a purge in progress is not disturbed");
        assert!(!legacy.exists(), "an old leftover is removed");
        assert!(
            other.exists(),
            "a name outside the pattern is never touched"
        );
    }

    #[test]
    fn a_guard_removes_its_file_unless_disarmed() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        std::fs::write(&a, "1").unwrap();
        std::fs::write(&b, "2").unwrap();
        drop(TempGuard::new(a.clone()));
        TempGuard::new(b.clone()).disarm();
        assert!(!a.exists());
        assert!(b.exists());
    }
}
