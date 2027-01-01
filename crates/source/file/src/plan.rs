//! Which files a run reads, in which order — listing, the `stable_for_secs`
//! guard, and the incremental bookmark. Pure apart from [`list_local`].

use crate::config::IncrementalBy;
use faucet_core::FaucetError;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

/// One file a run may read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// The path (or URL) as the rest of the connector names it.
    pub path: String,
    /// Modification time in nanoseconds since the Unix epoch, when known.
    pub mtime_ns: Option<i64>,
    /// Inode change time (nanoseconds since the epoch) where the platform has
    /// one. A rename or a timestamp-preserving copy moves it but not `mtime`.
    pub ctime_ns: Option<i64>,
    /// What changes when the content is rewritten, even within one timestamp
    /// tick: size, inode and change time locally (size alone off unix), a
    /// strong `ETag` or the length over HTTP. `None` when nothing is known.
    pub fingerprint: Option<String>,
}

/// The incremental position: what the previous runs have read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Bookmark {
    /// The newest modification time read, and every path read at exactly that
    /// time — a later file with the same timestamp is still new — with the
    /// fingerprint each of those paths had when read, so a rewrite within the
    /// same tick is read again.
    Mtime {
        mtime_ns: i64,
        paths: Vec<String>,
        fingerprints: BTreeMap<String, String>,
    },
    /// The last path read.
    Name { last: String },
}

impl Bookmark {
    /// The JSON the state store keeps.
    pub fn to_value(&self) -> Value {
        match self {
            Self::Mtime {
                mtime_ns,
                paths,
                fingerprints,
            } => {
                let mut v = json!({"by": "mtime", "mtime_ns": mtime_ns, "paths": paths});
                if !fingerprints.is_empty() {
                    v["fingerprints"] = json!(fingerprints);
                }
                v
            }
            Self::Name { last } => json!({"by": "name", "last": last}),
        }
    }

    /// Read a stored bookmark, refusing one written under the other mode —
    /// reinterpreting a name as a timestamp would silently skip or re-read
    /// files.
    pub fn from_value(v: &Value, by: IncrementalBy) -> Result<Self, FaucetError> {
        let bad = || FaucetError::State(format!("file source: unreadable bookmark {v}"));
        let stored = v.get("by").and_then(Value::as_str).ok_or_else(bad)?;
        match (by, stored) {
            (IncrementalBy::Mtime, "mtime") => Ok(Self::Mtime {
                mtime_ns: v.get("mtime_ns").and_then(Value::as_i64).ok_or_else(bad)?,
                paths: v
                    .get("paths")
                    .and_then(Value::as_array)
                    .ok_or_else(bad)?
                    .iter()
                    .map(|p| p.as_str().map(str::to_string).ok_or_else(bad))
                    .collect::<Result<_, _>>()?,
                fingerprints: match v.get("fingerprints") {
                    None | Some(Value::Null) => BTreeMap::new(),
                    Some(Value::Object(map)) => map
                        .iter()
                        .map(|(k, f)| {
                            f.as_str()
                                .map(|f| (k.clone(), f.to_string()))
                                .ok_or_else(bad)
                        })
                        .collect::<Result<_, _>>()?,
                    Some(_) => return Err(bad()),
                },
            }),
            (IncrementalBy::Name, "name") => Ok(Self::Name {
                last: v
                    .get("last")
                    .and_then(Value::as_str)
                    .ok_or_else(bad)?
                    .to_string(),
            }),
            (_, other) => Err(FaucetError::State(format!(
                "file source: the stored bookmark was written with `incremental.by: {other}`; \
                 clear the state to switch modes"
            ))),
        }
    }
}

/// Whether `c` is new relative to `bookmark`.
pub fn is_new(bookmark: Option<&Bookmark>, c: &Candidate) -> Result<bool, FaucetError> {
    Ok(match bookmark {
        None => true,
        Some(Bookmark::Name { last }) => c.path.as_str() > last.as_str(),
        Some(Bookmark::Mtime {
            mtime_ns,
            paths,
            fingerprints,
        }) => {
            let m = mtime_of(c)?;
            m > *mtime_ns
                || (m == *mtime_ns && (!paths.contains(&c.path) || rewritten(fingerprints, c)))
        }
    })
}

fn rewritten(fingerprints: &BTreeMap<String, String>, c: &Candidate) -> bool {
    let changed = matches!(
        (fingerprints.get(&c.path), &c.fingerprint),
        (Some(old), Some(new)) if old != new
    );
    if changed {
        tracing::debug!(path = %c.path, "file source: re-reading a file rewritten at the watermark time");
    }
    changed
}

/// A skipped file whose inode changed after the watermark: it landed after
/// the newest file read, with a preserved (older) modification time.
pub fn arrived_after_watermark(bookmark: Option<&Bookmark>, c: &Candidate) -> bool {
    match (bookmark, c.mtime_ns, c.ctime_ns) {
        (Some(Bookmark::Mtime { mtime_ns, .. }), Some(m), Some(ct)) => {
            m < *mtime_ns && ct > *mtime_ns
        }
        _ => false,
    }
}

fn mtime_of(c: &Candidate) -> Result<i64, FaucetError> {
    c.mtime_ns.ok_or_else(|| {
        FaucetError::Source(format!(
            "file source: '{}' has no modification time, which this mode needs",
            c.path
        ))
    })
}

/// The bookmark after reading `c`.
pub fn advance(
    bookmark: Option<Bookmark>,
    by: IncrementalBy,
    c: &Candidate,
) -> Result<Bookmark, FaucetError> {
    Ok(match by {
        IncrementalBy::Name => Bookmark::Name {
            last: c.path.clone(),
        },
        IncrementalBy::Mtime => {
            let m = mtime_of(c)?;
            match bookmark {
                Some(Bookmark::Mtime {
                    mtime_ns,
                    mut paths,
                    mut fingerprints,
                }) if mtime_ns == m => {
                    if !paths.contains(&c.path) {
                        paths.push(c.path.clone());
                    }
                    match &c.fingerprint {
                        Some(f) => fingerprints.insert(c.path.clone(), f.clone()),
                        None => fingerprints.remove(&c.path),
                    };
                    Bookmark::Mtime {
                        mtime_ns,
                        paths,
                        fingerprints,
                    }
                }
                Some(b @ Bookmark::Mtime { mtime_ns, .. }) if mtime_ns > m => b,
                _ => Bookmark::Mtime {
                    mtime_ns: m,
                    paths: vec![c.path.clone()],
                    fingerprints: c
                        .fingerprint
                        .iter()
                        .map(|f| (c.path.clone(), f.clone()))
                        .collect(),
                },
            }
        }
    })
}

/// Order and filter the listing: settled files only, new ones only, sorted by
/// modification time then path in `mtime` mode (so the bookmark only moves
/// forward) and by path otherwise.
pub fn select(
    mut files: Vec<Candidate>,
    by: Option<IncrementalBy>,
    bookmark: Option<&Bookmark>,
    stable_for_secs: Option<u64>,
    now_ns: i64,
) -> Result<Vec<Candidate>, FaucetError> {
    // The first (by path) new file still being written. In name mode the
    // bookmark is the last path read, so reading any file that sorts after an
    // unsettled one would move the bookmark past it and skip it for good.
    let mut first_unsettled: Option<String> = None;
    if let Some(secs) = stable_for_secs {
        let cutoff = now_ns.saturating_sub((secs as i64).saturating_mul(1_000_000_000));
        let mut kept = Vec::with_capacity(files.len());
        for f in files {
            if mtime_of(&f)? <= cutoff {
                kept.push(f);
            } else {
                tracing::info!(path = %f.path, "file source: skipping a file modified within stable_for_secs");
                if by == Some(IncrementalBy::Name)
                    && is_new(bookmark, &f)?
                    && first_unsettled
                        .as_deref()
                        .is_none_or(|p| f.path.as_str() < p)
                {
                    first_unsettled = Some(f.path);
                }
            }
        }
        files = kept;
    }
    if let Some(stop) = &first_unsettled {
        let before = files.len();
        files.retain(|f| f.path.as_str() < stop.as_str());
        if files.len() < before {
            tracing::info!(
                path = %stop,
                deferred = before - files.len(),
                "file source: deferring files that sort after one still being written \
                 (`incremental.by: name` reads in name order)"
            );
        }
    }
    let mut out = Vec::with_capacity(files.len());
    let mut late = Vec::new();
    for f in files {
        if is_new(bookmark, &f)? {
            out.push(f);
        } else if arrived_after_watermark(bookmark, &f) {
            late.push(f.path);
        }
    }
    if !late.is_empty() {
        tracing::warn!(
            count = late.len(),
            files = ?late.iter().take(10).collect::<Vec<_>>(),
            "file source: files arrived after the incremental watermark but carry an older \
             modification time (a rename, `cp -p` or `rsync -t`), so `by: mtime` skips them; \
             touch them, or use `by: name` with sortable names"
        );
    }
    match by {
        Some(IncrementalBy::Mtime) => {
            for f in &out {
                mtime_of(f)?;
            }
            out.sort_by(|a, b| {
                a.mtime_ns
                    .cmp(&b.mtime_ns)
                    .then_with(|| a.path.cmp(&b.path))
            });
        }
        _ => out.sort_by(|a, b| a.path.cmp(&b.path)),
    }
    Ok(out)
}

/// Whether `path` is a glob pattern rather than a literal path.
pub fn is_glob(path: &str) -> bool {
    path.contains(['*', '?', '['])
}

fn mtime_ns(meta: &std::fs::Metadata) -> Option<i64> {
    let t = meta.modified().ok()?;
    let d = t.duration_since(std::time::UNIX_EPOCH).ok()?;
    i64::try_from(d.as_nanos()).ok()
}

#[cfg(unix)]
fn ctime_ns(meta: &std::fs::Metadata) -> Option<i64> {
    use std::os::unix::fs::MetadataExt;
    meta.ctime()
        .checked_mul(1_000_000_000)?
        .checked_add(meta.ctime_nsec())
}

#[cfg(not(unix))]
fn ctime_ns(_meta: &std::fs::Metadata) -> Option<i64> {
    None
}

#[cfg(unix)]
fn local_fingerprint(meta: &std::fs::Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    Some(format!(
        "{}:{}:{}",
        meta.len(),
        meta.ino(),
        ctime_ns(meta).unwrap_or_default()
    ))
}

#[cfg(not(unix))]
fn local_fingerprint(meta: &std::fs::Metadata) -> Option<String> {
    Some(meta.len().to_string())
}

/// Whether a file stat'ed again after reading (`now`, `None` when the stat
/// failed) differs from its listing entry: its modification time or its
/// fingerprint moved, so it changed while it was read.
pub fn changed_since_listed(listed: &Candidate, now: Option<&Candidate>) -> bool {
    match now {
        None => true,
        Some(now) => now.mtime_ns != listed.mtime_ns || now.fingerprint != listed.fingerprint,
    }
}

/// Stat `path` again (following symlinks, as the listing does).
pub fn restat_local(path: &str) -> Option<Candidate> {
    std::fs::metadata(path)
        .ok()
        .map(|meta| local_candidate(path.to_string(), &meta))
}

/// The listing entry for a local file, from its metadata.
pub fn local_candidate(path: String, meta: &std::fs::Metadata) -> Candidate {
    Candidate {
        path,
        mtime_ns: mtime_ns(meta),
        ctime_ns: ctime_ns(meta),
        fingerprint: local_fingerprint(meta),
    }
}

fn io_err(path: &Path, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Source(format!("file source: '{}': {e}", path.display()))
}

fn unfinished_output(path: &Path) -> bool {
    faucet_common_file::write::is_unfinished_output_path(path)
}

/// What a local listing left out, for the warning and the all-skipped guard.
#[derive(Default)]
struct Skipped {
    hidden: usize,
    example: Option<String>,
}

impl Skipped {
    fn hidden(&mut self, p: &Path) {
        self.hidden += 1;
        if self.example.is_none() {
            self.example = Some(p.display().to_string());
        }
    }
}

/// Whether `e` says the entry is gone (renamed or removed after it was
/// listed): such an entry is skipped rather than failing the listing.
fn vanished(e: &std::io::Error) -> bool {
    e.kind() == std::io::ErrorKind::NotFound
}

/// `path` as a glob pattern whose existing leading directories are taken
/// literally (their glob characters escaped), so `/data/export [2026]/*.jsonl`
/// globs only `*.jsonl` inside the directory that exists.
fn glob_pattern(path: &str) -> String {
    let comps: Vec<_> = Path::new(path).components().collect();
    let mut prefix = std::path::PathBuf::new();
    let mut literal = 0;
    for (i, c) in comps.iter().enumerate() {
        // The last component is the pattern's own.
        if i + 1 == comps.len() {
            break;
        }
        let next = prefix.join(c.as_os_str());
        let root = matches!(
            c,
            std::path::Component::RootDir | std::path::Component::Prefix(_)
        );
        if root || next.is_dir() {
            prefix = next;
            literal = i + 1;
        } else {
            break;
        }
    }
    if literal == 0 {
        return path.to_string();
    }
    let rest: std::path::PathBuf = comps[literal..].iter().collect();
    let mut escaped = glob::Pattern::escape(&prefix.to_string_lossy());
    if !escaped.ends_with(std::path::MAIN_SEPARATOR) {
        escaped.push(std::path::MAIN_SEPARATOR);
    }
    format!("{escaped}{}", rest.to_string_lossy())
}

/// List the regular files `path` names: itself, a directory's files
/// (recursively when asked), or a glob's matches. A path that exists is read
/// literally whatever characters it holds (`report[1].jsonl`, `export [2026]/`);
/// otherwise a path with glob characters is a pattern, its existing leading
/// directories taken literally. Symlinks are followed; an unreadable entry
/// fails the listing with its path, but one that vanished meanwhile (or a
/// dangling link) is skipped. A directory or glob listing skips a file sink's
/// unfinished output (scratch files and the swap area of an uncommitted
/// overwrite); a directory listing also skips names below the root that start
/// with `_` or `.` (Spark markers, `.DS_Store`), which a glob such as `dir/*`
/// reads.
pub fn list_local(path: &str, recursive: bool) -> Result<Vec<Candidate>, FaucetError> {
    let mut out = Vec::new();
    let exists = std::fs::metadata(path).is_ok();
    if !exists && is_glob(path) {
        let pattern = glob_pattern(path);
        let matches = glob::glob(&pattern)
            .map_err(|e| FaucetError::Config(format!("file source: bad glob {path:?}: {e}")))?;
        for entry in matches {
            let p = match entry {
                Ok(p) => p,
                Err(e) if vanished(e.error()) => continue,
                Err(e) => return Err(io_err(e.path(), e.error())),
            };
            if unfinished_output(&p) {
                continue;
            }
            let meta = match std::fs::metadata(&p) {
                Ok(meta) => meta,
                Err(e) if vanished(&e) => {
                    tracing::debug!(path = %p.display(), "file source: entry vanished during the listing");
                    continue;
                }
                Err(e) => return Err(io_err(&p, e)),
            };
            if meta.is_file() {
                out.push(local_candidate(p.to_string_lossy().into_owned(), &meta));
            }
        }
        if out.is_empty() {
            tracing::warn!(path, "file source: the path matched no files");
        }
        return Ok(out);
    }
    let root = Path::new(path);
    let meta = std::fs::metadata(root).map_err(|e| io_err(root, e))?;
    if meta.is_file() {
        return Ok(vec![local_candidate(path.to_string(), &meta)]);
    }
    let mut seen = std::collections::HashSet::new();
    seen.insert(std::fs::canonicalize(root).map_err(|e| io_err(root, e))?);
    // Real directories are walked first and symlinked ones only afterwards,
    // in sorted order, so a directory reachable both directly and through a
    // link is always listed under its real path: the bookmark and state key
    // on the path, and a listing that switched alias between runs would
    // re-read or skip files.
    let mut links = std::collections::VecDeque::new();
    let mut skipped = Skipped::default();
    walk(
        root,
        recursive,
        &mut seen,
        &mut links,
        &mut out,
        &mut skipped,
    )?;
    while let Some(link) = links.pop_front() {
        let canonical = match std::fs::canonicalize(&link) {
            Ok(c) => c,
            Err(e) if vanished(&e) => {
                tracing::warn!(path = %link.display(), "file source: skipping a dangling symlink");
                continue;
            }
            Err(e) => return Err(io_err(&link, e)),
        };
        if seen.insert(canonical) {
            walk(
                &link,
                recursive,
                &mut seen,
                &mut links,
                &mut out,
                &mut skipped,
            )?;
        }
    }
    if skipped.hidden > 0 {
        tracing::warn!(
            path,
            skipped = skipped.hidden,
            example = skipped.example.as_deref().unwrap_or(""),
            "file source: skipped names starting with '_' or '.' (name the files with a glob \
             such as 'dir/*' to read them)"
        );
        if out.is_empty() {
            // Every listed file was skipped: reading nothing here could empty
            // an overwrite destination, so it is an error instead.
            return Err(FaucetError::Source(format!(
                "file source: every file under '{path}' starts with '_' or '.' and was \
                 skipped (e.g. '{}'); use a glob such as '{path}/*' to read them",
                skipped.example.as_deref().unwrap_or("")
            )));
        }
    } else if out.is_empty() {
        tracing::warn!(path, "file source: the path matched no files");
    }
    Ok(out)
}

/// List `dir` in name order, descending into each real subdirectory and
/// queueing symlinked subdirectories in `links` for the caller to walk once
/// every real directory has been seen. A directory already listed (an
/// ancestor, or a sibling under its real name) is not listed again.
fn walk(
    dir: &Path,
    recursive: bool,
    seen: &mut std::collections::HashSet<std::path::PathBuf>,
    links: &mut std::collections::VecDeque<std::path::PathBuf>,
    out: &mut Vec<Candidate>,
    skipped: &mut Skipped,
) -> Result<(), FaucetError> {
    let mut entries = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| io_err(dir, e))? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) if vanished(&e) => continue,
            Err(e) => return Err(io_err(dir, e)),
        };
        let is_link = match entry.file_type() {
            Ok(t) => t.is_symlink(),
            Err(e) if vanished(&e) => continue,
            Err(e) => return Err(io_err(&entry.path(), e)),
        };
        entries.push((entry.path(), is_link));
    }
    entries.sort();
    for (p, is_link) in entries {
        if unfinished_output(&p) {
            continue;
        }
        let hidden = p
            .file_name()
            .map(|n| faucet_common_file::is_hidden_object(&n.to_string_lossy(), ""))
            .unwrap_or(false);
        if hidden {
            skipped.hidden(&p);
            continue;
        }
        let meta = match std::fs::metadata(&p) {
            Ok(meta) => meta,
            Err(e) if vanished(&e) => {
                if is_link {
                    tracing::warn!(path = %p.display(), "file source: skipping a dangling symlink");
                } else {
                    tracing::debug!(path = %p.display(), "file source: entry vanished during the listing");
                }
                continue;
            }
            Err(e) => return Err(io_err(&p, e)),
        };
        if meta.is_dir() {
            if !recursive {
                continue;
            }
            if is_link {
                links.push_back(p);
            } else {
                let canonical = match std::fs::canonicalize(&p) {
                    Ok(c) => c,
                    Err(e) if vanished(&e) => continue,
                    Err(e) => return Err(io_err(&p, e)),
                };
                if seen.insert(canonical) {
                    walk(&p, recursive, seen, links, out, skipped)?;
                }
            }
        } else if meta.is_file() {
            out.push(local_candidate(p.to_string_lossy().into_owned(), &meta));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn literal_paths_with_glob_characters_are_read_literally() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir_all(d.join("export [2026]")).unwrap();
        std::fs::write(d.join("export [2026]/a.jsonl"), "{}\n").unwrap();
        std::fs::write(d.join("report[1].jsonl"), "{}\n").unwrap();
        let by_dir = list_local(d.join("export [2026]").to_str().unwrap(), false).unwrap();
        assert_eq!(by_dir.len(), 1);
        let by_file = list_local(d.join("report[1].jsonl").to_str().unwrap(), false).unwrap();
        assert_eq!(by_file.len(), 1);
        // A glob under an existing directory that holds pattern characters.
        let pat = format!("{}/export [2026]/*.jsonl", d.display());
        assert_eq!(list_local(&pat, false).unwrap().len(), 1);
        // A pattern matching nothing is empty, not an error.
        assert!(
            list_local(&format!("{}/nope*.jsonl", d.display()), false)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn hidden_names_are_skipped_in_a_directory_but_read_through_a_glob() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join("part-0.jsonl"), "{}\n").unwrap();
        std::fs::write(d.join("_SUCCESS"), "").unwrap();
        std::fs::write(d.join(".part-0.jsonl.crc"), "x").unwrap();
        std::fs::create_dir_all(d.join("_temporary")).unwrap();
        std::fs::write(d.join("_temporary/x.jsonl"), "{}\n").unwrap();
        let listed = list_local(d.to_str().unwrap(), true).unwrap();
        let names: Vec<_> = listed.iter().map(|c| c.path.clone()).collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].ends_with("part-0.jsonl"));
        let globbed = list_local(&format!("{}/*", d.display()), false).unwrap();
        assert!(globbed.len() >= 3);
    }

    #[test]
    fn a_directory_of_only_hidden_files_is_an_error_not_an_empty_read() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("_SUCCESS"), "").unwrap();
        let err = list_local(dir.path().to_str().unwrap(), false).unwrap_err();
        assert!(err.to_string().contains("skipped"), "{err}");
    }

    #[cfg(unix)]
    #[test]
    fn a_dangling_symlink_does_not_fail_the_listing() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join("a.jsonl"), "{}\n").unwrap();
        std::os::unix::fs::symlink(d.join("missing"), d.join("dangling")).unwrap();
        let listed = list_local(d.to_str().unwrap(), true).unwrap();
        assert_eq!(listed.len(), 1);
    }

    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_directory_reachable_through_a_link_is_listed_under_its_real_path() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir_all(d.join("b/real")).unwrap();
        std::fs::write(d.join("b/real/x.jsonl"), b"{}\n").unwrap();
        // `a/alias` sorts, and is walked, before `b/real`.
        std::fs::create_dir_all(d.join("a")).unwrap();
        std::os::unix::fs::symlink(d.join("b/real"), d.join("a/alias")).unwrap();
        std::os::unix::fs::symlink(d.join("b"), d.join("0link")).unwrap();
        let listed: Vec<String> = list_local(d.to_str().unwrap(), true)
            .unwrap()
            .into_iter()
            .map(|c| c.path)
            .collect();
        let real = d.join("b/real/x.jsonl").to_string_lossy().into_owned();
        assert_eq!(listed, vec![real]);
    }

    fn c(path: &str, m: i64) -> Candidate {
        Candidate {
            path: path.into(),
            mtime_ns: Some(m),
            ctime_ns: Some(m),
            fingerprint: None,
        }
    }

    #[test]
    fn name_mode_stops_before_a_file_still_being_written() {
        let secs = 1_000_000_000;
        let files = vec![
            c("2026-09-26", 0),
            c("2026-09-27", 100 * secs),
            c("2026-09-28", 0),
            c("2026-09-29", 100 * secs),
        ];
        let paths = |v: Vec<Candidate>| v.into_iter().map(|f| f.path).collect::<Vec<_>>();
        let by = Some(IncrementalBy::Name);
        let sel = select(files.clone(), by, None, Some(10), 101 * secs).unwrap();
        assert_eq!(paths(sel), ["2026-09-26"]);
        // An unsettled file the bookmark already passed does not hold back new ones.
        let bm = Bookmark::Name {
            last: "2026-09-27".into(),
        };
        let sel = select(files.clone(), by, Some(&bm), Some(10), 101 * secs).unwrap();
        assert_eq!(paths(sel), ["2026-09-28"]);
        // mtime mode is unaffected: an unsettled file is the newest.
        let sel = select(
            files,
            Some(IncrementalBy::Mtime),
            None,
            Some(10),
            101 * secs,
        )
        .unwrap();
        assert_eq!(paths(sel), ["2026-09-26", "2026-09-28"]);
    }

    #[test]
    fn a_file_landing_with_a_preserved_old_mtime_is_reported() {
        let bm = Bookmark::Mtime {
            mtime_ns: 100,
            paths: vec!["new".into()],
            fingerprints: BTreeMap::new(),
        };
        let copied = Candidate {
            path: "copied".into(),
            mtime_ns: Some(50),
            ctime_ns: Some(200),
            fingerprint: None,
        };
        assert!(arrived_after_watermark(Some(&bm), &copied));
        assert!(!arrived_after_watermark(Some(&bm), &c("old", 50)));
        assert!(!arrived_after_watermark(None, &copied));
        let name = Bookmark::Name { last: "a".into() };
        assert!(!arrived_after_watermark(Some(&name), &copied));
        let sel = select(
            vec![copied, c("old", 50), c("newer", 150)],
            Some(IncrementalBy::Mtime),
            Some(&bm),
            None,
            0,
        )
        .unwrap();
        assert_eq!(sel, vec![c("newer", 150)]);
    }

    #[cfg(unix)]
    #[test]
    fn local_listing_reports_the_inode_change_time() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("a.jsonl");
        std::fs::write(&p, "{}\n").unwrap();
        let f = std::fs::File::options().write(true).open(&p).unwrap();
        f.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
            .unwrap();
        let listed = list_local(&p.to_string_lossy(), false).unwrap();
        assert_eq!(listed[0].mtime_ns, Some(1_000_000_000));
        assert!(listed[0].ctime_ns.unwrap() > 1_000_000_000);
    }

    #[test]
    fn bookmarks_round_trip_and_refuse_the_other_mode() {
        for (b, by) in [
            (
                Bookmark::Mtime {
                    mtime_ns: 5,
                    paths: vec!["a".into()],
                    fingerprints: BTreeMap::new(),
                },
                IncrementalBy::Mtime,
            ),
            (Bookmark::Name { last: "x".into() }, IncrementalBy::Name),
        ] {
            assert_eq!(Bookmark::from_value(&b.to_value(), by).unwrap(), b);
        }
        let err = Bookmark::from_value(&json!({"by": "name", "last": "x"}), IncrementalBy::Mtime)
            .expect_err("mode switch");
        assert!(err.to_string().contains("clear the state"), "{err}");
        for bad in [
            json!({}),
            json!({"by": "mtime"}),
            json!({"by": "mtime", "mtime_ns": 1, "paths": [1]}),
            json!({"by": "name"}),
        ] {
            let by = if bad.get("by") == Some(&json!("name")) {
                IncrementalBy::Name
            } else {
                IncrementalBy::Mtime
            };
            assert!(Bookmark::from_value(&bad, by).is_err(), "{bad}");
        }
    }

    #[test]
    fn mtime_mode_orders_by_time_and_keeps_ties_new() {
        let files = vec![c("b", 2), c("a", 2), c("z", 1)];
        let sel = select(files.clone(), Some(IncrementalBy::Mtime), None, None, 0).unwrap();
        assert_eq!(
            sel.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(),
            ["z", "a", "b"]
        );
        let mut bm = None;
        for f in &sel[..2] {
            bm = Some(advance(bm, IncrementalBy::Mtime, f).unwrap());
        }
        assert_eq!(
            bm,
            Some(Bookmark::Mtime {
                mtime_ns: 2,
                paths: vec!["a".into()],
                fingerprints: BTreeMap::new(),
            })
        );
        let again = select(files, Some(IncrementalBy::Mtime), bm.as_ref(), None, 0).unwrap();
        assert_eq!(
            again,
            vec![c("b", 2)],
            "a tie at the watermark is still new"
        );
        let tied = advance(bm.clone(), IncrementalBy::Mtime, &c("b", 2)).unwrap();
        assert_eq!(
            tied,
            Bookmark::Mtime {
                mtime_ns: 2,
                paths: vec!["a".into(), "b".into()],
                fingerprints: BTreeMap::new(),
            }
        );
        let older = advance(bm, IncrementalBy::Mtime, &c("q", 1)).unwrap();
        assert_eq!(
            older,
            Bookmark::Mtime {
                mtime_ns: 2,
                paths: vec!["a".into()],
                fingerprints: BTreeMap::new(),
            }
        );
        assert!(
            advance(
                None,
                IncrementalBy::Mtime,
                &Candidate {
                    path: "n".into(),
                    mtime_ns: None,
                    ctime_ns: None,
                    fingerprint: None,
                }
            )
            .is_err()
        );
    }

    fn fp(path: &str, m: i64, f: &str) -> Candidate {
        Candidate {
            fingerprint: Some(f.into()),
            ..c(path, m)
        }
    }

    #[test]
    fn a_tie_rewritten_within_its_tick_is_new_again() {
        let bm = advance(None, IncrementalBy::Mtime, &fp("a", 2, "10:1:2")).unwrap();
        assert!(!is_new(Some(&bm), &fp("a", 2, "10:1:2")).unwrap());
        assert!(is_new(Some(&bm), &fp("a", 2, "20:1:3")).unwrap());
        assert!(
            !is_new(Some(&bm), &c("a", 2)).unwrap(),
            "no fingerprint now: as before"
        );
        let reread = advance(Some(bm), IncrementalBy::Mtime, &fp("a", 2, "20:1:3")).unwrap();
        assert_eq!(
            reread,
            Bookmark::Mtime {
                mtime_ns: 2,
                paths: vec!["a".into()],
                fingerprints: BTreeMap::from([("a".into(), "20:1:3".into())]),
            },
            "a re-read tie replaces its entry instead of adding one"
        );
        let moved = advance(Some(reread), IncrementalBy::Mtime, &fp("b", 3, "1:2:3")).unwrap();
        assert_eq!(
            moved,
            Bookmark::Mtime {
                mtime_ns: 3,
                paths: vec!["b".into()],
                fingerprints: BTreeMap::from([("b".into(), "1:2:3".into())]),
            },
            "a forward watermark resets the tie set"
        );
    }

    #[test]
    fn fingerprints_are_optional_in_stored_bookmarks() {
        let old = json!({"by": "mtime", "mtime_ns": 5, "paths": ["a"]});
        let b = Bookmark::from_value(&old, IncrementalBy::Mtime).unwrap();
        assert_eq!(b.to_value(), old, "an old bookmark round-trips unchanged");
        let new =
            json!({"by": "mtime", "mtime_ns": 5, "paths": ["a"], "fingerprints": {"a": "1:2:3"}});
        let b = Bookmark::from_value(&new, IncrementalBy::Mtime).unwrap();
        assert_eq!(b.to_value(), new);
        let bad = json!({"by": "mtime", "mtime_ns": 5, "paths": ["a"], "fingerprints": {"a": 1}});
        assert!(Bookmark::from_value(&bad, IncrementalBy::Mtime).is_err());
        let bad = json!({"by": "mtime", "mtime_ns": 5, "paths": ["a"], "fingerprints": []});
        assert!(Bookmark::from_value(&bad, IncrementalBy::Mtime).is_err());
    }

    #[test]
    fn a_file_that_changed_since_its_listing_is_detected() {
        let listed = fp("a", 2, "10:1:2");
        assert!(!changed_since_listed(&listed, Some(&fp("a", 2, "10:1:2"))));
        assert!(changed_since_listed(&listed, Some(&fp("a", 3, "10:1:2"))));
        assert!(changed_since_listed(&listed, Some(&fp("a", 2, "11:1:2"))));
        assert!(
            changed_since_listed(&listed, None),
            "a failed stat counts as changed"
        );
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("a.jsonl");
        std::fs::write(&p, "{}\n").unwrap();
        let path = p.to_string_lossy().into_owned();
        let first = restat_local(&path).unwrap();
        assert!(first.fingerprint.is_some());
        assert!(!changed_since_listed(&first, restat_local(&path).as_ref()));
        std::fs::write(&p, "{}\n{}\n").unwrap();
        assert!(changed_since_listed(&first, restat_local(&path).as_ref()));
        assert!(restat_local(&dir.path().join("gone").to_string_lossy()).is_none());
    }

    #[test]
    fn name_mode_reads_paths_after_the_last() {
        let bm = advance(None, IncrementalBy::Name, &c("2026-01", 0)).unwrap();
        let sel = select(
            vec![c("2026-02", 0), c("2025-12", 9), c("2026-01", 0)],
            Some(IncrementalBy::Name),
            Some(&bm),
            None,
            0,
        )
        .unwrap();
        assert_eq!(sel, vec![c("2026-02", 0)]);
    }

    #[test]
    fn unstable_files_are_skipped_and_an_unknown_mtime_is_an_error() {
        let now = 100 * 1_000_000_000;
        let sel = select(
            vec![c("old", 10 * 1_000_000_000), c("fresh", 99 * 1_000_000_000)],
            None,
            None,
            Some(5),
            now,
        )
        .unwrap();
        assert_eq!(sel.len(), 1);
        assert_eq!(sel[0].path, "old");
        let none = Candidate {
            path: "u".into(),
            mtime_ns: None,
            ctime_ns: None,
            fingerprint: None,
        };
        assert!(select(vec![none.clone()], None, None, Some(1), now).is_err());
        assert!(select(vec![none], Some(IncrementalBy::Mtime), None, None, now).is_err());
    }

    #[test]
    fn local_listing_covers_files_dirs_globs_and_errors() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("a.jsonl"), "{}\n").unwrap();
        std::fs::create_dir(root.join("sub")).unwrap();
        std::fs::write(root.join("sub/b.csv"), "x\n1\n").unwrap();
        let r = root.to_string_lossy().to_string();
        assert_eq!(list_local(&r, false).unwrap().len(), 1);
        assert_eq!(list_local(&r, true).unwrap().len(), 2);
        let one = format!("{r}/a.jsonl");
        let f = list_local(&one, false).unwrap();
        assert_eq!(f[0].path, one);
        assert!(f[0].mtime_ns.is_some());
        assert_eq!(
            list_local(&format!("{r}/**/*.csv"), false).unwrap().len(),
            1
        );
        assert_eq!(
            list_local(&format!("{r}/*"), false).unwrap().len(),
            1,
            "globs match files only"
        );
        assert!(
            list_local(&format!("{r}/missing"), false)
                .unwrap_err()
                .to_string()
                .contains("missing")
        );
        assert!(matches!(
            list_local("[", false),
            Err(FaucetError::Config(_))
        ));
        assert!(is_glob("a/*.csv") && !is_glob("a/b.csv"));
    }
}
