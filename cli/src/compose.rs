//! Config composition front pre-pass: `extends` (base inheritance), `profiles`
//! (named overlays selected via `--profile`/`FAUCET_PROFILE`), and `!include`
//! (YAML fragment substitution). Runs BEFORE `${...}` interpolation and the
//! secrets pass, reusing [`crate::merge::merge_value`].
//!
//! [`compose`] returns the merged document as **text** (in the entry file's
//! format) so the unchanged `interpolate → from_text` pipeline runs verbatim.
//! When no composition is in play it returns the raw file text byte-identical.

use crate::error::{CliError, CliResult};
use crate::merge::merge_value;
use serde_json::Value as JsonValue;
use std::path::{Path, PathBuf};

/// Hard cap on extends/!include nesting depth (loop backstop).
const MAX_COMPOSE_DEPTH: usize = 32;

/// File format, chosen by extension.
#[derive(Clone, Copy)]
enum Format {
    Yaml,
    Json,
}

fn format_of(path: &Path) -> CliResult<Format> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("yaml" | "yml") => Ok(Format::Yaml),
        Some("json") => Ok(Format::Json),
        _ => Err(CliError::UnknownExtension {
            path: path.to_path_buf(),
        }),
    }
}

/// Resolve a (possibly relative) `extends`/`!include` target against the
/// directory of the file that referenced it.
fn resolve_rel(dir: &Path, rel: &str) -> PathBuf {
    let p = Path::new(rel);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        dir.join(p)
    }
}

/// `path` with `.` and `a/..` steps folded away, without touching the
/// filesystem (the file may not exist).
fn lexically_normal(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(out.components().next_back(), Some(Component::Normal(_))) =>
            {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Every file the composition of `entry` can read: the entry itself, each
/// `extends:` target and each `!include` fragment, transitively (R199). A
/// fragment resolves against the directory of the file that references it;
/// absolute paths are honoured. The walk is breadth-first with a visited set
/// (cycles terminate), capped at `MAX_COMPOSE_DEPTH`, and tolerant: a missing
/// file stays in the set (creating it must trigger a reload) and an
/// unparseable one falls back to a line scan of its text.
pub fn dependencies(entry: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = vec![entry.to_path_buf()];
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    seen.insert(cycle_key(entry));
    let mut frontier: Vec<PathBuf> = vec![entry.to_path_buf()];
    for _ in 0..=MAX_COMPOSE_DEPTH {
        let mut next = Vec::new();
        for file in &frontier {
            let dir = file.parent().unwrap_or_else(|| Path::new("."));
            for rel in file_references(file) {
                let target = resolve_rel(dir, &rel);
                if seen.insert(cycle_key(&target)) {
                    // Listed without `..` steps so a path compares equal to
                    // the same file named another way, though it may not
                    // exist yet. Traversal keeps the path as written.
                    let listed = lexically_normal(&target);
                    // Through a symlink, `link/..` is not the link's parent:
                    // list the file the path really reaches too, so an edit to
                    // it is seen.
                    if let Ok(real) = target.canonicalize()
                        && real != listed
                    {
                        out.push(real);
                    }
                    out.push(listed);
                    next.push(target);
                }
            }
        }
        if next.is_empty() {
            break;
        }
        frontier = next;
    }
    out
}

/// The `extends` / `!include` paths one file names, as written.
fn file_references(path: &Path) -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let parsed: Option<Vec<String>> = match format_of(path) {
        Ok(Format::Yaml) => crate::yaml::from_str::<crate::yaml::Value>(&text)
            .ok()
            .map(|doc| {
                let mut refs = Vec::new();
                match doc.get("extends") {
                    Some(crate::yaml::Value::String(s)) => refs.push(s.clone()),
                    Some(crate::yaml::Value::Sequence(seq)) => {
                        refs.extend(seq.iter().filter_map(|v| v.as_str().map(str::to_owned)))
                    }
                    _ => {}
                }
                collect_includes(&doc, &mut refs);
                refs
            }),
        Ok(Format::Json) => {
            crate::json_document::parse(&text)
                .ok()
                .map(|doc| match doc.get("extends") {
                    Some(JsonValue::String(s)) => vec![s.clone()],
                    Some(JsonValue::Array(a)) => a
                        .iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect(),
                    _ => Vec::new(),
                })
        }
        Err(_) => None,
    };
    parsed.unwrap_or_else(|| scan_references(&text))
}

fn collect_includes(yv: &crate::yaml::Value, out: &mut Vec<String>) {
    use crate::yaml::Value as Y;
    match yv {
        Y::Tagged(t) => {
            if t.tag == "include"
                && let Y::String(rel) = &t.value
            {
                out.push(rel.clone());
            }
        }
        Y::Mapping(m) => m.values().for_each(|v| collect_includes(v, out)),
        Y::Sequence(s) => s.iter().for_each(|v| collect_includes(v, out)),
        _ => {}
    }
}

/// Line scan for `extends:` targets (string, flow list or block list) and
/// `!include <path>` tags, as written. The fallback for text that does not
/// parse, and what `faucet dev`'s shallow path extraction is built on.
pub(crate) fn scan_references(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_extends_list = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(idx) = trimmed.find("!include") {
            let rest = trimmed[idx + "!include".len()..]
                .trim()
                .trim_matches(['"', '\'']);
            if !rest.is_empty() {
                out.push(rest.to_owned());
            }
        }
        if let Some(rest) = trimmed.strip_prefix("extends:") {
            in_extends_list = false;
            let rest = rest.trim().trim_matches(['"', '\'']);
            if rest.is_empty() {
                in_extends_list = true;
            } else if !rest.starts_with('[') {
                out.push(rest.to_owned());
            } else {
                for item in rest.trim_matches(['[', ']']).split(',') {
                    let p = item.trim().trim_matches(['"', '\'']);
                    if !p.is_empty() {
                        out.push(p.to_owned());
                    }
                }
            }
            continue;
        }
        if in_extends_list {
            if let Some(item) = trimmed.strip_prefix('-') {
                let p = item.trim().trim_matches(['"', '\'']);
                if !p.is_empty() {
                    out.push(p.to_owned());
                }
            } else if !trimmed.is_empty() {
                in_extends_list = false;
            }
        }
    }
    out
}

/// Canonicalize for cycle detection; fall back to the raw path if the file
/// cannot be canonicalized (callers verify existence before recursing).
fn cycle_key(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Cheap substring pre-check for literal composition markers.
fn has_composition_markers(raw: &str) -> bool {
    raw.contains("extends") || raw.contains("profiles") || raw.contains("!include")
}

/// Public entry: returns text ready to feed into `interpolate` + `from_text`.
pub fn compose(entry: &Path, profile: Option<&str>) -> CliResult<String> {
    compose_text(entry, profile, false)
}

pub(crate) fn compose_preview(entry: &Path, profile: Option<&str>) -> CliResult<String> {
    compose_text(entry, profile, true)
}

fn compose_text(entry: &Path, profile: Option<&str>, check_syntax: bool) -> CliResult<String> {
    let raw = std::fs::read_to_string(entry).map_err(|source| CliError::ReadConfig {
        path: entry.to_path_buf(),
        source,
    })?;
    if profile.is_none() && !has_composition_markers(&raw) {
        let needs_composition = if check_syntax {
            parsed_composition_keys(&raw, entry)?
        } else {
            raw.contains('\\') && parsed_composition_keys(&raw, entry).unwrap_or(false)
        };
        if !needs_composition {
            return Ok(raw);
        }
    }
    let mut visited: Vec<PathBuf> = Vec::new();
    let mut merged = compose_document(entry, &mut visited, 0)?;
    apply_profile(&mut merged, profile)?;
    // Strip composition metadata so PipelineConfig (deny_unknown_fields) never sees it.
    if let JsonValue::Object(map) = &mut merged {
        map.remove("profiles");
        map.remove("extends");
    }
    serialize_for(entry, &merged)
}

/// Load a document, then resolve its `extends` chain. Returns the deep-merged
/// `serde_json::Value` (profiles preserved; extends stripped). Used for the
/// entry file and every `extends` target.
fn compose_document(path: &Path, visited: &mut Vec<PathBuf>, depth: usize) -> CliResult<JsonValue> {
    if depth > MAX_COMPOSE_DEPTH {
        return Err(CliError::CompositionDepthExceeded {
            max: MAX_COMPOSE_DEPTH,
        });
    }
    let key = cycle_key(path);
    if visited.contains(&key) {
        let mut chain: Vec<String> = visited.iter().map(|p| p.display().to_string()).collect();
        chain.push(key.display().to_string());
        return Err(CliError::CompositionCycle { chain });
    }
    visited.push(key);

    let mut doc = load_value(path, visited, depth)?;
    validate_profiles(&doc, path)?;
    let bases = take_extends(&mut doc, path)?;
    let result = if bases.is_empty() {
        doc
    } else {
        let dir = path.parent().unwrap_or_else(|| Path::new("."));
        let mut acc = JsonValue::Object(serde_json::Map::new());
        for base_rel in bases {
            let base_path = resolve_rel(dir, &base_rel);
            if !base_path.exists() {
                // No mid-fn pop: any Err aborts the whole traversal and `visited`
                // (a `compose`-local) is discarded, so the stack is only meaningful
                // on the Ok path.
                return Err(CliError::IncludeNotFound {
                    path: base_path,
                    referenced_by: path.to_path_buf(),
                });
            }
            let base_doc = compose_document(&base_path, visited, depth + 1)?;
            merge_value(&mut acc, base_doc);
        }
        merge_value(&mut acc, doc); // child wins over its bases
        acc
    };

    visited.pop();
    Ok(result)
}

/// Parse one file into a `serde_json::Value`, resolving any `!include` tags
/// (YAML only) before conversion. Shares the caller's `visited`/`depth` cycle
/// stack so a mixed `extends`+`!include` loop is caught as a `CompositionCycle`
/// rather than terminating with a confusing leftover-key error.
fn load_value(path: &Path, visited: &mut Vec<PathBuf>, depth: usize) -> CliResult<JsonValue> {
    let text = std::fs::read_to_string(path).map_err(|source| CliError::ReadConfig {
        path: path.to_path_buf(),
        source,
    })?;
    match format_of(path)? {
        Format::Yaml => {
            let mut yv = parse_yaml(&text, path)?;
            resolve_includes(&mut yv, path, visited, depth)?;
            yaml_to_json(yv, path)
        }
        Format::Json => parse_json(&text, path),
    }
}

fn parse_yaml(text: &str, path: &Path) -> CliResult<crate::yaml::Value> {
    crate::yaml::from_str(text).map_err(|error| CliError::ParseConfig {
        path: path.to_path_buf(),
        message: error.to_string(),
    })
}

fn parse_json(text: &str, path: &Path) -> CliResult<JsonValue> {
    crate::json_document::parse(text).map_err(|error| CliError::ParseConfig {
        path: path.to_path_buf(),
        message: error.to_string(),
    })
}

fn parsed_composition_keys(text: &str, path: &Path) -> CliResult<bool> {
    Ok(match format_of(path)? {
        Format::Yaml => {
            let doc = parse_yaml(text, path)?;
            doc.get("extends").is_some() || doc.get("profiles").is_some()
        }
        Format::Json => {
            let doc = parse_json(text, path)?;
            doc.get("extends").is_some() || doc.get("profiles").is_some()
        }
    })
}

/// Convert a (fully include-resolved) YAML value to JSON. Non-string map keys
/// or leftover unsupported tags surface as a parse error against `path`.
fn yaml_to_json(yv: crate::yaml::Value, path: &Path) -> CliResult<JsonValue> {
    serde_json::to_value(yv).map_err(|e| CliError::ParseConfig {
        path: path.to_path_buf(),
        message: format!(
            "could not convert YAML to JSON (non-string keys or unsupported tag?): {e}"
        ),
    })
}

/// Remove and return the top-level `extends` entry as a list of path strings.
fn take_extends(doc: &mut JsonValue, path: &Path) -> CliResult<Vec<String>> {
    let JsonValue::Object(map) = doc else {
        return Ok(Vec::new());
    };
    let Some(ext) = map.remove("extends") else {
        return Ok(Vec::new());
    };
    match ext {
        JsonValue::String(s) => Ok(vec![s]),
        JsonValue::Array(arr) => arr
            .into_iter()
            .map(|v| match v {
                JsonValue::String(s) => Ok(s),
                other => Err(CliError::Config(format!(
                    "`extends` list entries must be strings, got {other} in '{}'",
                    path.display()
                ))),
            })
            .collect(),
        other => Err(CliError::Config(format!(
            "`extends` must be a string or list of strings, got {other} in '{}'",
            path.display()
        ))),
    }
}

fn validate_profiles(doc: &JsonValue, path: &Path) -> CliResult<()> {
    let Some(profiles) = doc.get("profiles") else {
        return Ok(());
    };
    let profiles = profiles.as_object().ok_or_else(|| CliError::ParseConfig {
        path: path.to_path_buf(),
        message: "`profiles` must be a mapping".into(),
    })?;
    if profiles.values().any(|profile| !profile.is_object()) {
        return Err(CliError::ParseConfig {
            path: path.to_path_buf(),
            message: "each entry in `profiles` must be a mapping".into(),
        });
    }
    Ok(())
}

/// Deep-merge `profiles[name]` over `merged` when a profile is selected.
fn apply_profile(merged: &mut JsonValue, profile: Option<&str>) -> CliResult<()> {
    let Some(name) = profile else {
        return Ok(());
    };
    let profiles = merged.get("profiles").and_then(|p| p.as_object());
    let known: Vec<String> = profiles
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    let overlay = profiles.and_then(|m| m.get(name)).cloned();
    match overlay {
        Some(ov) => {
            merge_value(merged, ov);
            Ok(())
        }
        None => Err(CliError::UnknownProfile {
            name: name.to_string(),
            known,
        }),
    }
}

/// Serialize the merged document back to the entry file's format.
///
/// The output is canonicalized, not a faithful re-render: `serde_json`'s map is
/// a `BTreeMap`, so keys come out sorted and comments/formatting are dropped.
/// That's fine — the result is re-parsed by `from_text` downstream, and the fast
/// path keeps non-composed configs byte-identical.
fn serialize_for(entry: &Path, merged: &JsonValue) -> CliResult<String> {
    match format_of(entry)? {
        Format::Yaml => crate::yaml::to_string(merged)
            .map_err(|e| CliError::Internal(format!("re-serialize composed config to YAML: {e}"))),
        Format::Json => serde_json::to_string_pretty(merged)
            .map_err(|e| CliError::Internal(format!("re-serialize composed config to JSON: {e}"))),
    }
}

/// Resolve `!include <path>` tags throughout a YAML value in place. Each tag's
/// payload must be a string path, resolved relative to `including`'s directory.
/// Recurses into the included fragment (which may itself contain `!include`s).
fn resolve_includes(
    yv: &mut crate::yaml::Value,
    including: &Path,
    visited: &mut Vec<PathBuf>,
    depth: usize,
) -> CliResult<()> {
    use crate::yaml::Value as Y;
    match yv {
        Y::Tagged(tagged) => {
            if tagged.tag == "include" {
                let Y::String(rel) = &tagged.value else {
                    return Err(CliError::BadInclude {
                        path: including.to_path_buf(),
                        reason: "`!include` payload must be a string path".into(),
                    });
                };
                let dir = including.parent().unwrap_or_else(|| Path::new("."));
                let target = resolve_rel(dir, rel);
                if !target.exists() {
                    return Err(CliError::IncludeNotFound {
                        path: target,
                        referenced_by: including.to_path_buf(),
                    });
                }
                *yv = load_fragment(&target, visited, depth + 1)?;
            } else {
                return Err(CliError::BadInclude {
                    path: including.to_path_buf(),
                    reason: format!(
                        "unsupported YAML tag '{}' (only `!include` is supported)",
                        tagged.tag
                    ),
                });
            }
        }
        Y::Mapping(map) => {
            for v in map.values_mut() {
                resolve_includes(v, including, visited, depth)?;
            }
        }
        Y::Sequence(seq) => {
            for v in seq.iter_mut() {
                resolve_includes(v, including, visited, depth)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Load an `!include` target into a YAML value, resolving its own nested
/// includes. Fragments are raw nodes — `extends`/`profiles` are NOT processed.
/// A fragment's own top-level `extends`/`profiles` keys are therefore passed
/// through as literal data (not stripped, not followed); if such a fragment is
/// spliced where `PipelineConfig` is parsed, the leftover key surfaces as a
/// `deny_unknown_fields` error downstream.
fn load_fragment(
    path: &Path,
    visited: &mut Vec<PathBuf>,
    depth: usize,
) -> CliResult<crate::yaml::Value> {
    if depth > MAX_COMPOSE_DEPTH {
        return Err(CliError::CompositionDepthExceeded {
            max: MAX_COMPOSE_DEPTH,
        });
    }
    let key = cycle_key(path);
    if visited.contains(&key) {
        let mut chain: Vec<String> = visited.iter().map(|p| p.display().to_string()).collect();
        chain.push(key.display().to_string());
        return Err(CliError::CompositionCycle { chain });
    }
    visited.push(key);

    let text = std::fs::read_to_string(path).map_err(|source| CliError::ReadConfig {
        path: path.to_path_buf(),
        source,
    })?;
    let mut yv: crate::yaml::Value = match format_of(path)? {
        Format::Yaml => parse_yaml(&text, path)?,
        Format::Json => {
            let jv = parse_json(&text, path)?;
            crate::yaml::to_value(jv).map_err(|e| CliError::ParseConfig {
                path: path.to_path_buf(),
                message: format!("could not convert JSON fragment to YAML: {e}"),
            })?
        }
    };
    resolve_includes(&mut yv, path, visited, depth)?;
    visited.pop();
    Ok(yv)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write(dir: &Path, name: &str, body: &str) -> PathBuf {
        let p = dir.join(name);
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        p
    }

    #[test]
    fn dependencies_follow_nested_extends_includes_cycles_and_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        write(dir.path(), "frag.yaml", "path: a.csv\n");
        // A nested fragment is resolved against its own directory.
        write(
            &dir.path().join("sub"),
            "mid.yaml",
            "extends: ../top.yaml\nsource: !include ../frag.yaml\nother: !include absent.yaml\n",
        );
        write(dir.path(), "top.yaml", "extends: sub/mid.yaml\n");
        let entry = write(dir.path(), "entry.yaml", "extends:\n  - sub/mid.yaml\n");
        let deps = dependencies(&entry);
        let names: Vec<String> = deps
            .iter()
            .map(|p| p.strip_prefix(dir.path()).unwrap().display().to_string())
            .collect();
        assert_eq!(names[0], "entry.yaml");
        for want in ["sub/mid.yaml", "top.yaml", "frag.yaml", "sub/absent.yaml"] {
            assert!(names.iter().any(|n| n == want), "{want} in {names:?}");
        }
        // The cycle (mid -> top -> mid) terminates with each file listed once.
        assert_eq!(names.iter().filter(|n| *n == "sub/mid.yaml").count(), 1);
    }

    /// `link/../x` through a symlink reaches the parent of the link's target,
    /// not `link`'s own parent: the real file is listed so its edits are seen.
    #[cfg(unix)]
    #[test]
    fn dependencies_list_the_real_file_behind_a_symlinked_dot_dot() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("real/inner")).unwrap();
        std::fs::write(root.join("real/base.yaml"), "version: 1\n").unwrap();
        std::os::unix::fs::symlink(root.join("real/inner"), root.join("link")).unwrap();
        let entry = root.join("entry.yaml");
        std::fs::write(&entry, "extends: link/../base.yaml\nversion: 1\n").unwrap();
        let deps = dependencies(&entry);
        assert!(
            deps.contains(&root.join("real/base.yaml")),
            "the file the path really reaches is watched: {deps:?}"
        );
    }

    #[test]
    fn dependencies_fall_back_to_a_line_scan_when_a_file_does_not_parse() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.yaml",
            "x: [unclosed\nextends: deeper.yaml\n",
        );
        let entry = write(dir.path(), "entry.yaml", "extends: base.yaml\n");
        let deps = dependencies(&entry);
        assert!(deps.iter().any(|p| p.ends_with("deeper.yaml")), "{deps:?}");
    }

    #[test]
    fn fast_path_returns_raw_text_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let body = "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n";
        let p = write(dir.path(), "p.yaml", body);
        let out = compose(&p, None).unwrap();
        assert_eq!(
            out, body,
            "no directives + no profile must be byte-identical"
        );
    }

    #[test]
    fn single_extends_child_wins_and_base_keys_survive() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.yaml",
            "version: 1\npipeline:\n  source: { type: csv, config: { path: BASE.csv } }\n  sink: { type: jsonl, config: { path: base.jsonl } }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: ./base.yaml\npipeline:\n  source: { config: { path: APP.csv } }\n",
        );
        let text = compose(&app, None).unwrap();
        let v: JsonValue = crate::yaml::from_str(&text).unwrap();
        assert_eq!(v["pipeline"]["source"]["config"]["path"], "APP.csv"); // child wins
        assert_eq!(v["pipeline"]["sink"]["config"]["path"], "base.jsonl"); // base survives
        assert!(v.get("extends").is_none(), "extends must be stripped");
    }

    #[test]
    fn extends_list_merges_left_to_right() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "a.yaml",
            "version: 1\npipeline: { transforms: [] }\nshared: { a: 1, both: \"from-a\" }\n",
        );
        write(dir.path(), "b.yaml", "shared: { b: 2, both: \"from-b\" }\n");
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: [./a.yaml, ./b.yaml]\nshared: { c: 3 }\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(v["shared"]["a"], 1);
        assert_eq!(v["shared"]["b"], 2);
        assert_eq!(v["shared"]["c"], 3);
        assert_eq!(
            v["shared"]["both"], "from-b",
            "later base wins over earlier"
        );
    }

    #[test]
    fn profile_overlay_beats_extended_base() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.yaml",
            "version: 1\npipeline:\n  sink: { type: jsonl, config: { path: base.jsonl } }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: ./base.yaml\nprofiles:\n  prod:\n    pipeline:\n      sink: { config: { path: prod.jsonl } }\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, Some("prod")).unwrap()).unwrap();
        assert_eq!(v["pipeline"]["sink"]["config"]["path"], "prod.jsonl");
        assert!(v.get("profiles").is_none(), "profiles must be stripped");
    }

    #[test]
    fn profiles_stripped_when_no_profile_selected() {
        let dir = tempfile::tempdir().unwrap();
        let p = write(
            dir.path(),
            "p.yaml",
            "version: 1\npipeline:\n  sink: { type: jsonl, config: { path: base.jsonl } }\nprofiles:\n  prod: { pipeline: { sink: { config: { path: prod.jsonl } } } }\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&p, None).unwrap()).unwrap();
        assert_eq!(v["pipeline"]["sink"]["config"]["path"], "base.jsonl");
        assert!(v.get("profiles").is_none());
    }

    #[test]
    fn malformed_profiles_fail_with_or_without_selection() {
        let dir = tempfile::tempdir().unwrap();
        for (name, body, expected) in [
            ("p.yaml", "profiles: null\n", "`profiles` must be a mapping"),
            (
                "p.yaml",
                "profiles: { prod: [], dev: {} }\n",
                "each entry in `profiles` must be a mapping",
            ),
            (
                "p.yaml",
                r#""\u0070rofiles": []"#,
                "`profiles` must be a mapping",
            ),
            (
                "p.json",
                r#"{"\u0070rofiles":[]}"#,
                "`profiles` must be a mapping",
            ),
        ] {
            let p = write(dir.path(), name, body);
            for profile in [None, Some("dev"), Some("prod")] {
                let err = compose(&p, profile).unwrap_err();
                assert!(
                    matches!(err, CliError::ParseConfig { path, message }
                        if path == p && message == expected),
                    "{name} with profile {profile:?} must report the malformed catalog"
                );
            }
        }
    }

    #[test]
    fn a_child_cannot_hide_a_malformed_base_profile() {
        let dir = tempfile::tempdir().unwrap();
        let base = write(dir.path(), "base.yaml", "profiles: { prod: null }\n");
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: base.yaml\nprofiles: { prod: {} }\n",
        );
        assert!(matches!(
            compose(&app, None),
            Err(CliError::ParseConfig { path, .. }) if path == base
        ));
    }

    #[test]
    fn valid_profile_overrides_merge_across_documents() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.yaml",
            "profiles: { prod: { name: base, pipeline: { transforms: [] } } }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: base.yaml\nprofiles: { prod: { name: child } }\n",
        );
        let merged: JsonValue =
            crate::yaml::from_str(&compose(&app, Some("prod")).unwrap()).unwrap();
        assert_eq!(
            merged,
            serde_json::json!({"name": "child", "pipeline": {"transforms": []}})
        );
    }

    #[test]
    fn unknown_profile_errors_with_known_list() {
        let dir = tempfile::tempdir().unwrap();
        let p = write(
            dir.path(),
            "p.yaml",
            "version: 1\nprofiles:\n  dev: {}\n  prod: {}\npipeline: {}\n",
        );
        match compose(&p, Some("staging")).unwrap_err() {
            CliError::UnknownProfile { name, known } => {
                assert_eq!(name, "staging");
                assert!(known.contains(&"dev".to_string()) && known.contains(&"prod".to_string()));
            }
            other => panic!("expected UnknownProfile, got {other:?}"),
        }
    }

    #[test]
    fn missing_extends_base_errors() {
        let dir = tempfile::tempdir().unwrap();
        let app = write(dir.path(), "app.yaml", "extends: ./nope.yaml\nversion: 1\n");
        assert!(matches!(
            compose(&app, None).unwrap_err(),
            CliError::IncludeNotFound { .. }
        ));
    }

    #[test]
    fn extends_cycle_errors() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.yaml", "extends: ./b.yaml\nversion: 1\n");
        write(dir.path(), "b.yaml", "extends: ./a.yaml\nversion: 1\n");
        let a = dir.path().join("a.yaml");
        assert!(matches!(
            compose(&a, None).unwrap_err(),
            CliError::CompositionCycle { .. }
        ));
    }

    #[test]
    fn diamond_extends_does_not_false_trigger_cycle() {
        // app extends [b, c]; both b and c extend d. d is reached twice on
        // different branches — that is NOT a cycle.
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "d.yaml",
            "version: 1\nshared: { from_d: true }\n",
        );
        write(
            dir.path(),
            "b.yaml",
            "extends: ./d.yaml\nshared: { from_b: true }\n",
        );
        write(
            dir.path(),
            "c.yaml",
            "extends: ./d.yaml\nshared: { from_c: true }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: [./b.yaml, ./c.yaml]\nshared: { from_app: true }\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(v["shared"]["from_d"], true);
        assert_eq!(v["shared"]["from_b"], true);
        assert_eq!(v["shared"]["from_c"], true);
        assert_eq!(v["shared"]["from_app"], true);
    }

    #[test]
    fn missing_base_after_successful_base_errors() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "good.yaml", "version: 1\n");
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: [./good.yaml, ./nope.yaml]\n",
        );
        assert!(matches!(
            compose(&app, None).unwrap_err(),
            CliError::IncludeNotFound { .. }
        ));
    }

    #[test]
    fn self_extends_is_a_cycle() {
        let dir = tempfile::tempdir().unwrap();
        let a = write(dir.path(), "a.yaml", "extends: ./a.yaml\nversion: 1\n");
        assert!(matches!(
            compose(&a, None).unwrap_err(),
            CliError::CompositionCycle { .. }
        ));
    }

    #[test]
    fn json_composition_rejects_duplicates_within_each_document() {
        let dir = tempfile::tempdir().unwrap();
        let base = write(dir.path(), "base.json", r#"{"pipeline":{},"name":"base"}"#);
        let child = write(
            dir.path(),
            "child.json",
            r#"{"extends":"base.json","name":"child"}"#,
        );
        let composed = compose(&child, None).unwrap();
        let value: JsonValue = serde_json::from_str(&composed).unwrap();
        assert_eq!(value["name"], "child");

        std::fs::write(&base, r#"{"pipeline":{},"name":"base","name":"other"}"#).unwrap();
        assert!(matches!(compose(&child, None).unwrap_err(),
            CliError::ParseConfig { path, message }
                if path == base && message == "duplicate JSON object key"));
        assert!(matches!(compose_preview(&base, None).unwrap_err(),
            CliError::ParseConfig { path, message }
                if path == base && message == "duplicate JSON object key"));
    }

    #[test]
    fn yaml_can_extend_json_base() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.json",
            "{ \"version\": 1, \"pipeline\": { \"sink\": { \"type\": \"jsonl\", \"config\": { \"path\": \"base.jsonl\" } } } }",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: ./base.json\npipeline:\n  source: { type: csv, config: { path: a.csv } }\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(v["pipeline"]["sink"]["config"]["path"], "base.jsonl");
        assert_eq!(v["pipeline"]["source"]["config"]["path"], "a.csv");
    }

    #[test]
    fn include_substitutes_at_nested_map_position() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "auth.yaml",
            "type: bearer\nconfig: { token: T }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "version: 1\npipeline:\n  source:\n    type: rest\n    config: { base_url: https://x }\n    auth: !include ./auth.yaml\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(v["pipeline"]["source"]["auth"]["type"], "bearer");
        assert_eq!(v["pipeline"]["source"]["auth"]["config"]["token"], "T");
    }

    #[test]
    fn include_substitutes_a_sequence_fragment() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "tx.yaml",
            "- { type: flatten }\n- { type: redact, config: { fields: [ssn] } }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n  transforms: !include ./tx.yaml\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(v["pipeline"]["transforms"][0]["type"], "flatten");
        assert_eq!(v["pipeline"]["transforms"][1]["type"], "redact");
    }

    #[test]
    fn include_combined_with_extends() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "base.yaml",
            "version: 1\npipeline:\n  sink: { type: jsonl, config: { path: base.jsonl } }\n",
        );
        write(
            dir.path(),
            "src.yaml",
            "type: csv\nconfig: { path: from-include.csv }\n",
        );
        let app = write(
            dir.path(),
            "app.yaml",
            "extends: ./base.yaml\npipeline:\n  source: !include ./src.yaml\n",
        );
        let v: JsonValue = crate::yaml::from_str(&compose(&app, None).unwrap()).unwrap();
        assert_eq!(
            v["pipeline"]["source"]["config"]["path"],
            "from-include.csv"
        );
        assert_eq!(v["pipeline"]["sink"]["config"]["path"], "base.jsonl");
    }

    #[test]
    fn include_non_string_payload_errors() {
        let dir = tempfile::tempdir().unwrap();
        let app = write(
            dir.path(),
            "app.yaml",
            "version: 1\nbad: !include { not: a-path }\n",
        );
        assert!(matches!(
            compose(&app, None).unwrap_err(),
            CliError::BadInclude { .. }
        ));
    }

    #[test]
    fn include_missing_file_errors() {
        let dir = tempfile::tempdir().unwrap();
        let app = write(
            dir.path(),
            "app.yaml",
            "version: 1\nx: !include ./nope.yaml\n",
        );
        assert!(matches!(
            compose(&app, None).unwrap_err(),
            CliError::IncludeNotFound { .. }
        ));
    }

    #[test]
    fn include_cycle_errors() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.yaml", "x: !include ./b.yaml\n");
        write(dir.path(), "b.yaml", "y: !include ./a.yaml\n");
        let a = dir.path().join("a.yaml");
        assert!(matches!(
            compose(&a, None).unwrap_err(),
            CliError::CompositionCycle { .. }
        ));
    }

    #[test]
    fn cross_mechanism_extends_include_cycle_errors() {
        // `a extends b`, `b !includes a` — the extends and include stacks are
        // shared, so the loop surfaces as a CompositionCycle (not a confusing
        // leftover-key parse error or an infinite loop).
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.yaml", "extends: ./b.yaml\nversion: 1\n");
        write(dir.path(), "b.yaml", "x: !include ./a.yaml\n");
        let a = dir.path().join("a.yaml");
        assert!(matches!(
            compose(&a, None).unwrap_err(),
            CliError::CompositionCycle { .. }
        ));
    }

    #[test]
    fn dependencies_read_json_documents_and_scan_text_that_does_not_parse() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "base.yaml", "path: a.csv\n");
        write(dir.path(), "second.yaml", "path: b.csv\n");
        // A JSON entry: a string `extends`.
        let one = write(dir.path(), "one.json", r#"{"extends": "base.yaml"}"#);
        let names = |deps: Vec<PathBuf>| -> Vec<String> {
            deps.iter()
                .map(|p| p.strip_prefix(dir.path()).unwrap().display().to_string())
                .collect()
        };
        assert_eq!(names(dependencies(&one)), vec!["one.json", "base.yaml"]);
        // A JSON entry: an array `extends`, non-strings ignored.
        let many = write(
            dir.path(),
            "many.json",
            r#"{"extends": ["base.yaml", 3, "second.yaml"]}"#,
        );
        assert_eq!(
            names(dependencies(&many)),
            vec!["many.json", "base.yaml", "second.yaml"]
        );
        // A JSON document with no `extends` names nothing.
        let none = write(dir.path(), "none.json", r#"{"extends": 7}"#);
        assert_eq!(names(dependencies(&none)), vec!["none.json"]);
        // YAML that does not parse falls back to the line scan.
        let broken = write(
            dir.path(),
            "broken.yaml",
            "extends: base.yaml\nbad: [unclosed\n",
        );
        assert_eq!(
            names(dependencies(&broken)),
            vec!["broken.yaml", "base.yaml"]
        );
        // An unknown extension has no format: scanned as text too.
        let odd = write(dir.path(), "odd.cfg", "extends: second.yaml\n");
        assert_eq!(names(dependencies(&odd)), vec!["odd.cfg", "second.yaml"]);
    }
}
