//! `faucet fmt` — canonicalize a pipeline config (#387).
//!
//! A deterministic, idempotent config formatter — the config analogue of
//! `cargo fmt` / `terraform fmt`. It parses the file, rewrites every object with
//! a stable key order (a curated priority order for the well-known blocks, then
//! alphabetical for everything else), and re-serializes it. Running `fmt` twice
//! is always a no-op, so `--check` is a cheap CI gate for "is this config
//! normalized?".
//!
//! Canonicalization is a **pure** `serde_json::Value → serde_json::Value`
//! transform ([`canonicalize`]); the command layer only reads/writes files and
//! renders the `--check` diff.
//!
//! **Scope:** `fmt` formats the *literal* file — it does not resolve
//! `${env:…}` / `${file:…}` interpolation, apply `!include` / `extends`
//! composition, or drop schema defaults; `!include` tags are kept as written. Use `faucet validate --show-composed`
//! to see the composed result.
//!
//! **Comments are not preserved** — the config is parsed and re-serialized, the
//! same limitation `faucet migrate` documents.

use crate::cli::FmtArgs;
use crate::error::{CliError, CliResult};
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};

/// Execute the `fmt` subcommand.
pub async fn run(args: FmtArgs) -> CliResult<()> {
    let cwd = std::env::current_dir()?;
    let paths: Vec<PathBuf> = if args.configs.is_empty() {
        vec![
            crate::env_loader::discover_config_path(&cwd)
                .ok_or_else(|| CliError::Config("no config file found to format".into()))?,
        ]
    } else {
        args.configs.clone()
    };

    let mut not_canonical = 0usize;
    for path in &paths {
        let text = std::fs::read_to_string(path)
            .map_err(|e| CliError::Config(format!("cannot read '{}': {e}", path.display())))?;
        let format = ConfigFormat::from_path(path)?;
        let formatted = format.format(&text, path)?;

        if args.check {
            if formatted != text {
                not_canonical += 1;
                eprintln!("{}: not canonical", path.display());
                eprint!("{}", unified_diff(&text, &formatted));
            }
            continue;
        }

        if args.stdout {
            print!("{formatted}");
            continue;
        }

        if formatted == text {
            println!("{}: already formatted", path.display());
        } else {
            write_atomically(path, &formatted)?;
            println!("{}: formatted", path.display());
        }
    }

    if not_canonical > 0 {
        return Err(CliError::Config(format!(
            "{not_canonical} file{} not canonical; run `faucet fmt` to format",
            if not_canonical == 1 { "" } else { "s" }
        )));
    }
    Ok(())
}

/// The on-disk serialization of a config file.
#[derive(Clone, Copy)]
enum ConfigFormat {
    Yaml,
    Json,
}

impl ConfigFormat {
    fn from_path(path: &Path) -> CliResult<Self> {
        match path.extension().and_then(|e| e.to_str()) {
            Some("yaml") | Some("yml") => Ok(ConfigFormat::Yaml),
            Some("json") => Ok(ConfigFormat::Json),
            _ => Err(CliError::Config(format!(
                "unsupported config extension for '{}' (expected .yaml/.yml/.json)",
                path.display()
            ))),
        }
    }

    /// Parse, canonicalize and re-render. YAML goes through `crate::yaml`'s
    /// own value so tags (`!include path`) survive.
    fn format(self, text: &str, path: &Path) -> CliResult<String> {
        match self {
            ConfigFormat::Yaml => {
                let value: crate::yaml::Value = crate::yaml::from_str(text).map_err(|e| {
                    CliError::Config(format!("cannot parse '{}': {e}", path.display()))
                })?;
                crate::yaml::to_string(&canonicalize_yaml(value)).map_err(|e| {
                    CliError::Config(format!("cannot serialize '{}': {e}", path.display()))
                })
            }
            ConfigFormat::Json => self.render(&canonicalize(self.parse(text, path)?), path),
        }
    }

    fn parse(self, text: &str, path: &Path) -> CliResult<Value> {
        let err = |e: String| CliError::Config(format!("cannot parse '{}': {e}", path.display()));
        match self {
            ConfigFormat::Yaml => crate::yaml::from_str(text).map_err(|e| err(e.to_string())),
            ConfigFormat::Json => serde_json::from_str(text).map_err(|e| err(e.to_string())),
        }
    }

    fn render(self, value: &Value, path: &Path) -> CliResult<String> {
        let err =
            |e: String| CliError::Config(format!("cannot serialize '{}': {e}", path.display()));
        match self {
            ConfigFormat::Yaml => crate::yaml::to_string(value).map_err(|e| err(e.to_string())),
            ConfigFormat::Json => {
                let mut s = serde_json::to_string_pretty(value).map_err(|e| err(e.to_string()))?;
                s.push('\n');
                Ok(s)
            }
        }
    }
}

/// The canonical key order for the well-known config blocks. Keys appear in this
/// order at the front of their object; every other key follows alphabetically.
/// A single flat list works because these names are unambiguous across the nesting
/// levels they appear at (there is no top-level `type`, no connector-level
/// `version`, etc.).
const KEY_ORDER: &[&str] = &[
    // ── top level ────────────────────────────────────────────────────────────
    "kind",
    "requires_faucet",
    "version",
    "name",
    "vars",
    "params",
    "auth",
    "pipeline",
    "matrix",
    "execution",
    "selection",
    // ── pipeline children ──────────────────────────────────────────────────────
    "sources",
    "source",
    "sinks",
    "sink",
    "transforms",
    "state",
    // ── connector / matrix-row block children ──────────────────────────────────
    "id",
    "parent",
    "parent_key",
    "depends_on",
    "type",
    "ref",
    "status",
    "tags",
    "inherit_transforms",
    "config",
    "attributes",
    // ── remaining top-level blocks (kept deterministic, after the canonical set) ─
    "delivery",
    "resilience",
    "sla",
    "profiling",
    "policy",
    "reconcile",
    "verify",
    "rollback",
    "usage",
    "budget",
    "pool",
    "pool_override",
    "backfill",
    "mirror",
    "replication",
    "schedule",
    "notifications",
    "lineage",
    "catalog",
    "local_outputs",
    "metadata_columns",
    "profiles",
];

/// Rank of `key` in the canonical order, or `KEY_ORDER.len()` for any key not in
/// the list (which then sorts alphabetically after the ranked keys).
fn key_rank(key: &str) -> usize {
    KEY_ORDER
        .iter()
        .position(|k| *k == key)
        .unwrap_or(KEY_ORDER.len())
}

/// Rewrite `value` into canonical form: every object's keys are reordered by
/// (canonical rank, then name), recursively. Pure and idempotent — running it on
/// its own output is a no-op. Relies on `serde_json`'s `preserve_order` feature
/// (enabled by this crate) so the rebuilt insertion order survives serialization.
pub fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> =
                map.into_iter().map(|(k, v)| (k, canonicalize(v))).collect();
            entries.sort_by(|(a, _), (b, _)| key_rank(a).cmp(&key_rank(b)).then_with(|| a.cmp(b)));
            Value::Object(entries.into_iter().collect::<Map<String, Value>>())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonicalize).collect()),
        scalar => scalar,
    }
}

/// [`canonicalize`] over a YAML document, keeping tags (`!include`) intact.
fn canonicalize_yaml(value: crate::yaml::Value) -> crate::yaml::Value {
    use crate::yaml::Value as Y;
    match value {
        Y::Mapping(map) => {
            let mut entries: Vec<(Y, Y)> = map
                .into_iter()
                .map(|(k, v)| (k, canonicalize_yaml(v)))
                .collect();
            let name = |k: &Y| k.as_str().map(str::to_string).unwrap_or_default();
            entries.sort_by(|(a, _), (b, _)| {
                let (a, b) = (name(a), name(b));
                key_rank(&a).cmp(&key_rank(&b)).then_with(|| a.cmp(&b))
            });
            Y::Mapping(entries.into_iter().collect())
        }
        Y::Sequence(items) => Y::Sequence(items.into_iter().map(canonicalize_yaml).collect()),
        Y::Tagged(mut tagged) => {
            tagged.value = canonicalize_yaml(tagged.value);
            Y::Tagged(tagged)
        }
        scalar => scalar,
    }
}

/// Replace `path` with `contents` atomically: a sibling temp file renamed
/// over it, so an interrupted `fmt` never leaves a truncated config.
pub(crate) fn write_atomically(path: &Path, contents: &str) -> CliResult<()> {
    let fail =
        |e: std::io::Error| CliError::Config(format!("cannot write '{}': {e}", path.display()));
    // Rewrite a symlink's target, never the link itself.
    let target = std::fs::canonicalize(path).map_err(fail)?;
    let permissions = std::fs::metadata(&target).map_err(fail)?.permissions();
    let name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config");
    let tmp = target.with_file_name(format!(".{name}.{}.fmt-tmp", std::process::id()));
    let write = || -> std::io::Result<()> {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)?;
        file.set_permissions(permissions.clone())?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, &target)
    };
    write().map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        fail(e)
    })
}

/// A minimal LCS-based unified-ish line diff, used only to show what `--check`
/// would change. Lines present in both are context; removed lines are `-` and
/// added lines are `+`. Not a git-grade diff, but deterministic and enough to
/// point a reviewer at the reordering.
fn unified_diff(old: &str, new: &str) -> String {
    let all_a: Vec<&str> = old.lines().collect();
    let all_b: Vec<&str> = new.lines().collect();
    // The common head and tail are context and need no table (#1190
    // CLI-CMD-L13): a file that differs in a few lines costs a few lines.
    let head = all_a.iter().zip(&all_b).take_while(|(x, y)| x == y).count();
    let tail = all_a[head..]
        .iter()
        .rev()
        .zip(all_b[head..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let a = &all_a[head..all_a.len() - tail];
    let b = &all_b[head..all_b.len() - tail];
    let (n, m) = (a.len(), b.len());
    let mut out = String::new();
    for line in &all_a[..head] {
        out.push_str(&format!("  {line}\n"));
    }
    if n.saturating_mul(m) > MAX_DIFF_CELLS {
        // Too large for an exact diff: say so instead of allocating a table
        // sized by the input.
        out.push_str(&format!(
            "~ the files differ in {n} line(s) of the old and {m} of the new; too large to show line by line\n"
        ));
    } else {
        let mut lcs = vec![vec![0usize; m + 1]; n + 1];
        for i in (0..n).rev() {
            for j in (0..m).rev() {
                lcs[i][j] = if a[i] == b[j] {
                    lcs[i + 1][j + 1] + 1
                } else {
                    lcs[i + 1][j].max(lcs[i][j + 1])
                };
            }
        }
        let (mut i, mut j) = (0, 0);
        while i < n && j < m {
            if a[i] == b[j] {
                out.push_str(&format!("  {}\n", a[i]));
                i += 1;
                j += 1;
            } else if lcs[i + 1][j] >= lcs[i][j + 1] {
                out.push_str(&format!("- {}\n", a[i]));
                i += 1;
            } else {
                out.push_str(&format!("+ {}\n", b[j]));
                j += 1;
            }
        }
        while i < n {
            out.push_str(&format!("- {}\n", a[i]));
            i += 1;
        }
        while j < m {
            out.push_str(&format!("+ {}\n", b[j]));
            j += 1;
        }
    }
    for line in &all_a[all_a.len() - tail..] {
        out.push_str(&format!("  {line}\n"));
    }
    out
}

/// The most cells of the line-diff table built for the differing middle.
const MAX_DIFF_CELLS: usize = 4_000_000;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reorders_top_level_keys_canonically() {
        let v = json!({
            "matrix": [],
            "pipeline": { "sink": {}, "source": {} },
            "name": "demo",
            "version": 1,
        });
        let out = canonicalize(v);
        let keys: Vec<&String> = out.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["version", "name", "pipeline", "matrix"]);
        // Nested pipeline is reordered too: source before sink.
        let pk: Vec<&String> = out["pipeline"].as_object().unwrap().keys().collect();
        assert_eq!(pk, ["source", "sink"]);
    }

    #[test]
    fn connector_block_puts_type_before_config_and_sorts_rest() {
        let v = json!({
            "source": { "config": { "url": "x", "auth": {} }, "type": "rest", "status": "active" }
        });
        let out = canonicalize(v);
        let sk: Vec<&String> = out["source"].as_object().unwrap().keys().collect();
        assert_eq!(sk, ["type", "status", "config"]);
    }

    #[test]
    fn unknown_keys_sort_alphabetically_after_ranked_keys() {
        let v = json!({ "config": { "zebra": 1, "alpha": 2, "mango": 3 } });
        let out = canonicalize(v);
        let ck: Vec<&String> = out["config"].as_object().unwrap().keys().collect();
        assert_eq!(ck, ["alpha", "mango", "zebra"]);
    }

    #[test]
    fn canonicalize_is_idempotent() {
        let v = json!({
            "version": 1,
            "pipeline": { "sink": { "type": "jsonl", "config": { "b": 1, "a": 2 } },
                          "source": { "config": {}, "type": "rest" } },
            "name": "x",
        });
        let once = canonicalize(v);
        let twice = canonicalize(once.clone());
        assert_eq!(once, twice);
    }

    #[test]
    fn config_format_from_path() {
        assert!(matches!(
            ConfigFormat::from_path(Path::new("a.yaml")),
            Ok(ConfigFormat::Yaml)
        ));
        assert!(matches!(
            ConfigFormat::from_path(Path::new("a.json")),
            Ok(ConfigFormat::Json)
        ));
        assert!(ConfigFormat::from_path(Path::new("a.toml")).is_err());
    }

    #[test]
    fn render_yaml_is_byte_stable_across_two_passes() {
        let p = Path::new("f.yaml");
        let v = ConfigFormat::Yaml
            .parse(
                "pipeline:\n  sink: {}\n  source: {}\nname: d\nversion: 1\n",
                p,
            )
            .unwrap();
        let once = ConfigFormat::Yaml.render(&canonicalize(v), p).unwrap();
        let reparsed = ConfigFormat::Yaml.parse(&once, p).unwrap();
        let twice = ConfigFormat::Yaml
            .render(&canonicalize(reparsed), p)
            .unwrap();
        assert_eq!(once, twice, "fmt must be idempotent at the byte level");
        assert!(once.starts_with("version: 1"), "{once}");
    }

    /// YAML keeps `!include` tags and orders keys the same in every build;
    /// the write is atomic (#789 CLI-160).
    #[test]
    fn yaml_keeps_include_tags_and_orders_keys_in_any_build() {
        let p = Path::new("f.yaml");
        let text = "pipeline:\n  sink: !include sink.yaml\n  source: {type: csv}\nversion: 1\n";
        let once = ConfigFormat::Yaml.format(text, p).unwrap();
        assert!(once.contains("!include sink.yaml"), "{once}");
        assert!(once.starts_with("version: 1"), "{once}");
        assert!(
            once.find("source").unwrap() < once.find("sink").unwrap(),
            "{once}"
        );
        assert_eq!(ConfigFormat::Yaml.format(&once, p).unwrap(), once);
        let json = ConfigFormat::Json
            .format("{\"pipeline\": {}, \"version\": 1}", Path::new("f.json"))
            .unwrap();
        assert!(
            json.find("version").unwrap() < json.find("pipeline").unwrap(),
            "{json}"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.yaml");
        std::fs::write(&path, "old").unwrap();
        write_atomically(&path, "new\n").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new\n");
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            1,
            "no temp left"
        );
    }

    #[test]
    fn rewrite_reports_a_missing_file_and_a_failed_temp_write() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("absent.yaml");
        let err = write_atomically(&missing, "new\n").unwrap_err().to_string();
        assert!(
            err.contains("cannot write") && err.contains("absent.yaml"),
            "{err}"
        );

        let path = dir.path().join("c.yaml");
        std::fs::write(&path, "old").unwrap();
        let target = std::fs::canonicalize(&path).unwrap();
        let tmp = target.with_file_name(format!(".c.yaml.{}.fmt-tmp", std::process::id()));
        std::fs::write(&tmp, "squatter").unwrap();
        let err = write_atomically(&path, "new\n").unwrap_err().to_string();
        assert!(
            err.contains("cannot write") && err.contains("c.yaml"),
            "{err}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "old");
        assert!(
            !tmp.exists(),
            "the temp file is removed after a failed write"
        );
    }

    #[cfg(unix)]
    #[test]
    fn rewrite_keeps_the_file_mode_and_follows_symlinks() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real.yaml");
        std::fs::write(&real, "old").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.path().join("link.yaml");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        write_atomically(&link, "new\n").unwrap();

        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "the link survives"
        );
        assert_eq!(std::fs::read_to_string(&real).unwrap(), "new\n");
        let mode = std::fs::metadata(&real).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            2,
            "no temp left"
        );
    }

    #[test]
    fn a_huge_differing_middle_is_summarised_not_tabled() {
        let old: String = (0..3000).map(|i| format!("a{i}\n")).collect();
        let new: String = (0..3000).map(|i| format!("b{i}\n")).collect();
        let d = unified_diff(&format!("head\n{old}tail\n"), &format!("head\n{new}tail\n"));
        assert!(d.starts_with("  head\n"), "{}", &d[..40]);
        assert!(
            d.contains("~ the files differ in 3000 line(s)"),
            "summarised"
        );
        assert!(d.ends_with("  tail\n"));
        assert_eq!(unified_diff("a\nb\n", "a\nb\n"), "  a\n  b\n");
    }

    #[test]
    fn unified_diff_marks_added_and_removed_lines() {
        let d = unified_diff("a\nb\nc\n", "a\nx\nc\n");
        assert!(d.contains("- b"), "{d}");
        assert!(d.contains("+ x"), "{d}");
        assert!(d.contains("  a"), "{d}");
    }

    fn write_tmp(name: &str, body: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(name);
        std::fs::write(&path, body).expect("write");
        (dir, path)
    }

    const UNSORTED: &str = "name: demo\nversion: 1\npipeline:\n  sink: { type: jsonl, config: { path: o } }\n  source: { type: rest, config: {} }\n";

    #[tokio::test]
    async fn run_rewrites_file_in_place_and_is_idempotent() {
        let (_d, path) = write_tmp("f.yaml", UNSORTED);
        run(FmtArgs {
            configs: vec![path.clone()],
            check: false,
            stdout: false,
        })
        .await
        .unwrap();
        let after = std::fs::read_to_string(&path).unwrap();
        assert!(after.starts_with("version: 1"), "{after}");
        // Second pass leaves it byte-identical.
        run(FmtArgs {
            configs: vec![path.clone()],
            check: false,
            stdout: false,
        })
        .await
        .unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), after);
    }

    #[tokio::test]
    async fn run_check_fails_on_unsorted_passes_on_canonical() {
        let (_d, path) = write_tmp("f.yaml", UNSORTED);
        assert!(
            run(FmtArgs {
                configs: vec![path.clone()],
                check: true,
                stdout: false,
            })
            .await
            .is_err(),
            "--check must fail on a non-canonical file"
        );
        // Format it, then --check passes.
        run(FmtArgs {
            configs: vec![path.clone()],
            check: false,
            stdout: false,
        })
        .await
        .unwrap();
        run(FmtArgs {
            configs: vec![path],
            check: true,
            stdout: false,
        })
        .await
        .expect("--check passes on a canonical file");
    }

    #[tokio::test]
    async fn run_stdout_leaves_file_untouched() {
        let (_d, path) = write_tmp("f.yaml", UNSORTED);
        run(FmtArgs {
            configs: vec![path.clone()],
            check: false,
            stdout: true,
        })
        .await
        .unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), UNSORTED);
    }
}
