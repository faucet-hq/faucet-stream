//! An object-store key or prefix that comes from a config is turned into a
//! path by `faucet_core::object_path`, never by `Path::from` (which
//! percent-encodes `%`, `#`, `[` … a second time, so the wire key is not the
//! configured one; audit FILES-M1). This scan fails on a non-literal
//! `…Path::from(x)` of an `object_store` path in any non-test source.

use std::fs;
use std::path::{Path, PathBuf};

/// Spellings of the `object_store` path type in this repo.
const SPELLINGS: &[&str] = &[
    "object_store::path::Path::from(",
    "ObjPath::from(",
    "ObjectPath::from(",
    "OPath::from(",
];

/// Files that legitimately build a path from a non-literal and why.
const ALLOWED: &[(&str, &str)] = &[
    (
        "crates/core/src/object_path.rs",
        "the helper's own fallback to the encoding constructor",
    ),
    (
        "crates/common/azure/src/backend.rs",
        "the legacy-name check builds the old encoded prefix on purpose",
    ),
];

fn rust_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name != "target" && name != "tests" && name != "examples" && name != "benches" {
                rust_sources(&path, out);
            }
        } else if name.ends_with(".rs") && name != "tests.rs" {
            out.push(path);
        }
    }
}

#[test]
fn no_object_key_is_built_with_path_from() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    rust_sources(&root.join("crates"), &mut files);
    rust_sources(&root.join("cli/src"), &mut files);
    assert!(files.len() > 100, "the scan found no sources");
    let mut offenders = Vec::new();
    for file in files {
        let rel = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace("../", "");
        let rel = rel.trim_start_matches("./").to_string();
        if ALLOWED.iter().any(|(p, _)| rel.ends_with(p)) {
            continue;
        }
        let Ok(text) = fs::read_to_string(&file) else {
            continue;
        };
        // Only the production part of the file.
        let prod = text.split("#[cfg(test)]").next().unwrap_or(&text);
        for (n, line) in prod.lines().enumerate() {
            for spelling in SPELLINGS {
                if let Some(at) = line.find(spelling) {
                    let arg = &line[at + spelling.len()..];
                    if !arg.starts_with('"') {
                        offenders.push(format!("{rel}:{}: {}", n + 1, line.trim()));
                    }
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "use faucet_core::object_path(key) instead of Path::from for object keys:\n{}",
        offenders.join("\n")
    );
}
