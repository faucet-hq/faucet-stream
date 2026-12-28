mod scan;

use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::io;

#[derive(Deserialize)]
struct Input {
    cfg: BTreeMap<String, BTreeSet<String>>,
    tests: Vec<TestTarget>,
}

#[derive(Deserialize)]
struct TestTarget {
    path: String,
    features: BTreeSet<String>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Input = serde_json::from_reader(io::stdin().lock())?;
    let mut evidence = BTreeMap::new();
    for test in input.tests {
        let source = std::fs::read_to_string(&test.path)?;
        let calls = scan::calls(&source, &input.cfg, &test.features)
            .map_err(|error| format!("{}: {error}", test.path))?;
        evidence.insert(test.path, calls);
    }
    serde_json::to_writer(io::stdout().lock(), &evidence)?;
    Ok(())
}
