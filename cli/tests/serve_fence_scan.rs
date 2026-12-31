//! Source scan (#1168): the cluster claim paths reach the history's fenced
//! methods only through claim tokens. `Fence::Unclaimed` is for single-server
//! rows and never appears in the claim loop or the runner; every fenced shard
//! call passes a `Fence` built from the claim.

fn production(path: &str) -> String {
    let full = format!("{}/src/serve/{path}", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&full).unwrap();
    // Everything before the unit-test module.
    match text.find("\nmod tests {") {
        Some(i) => text[..i].to_string(),
        None => text,
    }
}

#[test]
fn the_claim_paths_never_use_an_unclaimed_fence() {
    for file in ["cluster.rs", "runner.rs", "registry.rs", "server.rs"] {
        let src = production(file);
        assert!(
            !src.contains("Fence::Unclaimed"),
            "{file} builds an unclaimed fence; cluster paths must present their claim token"
        );
    }
}

#[test]
fn every_fenced_call_carries_a_fence() {
    // method name -> how its fence argument must be spelled.
    let methods = [
        "start_shard(",
        "finalize_shard(",
        "finalize_shard_with(",
        "release_shard(",
        "finalize_status_owned(",
    ];
    for file in ["cluster.rs", "runner.rs"] {
        let src = production(file);
        for method in methods {
            for (at, _) in src.match_indices(&format!(".{method}")) {
                let rest = &src[at..];
                let call = &rest[..rest.find(".await").unwrap_or(rest.len().min(400))];
                assert!(
                    call.contains("Fence::Claimed") || call.contains("fence"),
                    "{file}: `.{method}` is called without a claim fence: {call}"
                );
            }
        }
    }
}

#[test]
fn whole_run_writes_present_the_claimed_record() {
    // start/finalize/release of a run read the fence from the record's claim,
    // so the cluster paths must hand the claimed record (`own` / `rec`), never
    // a record re-read from the history.
    let runner = production("runner.rs");
    for needle in ["start_owned(&own)", "release_owned(own)"] {
        assert!(
            runner.contains(needle),
            "runner.rs no longer calls {needle}"
        );
    }
}
