//! Load-time cycle check for `dataset_updated` triggers (#1184, `catalog`
//! feature). Best effort: it uses the datasets each target pipeline last
//! wrote, as the catalog recorded them, so it sees a loop only once the
//! pipelines have run. A target whose name or last datasets are unknown
//! passes; the run-time `max_chain_depth` guard catches what this cannot.
//!
//! A trigger `T` leads to a trigger `U` when a dataset the target of `T`
//! writes is one `U` watches. A cycle in that graph (including `T` leading
//! to itself) would start runs forever, so it is refused at startup with the
//! cycle named.

use super::compiled::CompiledTriggers;
use super::dataset_state::Params;
use super::spec::PipelineRef;
use crate::serve::history::RunHistory;
use std::collections::{BTreeMap, BTreeSet};

/// One `dataset_updated` trigger as the check sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub name: String,
    /// The dataset ids it watches.
    pub watches: BTreeSet<String>,
    /// The name of the pipeline it runs, when known.
    pub target: Option<String>,
}

/// The first cycle among `nodes`, as the trigger names around it (the first
/// name repeated at the end), given each pipeline's last written datasets.
/// `None` when there is none.
pub fn find_cycle(
    nodes: &[Node],
    writes: &BTreeMap<String, BTreeSet<String>>,
) -> Option<Vec<String>> {
    // Edges: i -> j when what i's target writes is watched by j.
    let edges: Vec<Vec<usize>> = nodes
        .iter()
        .map(|from| {
            let Some(out) = from.target.as_ref().and_then(|t| writes.get(t)) else {
                return Vec::new();
            };
            nodes
                .iter()
                .enumerate()
                .filter(|(_, to)| to.watches.iter().any(|w| out.contains(w)))
                .map(|(j, _)| j)
                .collect()
        })
        .collect();
    // Depth-first search with colours; a back edge closes a cycle.
    #[derive(Clone, Copy, PartialEq)]
    enum Colour {
        White,
        Grey,
        Black,
    }
    fn visit(
        i: usize,
        edges: &[Vec<usize>],
        colour: &mut [Colour],
        path: &mut Vec<usize>,
    ) -> Option<Vec<usize>> {
        colour[i] = Colour::Grey;
        path.push(i);
        for &j in &edges[i] {
            match colour[j] {
                Colour::Grey => {
                    let start = path.iter().position(|&p| p == j).unwrap_or(0);
                    let mut cycle = path[start..].to_vec();
                    cycle.push(j);
                    return Some(cycle);
                }
                Colour::White => {
                    if let Some(c) = visit(j, edges, colour, path) {
                        return Some(c);
                    }
                }
                Colour::Black => {}
            }
        }
        path.pop();
        colour[i] = Colour::Black;
        None
    }
    let mut colour = vec![Colour::White; nodes.len()];
    for i in 0..nodes.len() {
        if colour[i] == Colour::White
            && let Some(c) = visit(i, &edges, &mut colour, &mut Vec::new())
        {
            return Some(c.into_iter().map(|k| nodes[k].name.clone()).collect());
        }
    }
    None
}

/// The pipeline name a trigger's config carries (`name:`), when it can be
/// read cheaply: an inline document, or a config file. A template target is
/// unknown here.
fn target_name(spec: &super::spec::TriggerSpec) -> Option<String> {
    let from_value =
        |v: &serde_json::Value| v.get("name").and_then(|n| n.as_str()).map(str::to_string);
    match spec.config.as_ref()? {
        PipelineRef::Inline(v) => from_value(v),
        PipelineRef::Path(p) => {
            let text = std::fs::read_to_string(p).ok()?;
            let doc: serde_json::Value = crate::yaml::from_str(&text).ok()?;
            from_value(&doc)
        }
    }
}

/// The `dataset_updated` triggers of `compiled`, as [`Node`]s.
pub fn nodes_of(compiled: &CompiledTriggers) -> Vec<Node> {
    compiled
        .triggers
        .iter()
        .filter(|t| t.spec.enabled)
        .filter_map(|t| {
            let p = Params::from_kind(&t.spec.kind)?;
            Some(Node {
                name: t.name().to_string(),
                watches: p.datasets.into_iter().collect(),
                target: target_name(&t.spec),
            })
        })
        .collect()
}

/// Edges (and writers) the catalog has not seen for this long are not
/// evidence of a loop any more: a pipeline that stopped writing a dataset
/// does not keep a trigger looping.
pub const EDGE_EVIDENCE_AGE: chrono::TimeDelta = chrono::TimeDelta::days(30);

/// The datasets each pipeline wrote, from catalog edges seen since `since`.
pub fn writes_from(
    edges: &[crate::serve::history::catalog::CatalogLineageEdge],
    since: chrono::DateTime<chrono::Utc>,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut writes: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for e in edges {
        if e.writers.is_empty() {
            if e.last_seen >= since {
                writes
                    .entry(e.pipeline.clone())
                    .or_default()
                    .insert(e.dst_id.clone());
            }
            continue;
        }
        for w in e.writers.iter().filter(|w| w.last_seen >= since) {
            writes
                .entry(w.pipeline.clone())
                .or_default()
                .insert(e.dst_id.clone());
        }
    }
    writes
}

/// Look for a loop between the `dataset_updated` triggers of `compiled`,
/// through the datasets their targets last wrote (the catalog's edges seen in
/// the last [`EDGE_EVIDENCE_AGE`]). The cycle is evidence, not proof (the
/// edges are history), so the caller warns, sets the gauge and lets the
/// run-time chain-depth and fire-rate guards enforce; an operator who wants
/// the old refusal passes `--refuse-trigger-loops`. `Err` is a catalog that
/// could not be read.
pub async fn check(
    history: &dyn RunHistory,
    compiled: &CompiledTriggers,
) -> Result<Option<Vec<String>>, String> {
    check_nodes(history, &nodes_of(compiled)).await
}

/// [`check`] over triggers already turned into [`Node`]s.
pub async fn check_nodes(
    history: &dyn RunHistory,
    nodes: &[Node],
) -> Result<Option<Vec<String>>, String> {
    if nodes.iter().all(|n| n.target.is_none()) || nodes.is_empty() {
        return Ok(None);
    }
    let edges = history
        .catalog_lineage(None, 0)
        .await
        .map_err(|e| format!("triggers: reading the catalog for the cycle check: {e}"))?;
    let writes = writes_from(&edges, chrono::Utc::now() - EDGE_EVIDENCE_AGE);
    Ok(find_cycle(nodes, &writes))
}

/// How often the catalog evidence is read again while the server runs.
pub const RECHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

/// Re-run the loop check every [`RECHECK_EVERY`] and keep the
/// `faucet_serve_dataset_trigger_loop_suspected` gauge in step: a loop that
/// only shows once the pipelines have run (the catalog learns edges as they
/// do) is flagged then, and one whose evidence ages out is cleared (#1190,
/// DSTRIG-M1). Logs on a change only. Ends with `shutdown`.
#[allow(clippy::disallowed_methods)] // a runtime timer, not a backend call
pub async fn recheck_loop(
    history: std::sync::Arc<dyn RunHistory>,
    nodes: Vec<Node>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut flagged: BTreeSet<String> = BTreeSet::new();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(RECHECK_EVERY) => {}
        }
        match check_nodes(&*history, &nodes).await {
            Ok(found) => {
                let now: BTreeSet<String> = found
                    .as_deref()
                    .map(|c| c.iter().take(c.len().saturating_sub(1)).cloned().collect())
                    .unwrap_or_default();
                if let Some(cycle) = found.as_deref()
                    && now != flagged
                {
                    tracing::warn!("{}; the run-time guards enforce", loop_message(cycle));
                }
                for n in now.difference(&flagged) {
                    super::metrics::loop_suspected(n, true);
                }
                for n in flagged.difference(&now) {
                    super::metrics::loop_suspected(n, false);
                }
                flagged = now;
            }
            Err(e) => tracing::warn!("{e}; the trigger-loop check was skipped"),
        }
    }
}

/// The message naming a suspected loop.
pub fn loop_message(cycle: &[String]) -> String {
    format!(
        "triggers: dataset_updated triggers form a loop: {} (each one's pipeline writes a \
         dataset the next watches, so runs would start forever). Break the chain, or point \
         one trigger at a dataset its own chain does not write",
        cycle.join(" -> ")
    )
}

#[cfg(test)]
mod tests {
    fn edge(
        pipeline: &str,
        dst: &str,
        seen_days_ago: i64,
    ) -> crate::serve::history::catalog::CatalogLineageEdge {
        let seen = chrono::Utc::now() - chrono::TimeDelta::days(seen_days_ago);
        serde_json::from_value(serde_json::json!({
            "src_id": "s", "dst_id": dst, "src_uri": "u", "dst_uri": "u",
            "pipeline": pipeline, "row": "r",
            "first_seen": seen, "last_seen": seen,
            "last_run_id": "x", "runs": 1, "last_records": 1
        }))
        .unwrap()
    }

    /// #1190 DSTRIG-M1: a stale edge is not evidence of a loop.
    #[test]
    fn edges_older_than_the_evidence_age_are_ignored() {
        let edges = [edge("p_a", "clean", 1), edge("p_b", "raw", 35)];
        let since = chrono::Utc::now() - EDGE_EVIDENCE_AGE;
        let w = writes_from(&edges, since);
        assert_eq!(w.get("p_a").map(|s| s.len()), Some(1));
        assert!(!w.contains_key("p_b"), "a 35-day-old edge is history");
        let nodes = [
            node("a", &["raw"], Some("p_a")),
            node("b", &["clean"], Some("p_b")),
        ];
        assert_eq!(find_cycle(&nodes, &w), None);
        let fresh = writes_from(&[edge("p_a", "clean", 1), edge("p_b", "raw", 2)], since);
        assert!(find_cycle(&nodes, &fresh).is_some());
    }

    use super::*;

    fn node(name: &str, watches: &[&str], target: Option<&str>) -> Node {
        Node {
            name: name.into(),
            watches: watches.iter().map(|w| w.to_string()).collect(),
            target: target.map(str::to_string),
        }
    }

    fn writes(pairs: &[(&str, &[&str])]) -> BTreeMap<String, BTreeSet<String>> {
        pairs
            .iter()
            .map(|(p, ds)| (p.to_string(), ds.iter().map(|d| d.to_string()).collect()))
            .collect()
    }

    #[test]
    fn a_chain_without_a_loop_passes() {
        let nodes = [
            node("a", &["raw"], Some("p_a")),
            node("b", &["clean"], Some("p_b")),
        ];
        let w = writes(&[("p_a", &["clean"]), ("p_b", &["report"])]);
        assert_eq!(find_cycle(&nodes, &w), None);
    }

    #[test]
    fn a_trigger_that_writes_what_it_watches_is_a_loop() {
        let nodes = [node("a", &["raw"], Some("p_a"))];
        let w = writes(&[("p_a", &["raw"])]);
        assert_eq!(find_cycle(&nodes, &w), Some(vec!["a".into(), "a".into()]));
    }

    #[test]
    fn a_loop_through_two_triggers_is_named() {
        let nodes = [
            node("a", &["x"], Some("p_a")),
            node("b", &["y"], Some("p_b")),
            node("c", &["z"], Some("p_c")),
        ];
        let w = writes(&[("p_a", &["y"]), ("p_b", &["x"]), ("p_c", &["x"])]);
        assert_eq!(
            find_cycle(&nodes, &w),
            Some(vec!["a".into(), "b".into(), "a".into()])
        );
    }

    #[test]
    fn an_unknown_target_or_unrecorded_pipeline_passes() {
        let nodes = [
            node("a", &["x"], None),
            node("b", &["x"], Some("never_ran")),
        ];
        assert_eq!(find_cycle(&nodes, &writes(&[("other", &["x"])])), None);
    }

    fn observation(
        uri: &str,
        role: crate::serve::history::catalog::DatasetRole,
    ) -> crate::serve::history::catalog::DatasetObservation {
        crate::serve::history::catalog::DatasetObservation {
            uri: uri.into(),
            kind: "csv".into(),
            role,
            schema: None,
            records: 1,
        }
    }

    async fn record_write(history: &dyn RunHistory, pipeline: &str, from: &str, to: &str) {
        use crate::serve::history::catalog::{CatalogUpdate, DatasetRole};
        history
            .catalog_record(&CatalogUpdate {
                run_id: format!("run-{pipeline}"),
                pipeline: pipeline.into(),
                row: "default".into(),
                recorded_at: chrono::Utc::now(),
                sources: vec![observation(from, DatasetRole::Source)],
                sink: observation(to, DatasetRole::Sink),
                column_lineage: None,
            })
            .await
            .unwrap();
    }

    /// Every loop gauge the recorder holds, by trigger. One snapshot: reading
    /// drains the recorder, so a second read would see zeroes.
    fn loop_gauges(
        snapshot: &metrics_util::debugging::Snapshotter,
    ) -> std::collections::BTreeMap<String, f64> {
        use metrics_util::debugging::DebugValue;
        snapshot
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| k.key().name() == "faucet_serve_dataset_trigger_loop_suspected")
            .filter_map(|(k, _, _, v)| {
                let t = k.key().labels().find(|l| l.key() == "trigger")?;
                match v {
                    DebugValue::Gauge(g) => Some((t.value().to_string(), g.into_inner())),
                    _ => None,
                }
            })
            .collect()
    }

    /// PR #1194 review (A-2, DSTRIG-M1): the loop check runs again while the
    /// server is up, flags a loop the catalog learns late, and ends with the
    /// shutdown token.
    #[tokio::test(start_paused = true)]
    async fn the_recheck_flags_a_loop_that_appears_and_clears_it() {
        use crate::serve::history::catalog::dataset_id;
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);

        let history: std::sync::Arc<dyn RunHistory> = std::sync::Arc::new(
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(60)),
        );
        let nodes = vec![
            node("a", &[&dataset_id("csv://x")], Some("p_a")),
            node("b", &[&dataset_id("csv://y")], Some("p_b")),
        ];
        let shutdown = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(recheck_loop(history.clone(), nodes, shutdown.clone()));

        // Let the loop register its first timer, then tick it: nothing is
        // known yet, so no loop.
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(RECHECK_EVERY + std::time::Duration::from_secs(1)).await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert!(loop_gauges(&snapshotter).is_empty());

        // The pipelines run and the catalog learns the edges.
        record_write(&*history, "p_a", "csv://x", "csv://y").await;
        record_write(&*history, "p_b", "csv://y", "csv://x").await;
        tokio::time::advance(RECHECK_EVERY + std::time::Duration::from_secs(1)).await;
        // The recorder's snapshot drains what it reads, so take one and keep it.
        let mut seen = std::collections::BTreeMap::new();
        for _ in 0..500 {
            seen.extend(loop_gauges(&snapshotter));
            if seen.len() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(seen.get("a").copied(), Some(1.0));
        assert_eq!(seen.get("b").copied(), Some(1.0));

        shutdown.cancel();
        task.await.unwrap();
    }
}
