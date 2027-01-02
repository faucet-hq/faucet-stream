//! Run-history input for `faucet status`: the runs a run-history store
//! (`faucet serve`, a config's `catalog:` store) recorded for a pipeline.

use super::HistoryRun;
use crate::serve::history::{ListFilter, RunHistory, RunRecord};

/// How many recent runs to read.
pub const HISTORY_LIMIT: usize = 200;

pub use super::active::ActiveRun;

/// Flatten run records (newest first) into per-row runs, plus the runs still
/// in flight.
pub fn from_records(records: &[RunRecord]) -> (Vec<HistoryRun>, Vec<ActiveRun>) {
    let mut runs = Vec::new();
    let mut active = Vec::new();
    for r in records {
        if !r.status.is_terminal() {
            active.push(ActiveRun {
                run_id: r.run_id.clone(),
                selection: r.selection.clone(),
            });
            continue;
        }
        let at = r.finished_at.or(r.started_at).unwrap_or(r.submitted_at);
        for inv in &r.invocations {
            if inv.parent_record_key.is_some() || inv.skipped {
                continue;
            }
            runs.push(HistoryRun {
                run_id: inv.run_id.clone().unwrap_or_else(|| r.run_id.clone()),
                row: inv.row_id.clone(),
                at,
                records: inv.records_written as u64,
                error: inv
                    .error
                    .as_deref()
                    .map(crate::pipeline_state::outcome::scrub_error),
            });
        }
    }
    (runs, active)
}

/// How many pages `faucet status` reads of each of the two queries for one
/// pipeline's runs.
const MAX_PAGES: usize = 50;

/// Whether a run record belongs to `pipeline`: its `pipeline` label (set by
/// `faucet serve` on submit), else its run name.
pub fn belongs_to(r: &RunRecord, pipeline: &str) -> bool {
    match r.labels.get(crate::serve::runner::LABEL_PIPELINE) {
        Some(p) => p == pipeline,
        None => r.name.as_deref() == Some(pipeline),
    }
}

/// Read the recent runs recorded under `pipeline`.
pub async fn read(
    store: &dyn RunHistory,
    pipeline: &str,
) -> Result<(Vec<HistoryRun>, Vec<ActiveRun>), String> {
    read_scoped(store, pipeline, None).await
}

/// Read the recent runs recorded under `pipeline`; with `tenant`, only that
/// tenant's runs (#789 SERVE-31).
pub async fn read_scoped(
    store: &dyn RunHistory,
    pipeline: &str,
    tenant: Option<&str>,
) -> Result<(Vec<HistoryRun>, Vec<ActiveRun>), String> {
    // Both ways a run belongs to the pipeline are pushed into the store
    // (G-CLI-OTHER-B-L7): the `pipeline` label the server sets on submit, and
    // the run name for records without that label. A busy server's other
    // pipelines' runs are never read, and paging stops as soon as this
    // pipeline's recent history is collected.
    let by_label = crate::serve::history::labels::LabelFilter {
        key: crate::serve::runner::LABEL_PIPELINE.to_string(),
        value: Some(pipeline.to_string()),
    };
    let mut mine = collect(
        store,
        ListFilter {
            labels: vec![by_label],
            ..scope(tenant)
        },
        pipeline,
    )
    .await?;
    let named = collect(
        store,
        ListFilter {
            name: Some(pipeline.to_string()),
            ..scope(tenant)
        },
        pipeline,
    )
    .await?;
    let seen: std::collections::HashSet<String> = mine.iter().map(|r| r.run_id.clone()).collect();
    mine.extend(named.into_iter().filter(|r| !seen.contains(&r.run_id)));
    mine.sort_by(|a, b| {
        b.submitted_at
            .cmp(&a.submitted_at)
            .then_with(|| b.run_id.cmp(&a.run_id))
    });
    mine.truncate(HISTORY_LIMIT);
    Ok(from_records(&mine))
}

fn scope(tenant: Option<&str>) -> ListFilter {
    ListFilter {
        limit: HISTORY_LIMIT,
        tenant: tenant.map(str::to_string),
        ..Default::default()
    }
}

/// Page through `filter`'s runs (newest first), keeping those that belong to
/// `pipeline`, until `HISTORY_LIMIT` are collected or the pages run out.
async fn collect(
    store: &dyn RunHistory,
    filter: ListFilter,
    pipeline: &str,
) -> Result<Vec<RunRecord>, String> {
    let mut mine: Vec<RunRecord> = Vec::new();
    let mut cursor = None;
    for _ in 0..MAX_PAGES {
        let page = store
            .list(&ListFilter {
                cursor: cursor.take(),
                ..filter.clone()
            })
            .await
            .map_err(|e| e.to_string())?;
        mine.extend(page.runs.into_iter().filter(|r| belongs_to(r, pipeline)));
        match page.next_cursor {
            Some(next) if mine.len() < HISTORY_LIMIT => cursor = Some(next),
            _ => break,
        }
    }
    Ok(mine)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::{InvocationRecord, RunStatus};
    use chrono::Utc;

    fn record(id: &str, status: RunStatus, invs: Vec<InvocationRecord>) -> RunRecord {
        let mut r = RunRecord::queued(
            id.into(),
            Some("p".into()),
            Default::default(),
            None,
            Utc::now(),
        );
        r.status = status;
        r.invocations = invs;
        r
    }

    fn inv(row: &str, error: Option<&str>, parent: Option<&str>) -> InvocationRecord {
        InvocationRecord {
            row_id: row.into(),
            parent_record_key: parent.map(str::to_owned),
            run_id: None,
            records_written: 4,
            duration_ms: 1,
            error: error.map(str::to_owned),
            usage: None,
            batches: None,
            source_lag: None,
            rows: None,
            skipped: false,
            status: None,
            feed_error: None,
            dataset: None,
        }
    }

    /// A pipeline's runs behind more than one page of other pipelines' runs
    /// are still found (#789 CLI-167).
    #[tokio::test]
    async fn reads_past_other_pipelines_runs() {
        let store =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(3600));
        let base = Utc::now() - chrono::Duration::hours(1);
        let mut mine = record("mine", RunStatus::Completed, vec![inv("a", None, None)]);
        mine.submitted_at = base;
        store.upsert(&mine).await.unwrap();
        for i in 0..(HISTORY_LIMIT + 20) {
            let mut other = RunRecord::queued(
                format!("o{i}"),
                Some("other".into()),
                Default::default(),
                None,
                base + chrono::Duration::seconds(i as i64 + 1),
            );
            other.status = RunStatus::Completed;
            store.upsert(&other).await.unwrap();
        }
        let (runs, _) = read(&store, "p").await.unwrap();
        assert_eq!(runs.len(), 1, "{runs:?}");
    }

    /// G-CLI-OTHER-B-L7: labelled runs, unlabelled runs named after the
    /// pipeline and a same-named run labelled for another pipeline are sorted
    /// out by the store filters; the result is newest first and deduplicated.
    #[tokio::test]
    async fn finds_labelled_and_named_runs_and_not_another_pipelines() {
        let store =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(3600));
        let base = Utc::now() - chrono::Duration::hours(1);
        let mk = |id: &str, name: &str, label: Option<&str>, at: i64| {
            let mut r = RunRecord::queued(
                id.into(),
                Some(name.into()),
                Default::default(),
                None,
                base + chrono::Duration::seconds(at),
            );
            if let Some(l) = label {
                r.labels.insert("pipeline".into(), l.into());
            }
            r.status = RunStatus::Completed;
            r.invocations = vec![inv("a", None, None)];
            r
        };
        for r in [
            mk("labelled", "run-1", Some("p"), 1),
            mk("both", "p", Some("p"), 2),
            mk("named", "p", None, 3),
            mk("renamed-away", "p", Some("other"), 4),
            mk("elsewhere", "x", Some("other"), 5),
        ] {
            store.upsert(&r).await.unwrap();
        }
        let (runs, _) = read(&store, "p").await.unwrap();
        let ids: Vec<&str> = runs.iter().map(|r| r.run_id.as_str()).collect();
        assert_eq!(ids, vec!["named", "both", "labelled"]);
    }

    #[test]
    fn flattens_terminal_runs_and_collects_active_ones() {
        let recs = vec![
            record("r3", RunStatus::Running, vec![]),
            record(
                "r2",
                RunStatus::Failed,
                vec![inv("a", Some("boom"), None), inv("kid", None, Some("7"))],
            ),
            record("r1", RunStatus::Completed, vec![inv("a", None, None)]),
        ];
        let (runs, active) = from_records(&recs);
        let ids: Vec<&str> = active.iter().map(|a| a.run_id.as_str()).collect();
        assert_eq!(ids, vec!["r3"]);
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].error.as_deref(), Some("boom"));
        assert_eq!(runs[1].run_id, "r1");
    }

    #[test]
    fn runs_belong_by_label_then_name() {
        let mut r = record("x", RunStatus::Completed, vec![]);
        assert!(belongs_to(&r, "p"), "named p, no label");
        r.labels.insert("pipeline".into(), "q".into());
        assert!(!belongs_to(&r, "p"));
        assert!(belongs_to(&r, "q"));
    }

    #[tokio::test]
    async fn reads_a_store() {
        let store =
            crate::serve::history::memory::MemoryHistory::new(std::time::Duration::from_secs(3600));
        let (runs, active) = read(&store, "p").await.unwrap();
        assert!(runs.is_empty() && active.is_empty());
    }
}
