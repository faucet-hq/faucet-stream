//! The SQL Server CDC source against a scripted TDS endpoint: preflight, the
//! poll loop, change-stream failures and connection repair, without a server.

use std::collections::HashMap;
use std::time::Duration;

use faucet_common_mssql::{MssqlTls, MssqlTlsMode};
use faucet_conformance::tds::{Reply, TdsServer, TdsType, TdsValue};
use faucet_core::check::CheckContext;
use faucet_core::{CallContext, Source};
use faucet_source_mssql_cdc::{MssqlCdcSource, MssqlCdcSourceConfig};
use futures::TryStreamExt;
use serde_json::{Value, json};

const STATUS: &str = "is_cdc_enabled";
const CHANGE_TABLES: &str = "AS src_schema";
const BOUNDS: &str = "fn_cdc_get_min_lsn";
const CHANGES: &str = "fn_cdc_get_all_changes_dbo_t";
const LSN1: &str = "00000000000000000010";
const LSN2: &str = "00000000000000000020";

fn cfg(server: &TdsServer, extra: Value) -> MssqlCdcSourceConfig {
    let mut doc = json!({
        "connection_url": server.url(),
        "capture_instances": ["dbo_t"],
        "start_position": {"type": "earliest"},
        "idle_timeout": 1,
        "poll_interval": 1,
        "max_connections": 2,
    });
    for (k, v) in extra.as_object().unwrap() {
        doc[k] = v.clone();
    }
    let mut c: MssqlCdcSourceConfig = serde_json::from_value(doc).unwrap();
    c.connection.tls = MssqlTls {
        mode: MssqlTlsMode::Disable,
        ca_cert_path: None,
    };
    c
}

fn nv(cols: &[&str], rows: Vec<Vec<TdsValue>>) -> Reply {
    let cols: Vec<(&str, TdsType)> = cols.iter().map(|c| (*c, TdsType::NVarChar)).collect();
    Reply::rows(&cols, rows)
}

fn preflight(server: &TdsServer, enabled: i64) {
    server
        .on(
            STATUS,
            Reply::rows(
                &[("db", TdsType::NVarChar), ("enabled", TdsType::Int)],
                vec![vec!["sales".into(), TdsValue::Int(enabled)]],
            ),
        )
        .on(
            CHANGE_TABLES,
            nv(
                &["ci", "src_schema", "src_table"],
                vec![vec!["dbo_t".into(), "dbo".into(), "t".into()]],
            ),
        )
        .on(
            BOUNDS,
            nv(
                &["min_lsn", "max_lsn", "start_lsn"],
                vec![vec![LSN1.into(), LSN2.into(), LSN1.into()]],
            ),
        );
}

fn changes() -> Reply {
    Reply::rows(
        &[
            ("__faucet_lsn", TdsType::NVarChar),
            ("__faucet_seqval", TdsType::NVarChar),
            ("__$operation", TdsType::Int),
            ("id", TdsType::BigInt),
        ],
        vec![
            vec![LSN1.into(), LSN1.into(), TdsValue::Int(2), TdsValue::Int(1)],
            vec![LSN2.into(), LSN2.into(), TdsValue::Int(2), TdsValue::Int(2)],
        ],
    )
}

async fn pages(source: &MssqlCdcSource) -> Result<Vec<faucet_core::StreamPage>, String> {
    let ctx = HashMap::new();
    source
        .stream_pages(&ctx, 0)
        .try_collect()
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test]
async fn preflight_refuses_a_database_without_cdc_or_a_missing_instance() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 0);
    let err = MssqlCdcSource::new(cfg(&server, json!({})))
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("change data capture is not enabled"), "{err}");
    preflight(&server, 1);
    let err = MssqlCdcSource::new(cfg(&server, json!({"capture_instances": ["dbo_x"]})))
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.contains("not found in cdc.change_tables"), "{err}");
}

#[tokio::test]
async fn each_transaction_is_its_own_page() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, changes());
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    source.set_call_context(CallContext::new());
    source.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "p",
            "r",
            "mssql-cdc",
        ),
    ));
    let got = pages(&source).await.unwrap();
    let records: Vec<Value> = got.iter().flat_map(|p| p.records.clone()).collect();
    assert_eq!(records.len(), 2, "{got:?}");
    assert!(got.iter().all(|p| p.bookmark.is_some()));
    let caps = source.capabilities();
    assert!(caps.reports_lag() && caps.table_routing());

    // The aggregate sentinel collects every change into one trailing page.
    let source = MssqlCdcSource::new(cfg(&server, json!({"batch_size": 0})))
        .await
        .unwrap();
    assert_eq!(source.fetch_all().await.unwrap().len(), 2);
}

/// CDC-M1: small transactions are held and emitted as one page (under
/// `batch_size`) whose bookmark is the position after the LAST transaction;
/// the buffer is cut before the poll ends, so nothing is held across a wait.
#[tokio::test]
async fn small_transactions_coalesce_into_one_page_with_the_last_bookmark() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, changes());
    let source = MssqlCdcSource::new(cfg(&server, json!({"batch_size": 100})))
        .await
        .unwrap();
    let got = pages(&source).await.unwrap();
    let with_records: Vec<_> = got.iter().filter(|p| !p.records.is_empty()).collect();
    assert_eq!(with_records.len(), 1, "{got:?}");
    let page = with_records[0];
    let ids: Vec<i64> = page
        .records
        .iter()
        .map(|r| r["after"]["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![1, 2], "commit order is preserved");
    let mark = page.bookmark.as_ref().expect("a bookmark").to_string();
    assert!(
        mark.contains(LSN2),
        "the bookmark is the last transaction's: {mark}"
    );
    // Nothing is left behind the last page: every later page only carries a bookmark.
    let after = got.iter().skip_while(|p| p.records.is_empty()).skip(1);
    assert!(after.into_iter().all(|p| p.records.is_empty()));
}

/// With `batch_size: 1` each transaction is due at once: two pages, each with
/// its own transaction's bookmark, in commit order.
#[tokio::test]
async fn a_batch_size_of_one_keeps_a_page_per_transaction() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, changes());
    let source = MssqlCdcSource::new(cfg(&server, json!({"batch_size": 1})))
        .await
        .unwrap();
    let got = pages(&source).await.unwrap();
    let with_records: Vec<_> = got.iter().filter(|p| !p.records.is_empty()).collect();
    assert_eq!(with_records.len(), 2, "{got:?}");
    let marks: Vec<String> = with_records
        .iter()
        .map(|p| p.bookmark.as_ref().unwrap().to_string())
        .collect();
    assert!(
        marks[0].contains(LSN1) && !marks[0].contains(LSN2),
        "{marks:?}"
    );
    assert!(marks[1].contains(LSN2), "{marks:?}");
}

/// REAL, FLOAT and DECIMAL change cells keep their values exactly: a REAL
/// renders its shortest decimal, a DECIMAL its digits at the column's scale.
#[tokio::test]
async fn float_and_decimal_change_cells_decode_exactly() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGES,
        Reply::rows(
            &[
                ("__faucet_lsn", TdsType::NVarChar),
                ("__faucet_seqval", TdsType::NVarChar),
                ("__$operation", TdsType::Int),
                ("weight", TdsType::Real),
                ("ratio", TdsType::Float),
                ("amount", TdsType::Decimal { scale: 4 }),
                ("big", TdsType::Decimal { scale: 0 }),
            ],
            vec![vec![
                LSN1.into(),
                LSN1.into(),
                TdsValue::Int(2),
                TdsValue::Float(0.1),
                TdsValue::Float(0.1),
                TdsValue::Decimal(-1_234_567_890_123_450),
                TdsValue::Decimal(123_456_789_012_345_678_901_234_567_890),
            ]],
        ),
    );
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let records: Vec<Value> = pages(&source)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|p| p.records)
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    let row = records[0].get("after").unwrap_or(&records[0]);
    assert_eq!(row["weight"], json!(0.1), "{records:?}");
    assert_eq!(row["ratio"], json!(0.1));
    assert_eq!(row["amount"], json!("-123456789012.3450"));
    assert_eq!(row["big"], json!("123456789012345678901234567890"));
}

/// A DATE change cell decodes through the shared temporal decoder, as the
/// query source spells it; a NULL one is `null`.
#[tokio::test]
async fn date_change_cells_decode_as_iso_dates() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGES,
        Reply::rows(
            &[
                ("__faucet_lsn", TdsType::NVarChar),
                ("__faucet_seqval", TdsType::NVarChar),
                ("__$operation", TdsType::Int),
                ("day", TdsType::Date),
                ("none", TdsType::Date),
            ],
            vec![vec![
                LSN1.into(),
                LSN1.into(),
                TdsValue::Int(2),
                TdsValue::Date(738_899),
                TdsValue::Null,
            ]],
        ),
    );
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let records: Vec<Value> = pages(&source)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|p| p.records)
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    let row = records[0].get("after").unwrap_or(&records[0]);
    assert_eq!(row["day"], json!("2024-01-15"), "{records:?}");
    assert_eq!(row["none"], Value::Null);
}

#[tokio::test]
async fn a_failed_change_query_replaces_every_connection() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, Reply::error("function not found"));
    // The column-type probe (R100) is the first statement against the change
    // function; let it through so the failure is the change query's own.
    server.on_times(CHANGES, changes(), 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("get_all_changes failed for dbo_t"), "{err}");

    // The repaired pool serves the next poll.
    server.on(CHANGES, changes());
    assert_eq!(
        pages(&source)
            .await
            .unwrap()
            .iter()
            .map(|p| p.records.len())
            .sum::<usize>(),
        2
    );
}

#[tokio::test]
async fn a_stalled_change_stream_ends_at_the_call_deadline() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, Reply::Stall(Box::new(changes())));
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    source.set_call_context(
        CallContext::new().with_deadline(tokio::time::Instant::now() + Duration::from_millis(300)),
    );
    assert!(pages(&source).await.is_err());
}

#[test]
fn a_reconnect_fits_a_default_two_mib_thread() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let server = TdsServer::start().await.unwrap();
                    preflight(&server, 1);
                    server.on(CHANGES, Reply::Close);
                    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
                    assert!(pages(&source).await.is_err());
                })
        })
        .unwrap()
        .join()
        .expect("the reconnect path overflowed a 2 MiB stack");
}

#[tokio::test]
async fn a_change_stream_that_ends_mid_row_fails() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, Reply::Close);
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    assert!(pages(&source).await.is_err());
}

#[tokio::test]
async fn a_hung_metadata_query_times_out() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({"statement_timeout_secs": 1})))
        .await
        .unwrap();
    server.on_times(BOUNDS, Reply::Hang, 1);
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("mssql-cdc: query timed out"), "{err}");

    server.on_times(BOUNDS, Reply::error("denied"), 1);
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("mssql-cdc: query failed"), "{err}");

    // The column-type probe answers first (R100), then the change query hangs.
    server.on_times(CHANGES, Reply::Hang, 1);
    server.on_times(CHANGES, changes(), 1);
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("get_all_changes timed out"), "{err}");
}

/// A change function that answers with no result set at all is refused, not
/// read as an instance with no money columns (R100).
#[tokio::test]
async fn a_probe_without_column_metadata_fails() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, Reply::Done(0));
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("returned no column metadata"), "{err}");
}

/// A money column switches the instance to the casting statement, which needs
/// the two leading alias columns; a function that does not start with them is
/// refused before the poll reads anything (R100).
#[tokio::test]
async fn a_money_instance_without_the_leading_columns_is_refused() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGES,
        Reply::rows(
            &[("amount", TdsType::Money), ("note", TdsType::NVarChar)],
            vec![],
        ),
    );
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let err = pages(&source).await.unwrap_err();
    assert!(
        err.contains("did not return the expected leading columns"),
        "{err}"
    );
}

/// The probe has its own statement timeout and message (R100).
#[tokio::test]
async fn a_hung_column_type_probe_times_out_on_its_own() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({"statement_timeout_secs": 1})))
        .await
        .unwrap();
    server.on_times(CHANGES, Reply::Hang, 1);
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("column type probe timed out"), "{err}");
}

#[tokio::test]
async fn a_fresh_current_start_anchors_without_reading() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({"start_position": {"type": "current"}})))
        .await
        .unwrap();
    let got = pages(&source).await.unwrap();
    assert!(got.iter().all(|p| p.records.is_empty()));
    assert!(got.iter().any(|p| p.bookmark.is_some()));
    assert!(!server.saw(CHANGES));
}

#[tokio::test]
async fn resume_position_lag_and_check_read_the_database() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on("AS max_lsn", nv(&["max_lsn"], vec![vec![LSN2.into()]]));
    server.on(
        BOUNDS,
        nv(
            &["min_lsn", "max_lsn", "start_lsn"],
            vec![vec![LSN1.into(), LSN2.into(), LSN1.into()]],
        ),
    );
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let position = source.capture_resume_position().await.unwrap().unwrap();
    source.apply_start_bookmark(position).await.unwrap();
    server.on(
        "lsn_time_mapping",
        Reply::rows(
            &[("pending", TdsType::BigInt), ("age_ms", TdsType::BigInt)],
            vec![vec![TdsValue::Int(3), TdsValue::Int(1500)]],
        ),
    );
    let lag = source.lag().await.unwrap().unwrap();
    assert_eq!(lag.events, Some(3));
    let report = source.check(&CheckContext::default()).await.unwrap();
    assert_eq!(report.failed_count(), 0);
}

#[tokio::test]
async fn a_cut_connection_that_cannot_be_replaced_keeps_the_error() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({"statement_timeout_secs": 1})))
        .await
        .unwrap();
    server.on(BOUNDS, Reply::Hang);
    server.refuse_logins();
    let err = pages(&source).await.unwrap_err();
    assert!(err.contains("mssql-cdc: query timed out"), "{err}");
}

/// Capture instances planned a moment apart read different database max LSNs;
/// a transaction above the first instance's bound must not mark that instance
/// consumed past what its own query covered, or a run stopped at that page
/// boundary resumes it after changes it never read.
#[tokio::test]
async fn no_instance_is_marked_past_the_poll_s_upper_bound() {
    const X: &str = "00000000000000000020";
    const Y: &str = "00000000000000000040";
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGE_TABLES,
        nv(
            &["ci", "src_schema", "src_table"],
            vec![
                vec!["dbo_t".into(), "dbo".into(), "t".into()],
                vec!["dbo_u".into(), "dbo".into(), "u".into()],
            ],
        ),
    );
    let cols = [
        ("__faucet_lsn", TdsType::NVarChar),
        ("__faucet_seqval", TdsType::NVarChar),
        ("__$operation", TdsType::Int),
        ("id", TdsType::BigInt),
    ];
    server.on(CHANGES, Reply::rows(&cols, vec![])).on(
        "fn_cdc_get_all_changes_dbo_u",
        Reply::rows(
            &cols,
            vec![
                vec![
                    "00000000000000000030".into(),
                    "01".into(),
                    TdsValue::Int(2),
                    TdsValue::Int(1),
                ],
                vec![
                    "00000000000000000038".into(),
                    "01".into(),
                    TdsValue::Int(2),
                    TdsValue::Int(2),
                ],
            ],
        ),
    );
    let source = MssqlCdcSource::new(cfg(
        &server,
        json!({"capture_instances": ["dbo_t", "dbo_u"]}),
    ))
    .await
    .unwrap();
    // dbo_t is planned against X, dbo_u against Y > X (one statement reads
    // both instances; the planner still must not trust a later maximum for
    // an instance whose own bound is lower).
    server.on(
        BOUNDS,
        nv(
            &["min_lsn", "max_lsn", "start_lsn"],
            vec![
                vec![LSN1.into(), X.into(), LSN1.into()],
                vec![LSN1.into(), Y.into(), LSN1.into()],
            ],
        ),
    );
    let ctx = HashMap::new();
    let mut stream = source.stream_pages(&ctx, 1000);
    let first_poll: Vec<faucet_core::StreamPage> = {
        let mut out = Vec::new();
        while let Some(page) = stream.try_next().await.unwrap() {
            let done = page
                .bookmark
                .as_ref()
                .is_some_and(|b| b["dbo_u"] == json!(X));
            out.push(page);
            if done {
                break;
            }
        }
        out
    };
    for page in &first_poll {
        let bm = page
            .bookmark
            .as_ref()
            .expect("every page carries a bookmark");
        assert!(
            bm["dbo_t"].as_str().unwrap() <= X,
            "dbo_t marked past its own upper bound: {bm}"
        );
    }
}

fn money_probe() -> Reply {
    Reply::rows(
        &[
            ("__faucet_lsn", TdsType::NVarChar),
            ("__faucet_seqval", TdsType::NVarChar),
            ("__$operation", TdsType::Int),
            ("amount", TdsType::Money),
        ],
        vec![],
    )
}

fn money_changes() -> Reply {
    Reply::rows(
        &[
            ("__faucet_lsn", TdsType::NVarChar),
            ("__faucet_seqval", TdsType::NVarChar),
            ("__$operation", TdsType::Int),
            ("amount", TdsType::Decimal { scale: 4 }),
        ],
        vec![vec![
            LSN1.into(),
            LSN1.into(),
            TdsValue::Int(2),
            TdsValue::Decimal(9_000_000_000_000_000_001),
        ]],
    )
}

fn probes(server: &TdsServer) -> usize {
    server
        .requests()
        .iter()
        .filter(|r| r.contains(CHANGES) && r.contains("WHERE 1 = 0"))
        .count()
}

/// R100: an instance with a MONEY column is read through a statement that
/// casts it to `DECIMAL(19,4)`, so the driver returns an exact numeric
/// instead of an `f64`; the column types are learned once per process.
#[tokio::test]
async fn a_money_column_is_cast_to_an_exact_decimal_after_one_probe() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, money_probe());
    server.on("DECIMAL(19,4)", money_changes());
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let records: Vec<Value> = pages(&source)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|p| p.records)
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    let row = records[0].get("after").unwrap_or(&records[0]);
    assert_eq!(row["amount"], json!("900000000000000.0001"), "{records:?}");
    assert!(server.saw("CAST([amount] AS DECIMAL(19,4)) AS [amount]"));
    // A second cycle reuses what the probe learned.
    pages(&source).await.unwrap();
    assert_eq!(probes(&server), 1);
}

/// R100: an instance without a money column keeps the unchanged `SELECT *`
/// statement and is probed once per process.
#[tokio::test]
async fn an_instance_without_money_keeps_the_original_statement() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(CHANGES, changes());
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    pages(&source).await.unwrap();
    pages(&source).await.unwrap();
    assert!(!server.saw("DECIMAL(19,4)"));
    assert!(server.saw(
        "AS __faucet_seqval, * FROM cdc.fn_cdc_get_all_changes_dbo_t(CONVERT(BINARY(10), @P1, 2)"
    ));
    assert_eq!(probes(&server), 1);
}

/// R100: a probe the server refuses is the poll's own typed error; the float
/// path is never used as a fallback.
#[tokio::test]
async fn a_refused_probe_fails_the_poll_without_a_float_fallback() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on_times(CHANGES, Reply::error("permission denied"), 1);
    let source = MssqlCdcSource::new(cfg(&server, json!({}))).await.unwrap();
    let err = pages(&source).await.unwrap_err();
    assert!(
        err.contains("reading the column types of dbo_t failed"),
        "{err}"
    );
    let requests = server
        .requests()
        .iter()
        .filter(|r| r.contains(CHANGES))
        .count();
    assert_eq!(requests, 1, "only the probe ran, no unprobed read");
}

/// R96: every instance a fresh `current` start anchors is persisted in one
/// page, so a restart cannot find a map holding only the first.
#[tokio::test]
async fn fresh_instances_are_anchored_in_one_page() {
    let server = TdsServer::start().await.unwrap();
    server
        .on(
            STATUS,
            Reply::rows(
                &[("db", TdsType::NVarChar), ("enabled", TdsType::Int)],
                vec![vec!["sales".into(), TdsValue::Int(1)]],
            ),
        )
        .on(
            CHANGE_TABLES,
            nv(
                &["ci", "src_schema", "src_table"],
                vec![
                    vec!["dbo_t".into(), "dbo".into(), "t".into()],
                    vec!["dbo_u".into(), "dbo".into(), "u".into()],
                ],
            ),
        )
        .on(
            BOUNDS,
            nv(
                &["min_lsn", "max_lsn", "start_lsn"],
                vec![
                    vec![LSN1.into(), LSN2.into(), LSN1.into()],
                    vec![LSN1.into(), LSN2.into(), LSN1.into()],
                ],
            ),
        );
    let source = MssqlCdcSource::new(cfg(
        &server,
        json!({
            "capture_instances": ["dbo_t", "dbo_u"],
            "start_position": {"type": "current"}
        }),
    ))
    .await
    .unwrap();
    let got = pages(&source).await.unwrap();
    assert_eq!(
        got.len(),
        1,
        "one anchor page, not one per instance: {got:?}"
    );
    let bookmark = got[0].bookmark.clone().expect("the anchors");
    assert!(
        bookmark.to_string().contains("dbo_t") && bookmark.to_string().contains("dbo_u"),
        "{bookmark}"
    );
}

/// CDC-L10: the bounds of every capture instance come from one statement per
/// poll, not one round trip each.
#[tokio::test]
async fn one_statement_reads_the_bounds_of_every_capture_instance() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGE_TABLES,
        nv(
            &["ci", "src_schema", "src_table"],
            vec![
                vec!["dbo_t".into(), "dbo".into(), "t".into()],
                vec!["dbo_u".into(), "dbo".into(), "u".into()],
                vec!["dbo_v".into(), "dbo".into(), "v".into()],
            ],
        ),
    );
    let row = || vec![LSN1.into(), LSN2.into(), LSN1.into()];
    server.on(
        BOUNDS,
        nv(
            &["min_lsn", "max_lsn", "start_lsn"],
            vec![row(), row(), row()],
        ),
    );
    let cols = [
        ("__faucet_lsn", TdsType::NVarChar),
        ("__faucet_seqval", TdsType::NVarChar),
        ("__$operation", TdsType::Int),
        ("id", TdsType::BigInt),
    ];
    for ci in ["t", "u", "v"] {
        server.on(
            &format!("fn_cdc_get_all_changes_dbo_{ci}"),
            Reply::rows(&cols, vec![]),
        );
    }
    let source = MssqlCdcSource::new(cfg(
        &server,
        json!({"capture_instances": ["dbo_t", "dbo_u", "dbo_v"]}),
    ))
    .await
    .unwrap();
    pages(&source).await.unwrap();
    let statements = server
        .requests()
        .iter()
        .filter(|r| r.contains("fn_cdc_get_min_lsn") && r.contains("UNION ALL"))
        .count();
    assert!(statements >= 1, "bounds statement never ran");
    let per_poll = server
        .requests()
        .iter()
        .filter(|r| r.contains("fn_cdc_get_min_lsn"))
        .all(|r| r.matches("SELECT 0 AS ord").count() == 1 && r.contains("@P3"));
    assert!(
        per_poll,
        "each poll reads all three instances in one statement"
    );
}

/// A reply with the wrong number of rows is an error, never a shifted bound.
#[tokio::test]
async fn a_bounds_reply_with_a_missing_row_fails_the_poll() {
    let server = TdsServer::start().await.unwrap();
    preflight(&server, 1);
    server.on(
        CHANGE_TABLES,
        nv(
            &["ci", "src_schema", "src_table"],
            vec![
                vec!["dbo_t".into(), "dbo".into(), "t".into()],
                vec!["dbo_u".into(), "dbo".into(), "u".into()],
            ],
        ),
    );
    let source = MssqlCdcSource::new(cfg(
        &server,
        json!({"capture_instances": ["dbo_t", "dbo_u"]}),
    ))
    .await
    .unwrap();
    let err = pages(&source).await.unwrap_err();
    assert!(
        err.contains("LSN bounds query returned 1 row(s) for 2"),
        "{err}"
    );
}
