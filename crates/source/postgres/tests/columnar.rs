//! Differential tests for the opt-in scalar columnar read (#1191): over a
//! typed corpus the scalar read must equal the row read value for value, key
//! for key, page for page, with the same non-finite count, and a column the
//! batch cannot hold exactly must make the whole statement a row read.
#![cfg(feature = "arrow")]

use faucet_core::Source;
use faucet_core::columnar::ScalarReadPage;
use faucet_source_postgres::{PostgresSource, PostgresSourceConfig};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;

async fn start_postgres() -> (ContainerAsync<Postgres>, String) {
    let container: ContainerAsync<Postgres> =
        faucet_conformance::containers::start(|| Postgres::default().with_tag("16-alpine")).await;
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("postgres port");
    (
        container,
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"),
    )
}

async fn corpus(url: &str) {
    let pool = sqlx::PgPool::connect(url).await.expect("pool");
    sqlx::query(
        "CREATE TABLE corpus (id BIGINT PRIMARY KEY, small SMALLINT, f8 DOUBLE PRECISION, \
         f4 REAL, ok BOOLEAN, t TEXT, n NUMERIC(20,4), ts TIMESTAMPTZ, u UUID)",
    )
    .execute(&pool)
    .await
    .expect("create");
    sqlx::query(
        "INSERT INTO corpus VALUES \
         (1, 1, 1.0, 1.5, true, 'a', 1.2500, '2026-01-01T00:00:00Z', '00000000-0000-0000-0000-000000000001'), \
         (2, NULL, -0.0, NULL, false, NULL, NULL, NULL, NULL), \
         (3, 3, 'NaN', 'Infinity', NULL, 'c', 9999999999999999.9999, '2026-01-01T00:00:00.123456Z', NULL), \
         (4, 4, 1.7976931348623157e308, -3.4e38, true, '', 0.0001, 'infinity', NULL), \
         (5, 5, 5e-324, 1e-45, false, 'e', -1, '-infinity', NULL), \
         (6, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .execute(&pool)
    .await
    .expect("insert");
    pool.close().await;
}

async fn source(url: &str, query: &str, batch_size: usize, columnar: bool) -> PostgresSource {
    let mut config = PostgresSourceConfig::new(url, query).with_batch_size(batch_size);
    config.columnar = columnar;
    PostgresSource::new(config).await.expect("source")
}

#[tokio::test(flavor = "multi_thread")]
async fn scalar_read_equals_row_read_over_the_corpus() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    // Page boundaries: inside the table (2), at its end (6) and past it (4).
    for batch_size in [2, 4, 6, 100] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", batch_size, true).await;
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_column_reads_the_whole_statement_on_rows() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    let src = source(
        &url,
        "SELECT id, '{\"a\":1}'::jsonb AS j FROM corpus ORDER BY id",
        2,
        true,
    )
    .await;
    let ctx = std::collections::HashMap::new();
    let pages = faucet_core::columnar::collect_scalar_read(
        src.stream_scalar_pages(&ctx, 0).expect("scalar read"),
    )
    .await
    .expect("read");
    assert!(!pages.is_empty());
    assert!(
        pages.iter().all(|p| matches!(p, ScalarReadPage::Rows(_))),
        "a jsonb column must keep the whole statement on rows"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_all_null_column_between_typed_pages_is_typed_null() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    // Page 1 (ids 1-2) types `small`, page 2 (ids 3-4) types it, page 3 (5-6)
    // has a value; `f4` of page 2 is not all null, so use a column that is
    // null for ids 2 and 6 only through a CASE: pages of one row each make
    // every page all-null or typed on its own.
    let src = source(
        &url,
        "SELECT id, CASE WHEN id % 2 = 0 THEN NULL ELSE id END AS v FROM corpus ORDER BY id",
        1,
        true,
    )
    .await;
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}

#[tokio::test]
async fn columnar_is_off_by_default() {
    let config: PostgresSourceConfig = serde_json::from_value(serde_json::json!({
        "connection_url": "postgres://u:p@localhost/db",
        "query": "SELECT 1"
    }))
    .expect("config");
    assert!(!config.columnar, "columnar is opt-in");
}

/// The `faucet_source_scalar_fallback_total` counts, by `reason`, for the
/// recorder labelled with `row`.
fn fallback_counts(
    snapshotter: &metrics_util::debugging::Snapshotter,
    row: &str,
) -> std::collections::BTreeMap<String, u64> {
    use metrics_util::debugging::DebugValue;
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(k, ..)| {
            k.key().name() == "faucet_source_scalar_fallback_total"
                && k.key()
                    .labels()
                    .any(|l| l.key() == "row" && l.value() == row)
        })
        .filter_map(|(k, _, _, v)| {
            let reason = k.key().labels().find(|l| l.key() == "reason")?.value();
            match v {
                DebugValue::Counter(c) => Some((reason.to_string(), c)),
                _ => None,
            }
        })
        .collect()
}

fn with_recorder(src: &PostgresSource, row: &'static str) {
    src.set_roundtrip_recorder(std::sync::Arc::new(
        faucet_core::observability::RoundtripRecorder::new(
            faucet_core::observability::RoundtripSide::Source,
            "pipe",
            row,
            "postgres",
        ),
    ));
}

async fn read_all(src: &PostgresSource) -> Vec<ScalarReadPage> {
    let ctx = std::collections::HashMap::new();
    faucet_core::columnar::collect_scalar_read(
        src.stream_scalar_pages(&ctx, 0).expect("scalar read"),
    )
    .await
    .expect("read")
}

/// Every reason a `columnar: true` read is served on rows is counted, once,
/// under its own `reason` label: the metric is how an operator learns the
/// opt-in is not taking effect.
#[tokio::test(flavor = "multi_thread")]
async fn every_fallback_is_counted_under_its_reason() {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder.install().expect("global metrics recorder");

    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    let ctx = std::collections::HashMap::new();

    // A jsonb column: the whole statement is read on rows.
    let src = source(
        &url,
        "SELECT id, '{\"a\":1}'::jsonb AS j FROM corpus ORDER BY id",
        2,
        true,
    )
    .await;
    with_recorder(&src, "unsupported");
    read_all(&src).await;
    assert_eq!(
        fallback_counts(&snapshotter, "unsupported"),
        [("unsupported_type".to_string(), 1)].into()
    );

    // An incremental read keeps a bookmark: no scalar read is offered.
    let src = PostgresSource::new({
        let mut c = PostgresSourceConfig::new(&url, "SELECT * FROM corpus ORDER BY id")
            .with_batch_size(2)
            .incremental("id", serde_json::json!(0));
        c.columnar = true;
        c
    })
    .await
    .expect("source");
    with_recorder(&src, "incremental");
    assert!(src.stream_scalar_pages(&ctx, 0).is_none());
    assert_eq!(
        fallback_counts(&snapshotter, "incremental"),
        [("incremental".to_string(), 1)].into()
    );

    // `batch_size: 0` asks for one page, which a batch cannot bound.
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 0, true).await;
    with_recorder(&src, "zero");
    assert!(src.stream_scalar_pages(&ctx, 0).is_none());
    assert_eq!(
        fallback_counts(&snapshotter, "zero"),
        [("batch_size_zero".to_string(), 1)].into()
    );

    // `columnar` off: nothing to report.
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, false).await;
    with_recorder(&src, "off");
    assert!(src.stream_scalar_pages(&ctx, 0).is_none());
    assert!(fallback_counts(&snapshotter, "off").is_empty());

    // A clean scalar read reports nothing either.
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true).await;
    with_recorder(&src, "clean");
    read_all(&src).await;
    assert!(fallback_counts(&snapshotter, "clean").is_empty());

    // A read demoted after a full batch page is counted as one demotion.
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
        .await
        .demote_scalar_read_after_rows(3);
    with_recorder(&src, "demoted");
    read_all(&src).await;
    assert_eq!(
        fallback_counts(&snapshotter, "demoted"),
        [("cell_surprise".to_string(), 1)].into()
    );

    // A statement whose columns changed under the plan: counted as `backend`.
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
        .await
        .demote_scalar_read_as_backend_after_rows(3);
    with_recorder(&src, "backend");
    read_all(&src).await;
    assert_eq!(
        fallback_counts(&snapshotter, "backend"),
        [("backend".to_string(), 1)].into()
    );
}

/// A statement demoted to rows after a batch page continues on the row
/// decoder, and the whole read still equals the row read value for value:
/// batch pages first, then rows pages, never the other way round.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_demoted_after_a_batch_page_equals_the_row_read() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    // Demote at row 2 (a page boundary), row 3 (inside page two) and row 5
    // (inside the last page); page size 2 over six rows.
    for after in [2, 3, 5] {
        let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
            .await
            .demote_scalar_read_after_rows(after);
        let pages = read_all(&src).await;
        let kinds: Vec<bool> = pages
            .iter()
            .map(|p| matches!(p, ScalarReadPage::Batch(_)))
            .collect();
        assert!(kinds[0], "demoted after {after}: the first page is a batch");
        assert!(
            kinds.iter().any(|batch| !batch) || after >= 6,
            "demoted after {after}: a rows page follows"
        );
        let first_rows = kinds.iter().position(|batch| !batch);
        if let Some(at) = first_rows {
            assert!(
                kinds[at..].iter().all(|batch| !batch),
                "demoted after {after}: a batch page follows a rows page: {kinds:?}"
            );
        }
        faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
    }
}

/// A statement whose columns change under the plan is demoted at a row
/// boundary with reason `backend`: the rest is read as rows, the whole read
/// equals the row read; the `backend` count is asserted in
/// `every_fallback_is_counted_under_its_reason`, which owns the metrics recorder.
#[tokio::test(flavor = "multi_thread")]
async fn a_backend_demotion_reads_the_rest_as_rows_and_is_counted() {
    let (_c, url) = start_postgres().await;
    corpus(&url).await;
    let src = source(&url, "SELECT * FROM corpus ORDER BY id", 2, true)
        .await
        .demote_scalar_read_as_backend_after_rows(3);
    let pages = read_all(&src).await;
    let kinds: Vec<bool> = pages
        .iter()
        .map(|p| matches!(p, ScalarReadPage::Batch(_)))
        .collect();
    assert!(kinds[0], "the first page is a batch");
    assert!(
        kinds.iter().any(|batch| !batch),
        "a rows page follows: {kinds:?}"
    );
    faucet_conformance::assert_scalar_matches_rows(&src, &["id"]).await;
}
