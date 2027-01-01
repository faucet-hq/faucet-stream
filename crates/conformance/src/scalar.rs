//! Check 29: the opt-in scalar columnar read equals the row read (#1191).
//!
//! A source that offers `stream_scalar_pages` promises (see
//! `faucet_core::columnar::scalar`) that its scalar batches, converted back
//! with `record_batch_to_values`, are the records its row read emits for the
//! same rows: value for value, key for key and in key order, in the same page
//! boundaries and with the same bookmarks, with the same non-finite count, and
//! that each batch has exactly the schema the file sink would infer from those
//! records. [`assert_scalar_matches_rows`] runs both reads of one source
//! against one ordered query and proves it.

use faucet_core::columnar::{ScalarReadPage, collect_scalar_read};
use faucet_core::fidelity::NonFiniteCounter;
use faucet_core::{Source, StreamPage, Value};
use std::collections::HashMap;

/// Read the source on rows, under a scoped non-finite counter.
async fn read_rows<S: Source + ?Sized>(source: &S) -> (Vec<StreamPage>, u64) {
    use futures::StreamExt as _;
    let counter = NonFiniteCounter::new();
    let pages = counter
        .scope(async {
            let ctx = HashMap::new();
            let mut stream = source.stream_pages(&ctx, 0);
            let mut pages = Vec::new();
            while let Some(page) = stream.next().await {
                pages.push(page.unwrap_or_else(|e| panic!("row read failed: {e}")));
            }
            pages
        })
        .await;
    (pages, counter.count())
}

/// Read the source as scalar pages, under a scoped non-finite counter.
async fn read_scalar<S: Source + ?Sized>(source: &S) -> (Vec<ScalarReadPage>, u64) {
    let counter = NonFiniteCounter::new();
    let pages = counter
        .scope(async {
            let ctx = HashMap::new();
            let read = source
                .stream_scalar_pages(&ctx, 0)
                .unwrap_or_else(|| panic!("stream_scalar_pages returned None for this config"));
            collect_scalar_read(read)
                .await
                .unwrap_or_else(|e| panic!("scalar read failed: {e}"))
        })
        .await;
    (pages, counter.count())
}

/// The key tuple of a record, for the order assertion.
fn key_of(record: &Value, order_by: &[&str]) -> String {
    order_by
        .iter()
        .map(|k| {
            record
                .get(*k)
                .map_or("<absent>".to_owned(), Value::to_string)
        })
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

/// Whether a column type is one a scalar batch may carry.
fn scalar_type(ty: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType::*;
    matches!(ty, Boolean | Int64 | UInt64 | Float64 | Utf8 | Null)
}

/// Assert that `source`'s scalar read equals its row read.
///
/// `source` must be configured with `columnar: true`, a `batch_size` that is
/// not `0`, and a query ordered by `order_by` (the key columns; the helper
/// compares the two reads' key sequences as well as their rows, so an
/// unordered query is reported as such rather than as a flaky mismatch).
///
/// # Panics
///
/// On any difference: record values, key order inside a record, page count and
/// boundaries, bookmarks, the non-finite count, a batch column type outside
/// `Boolean`/`Int64`/`UInt64`/`Float64`/`Utf8`/`Null`, or a batch schema
/// different from the one inferred from the same page's records.
pub async fn assert_scalar_matches_rows<S: Source + ?Sized>(source: &S, order_by: &[&str]) {
    let label = source.connector_name();
    assert!(
        source.capabilities().scalar_columnar(),
        "[{label}] offers stream_scalar_pages but does not declare `scalar_columnar` for this config"
    );
    let (rows, rows_nonfinite) = read_rows(source).await;
    let (scalar, scalar_nonfinite) = read_scalar(source).await;

    assert_eq!(
        rows.len(),
        scalar.len(),
        "[{label}] the scalar read has a different number of pages than the row read"
    );
    for (n, (row_page, scalar_page)) in rows.iter().zip(&scalar).enumerate() {
        let (records, bookmark, batch) = match scalar_page {
            ScalarReadPage::Rows(page) => (page.records.clone(), page.bookmark.clone(), None),
            ScalarReadPage::Batch(page) => (
                faucet_core::record_batch_to_values(&page.batch).unwrap_or_else(|e| {
                    panic!("[{label}] page {n}: a scalar batch cannot be read back: {e}")
                }),
                page.bookmark.clone(),
                Some(&page.batch),
            ),
        };
        assert_eq!(
            row_page.records.len(),
            records.len(),
            "[{label}] page {n}: page boundaries differ"
        );
        assert_eq!(
            row_page.bookmark, bookmark,
            "[{label}] page {n}: bookmarks differ"
        );
        for (i, (want, got)) in row_page.records.iter().zip(&records).enumerate() {
            assert_eq!(
                serde_json::to_string(want).unwrap(),
                serde_json::to_string(got).unwrap(),
                "[{label}] page {n} row {i}: the scalar record differs from the row record \
                 (values, keys and key order must match)"
            );
            assert_eq!(
                key_of(want, order_by),
                key_of(got, order_by),
                "[{label}] page {n} row {i}: key sequence differs"
            );
        }
        if let Some(batch) = batch {
            let schema = batch.schema();
            for field in schema.fields() {
                assert!(
                    scalar_type(field.data_type()),
                    "[{label}] page {n}: column {:?} has type {} which a scalar batch must not carry",
                    field.name(),
                    field.data_type()
                );
            }
            let inferred = faucet_core::infer_arrow_schema(&row_page.records)
                .unwrap_or_else(|e| panic!("[{label}] page {n}: schema inference failed: {e}"));
            let want: Vec<_> = inferred
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            let got: Vec<_> = schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            assert_eq!(
                want, got,
                "[{label}] page {n}: the batch schema (names, types, physical column order) \
                 differs from the one inferred from the row records"
            );
        }
    }
    assert_eq!(
        rows_nonfinite, scalar_nonfinite,
        "[{label}] the scalar read counted a different number of non-finite values"
    );
}

/// Assert the process-global key-order probe matches the lane the test runs
/// in: `FAUCET_EXPECT_PRESERVE_ORDER` is `1` when `serde_json` has
/// `preserve_order` and `0` when it does not. Without the variable, the
/// assertion only checks that the probe agrees with a freshly built map.
pub fn assert_column_order_lane() {
    let preserves = faucet_core::columnar::scalar::map_preserves_order();
    let mut m = serde_json::Map::new();
    m.insert("b".into(), Value::Null);
    m.insert("a".into(), Value::Null);
    assert_eq!(
        preserves,
        m.keys().next().map(String::as_str) == Some("b"),
        "map_preserves_order disagrees with a fresh serde_json::Map"
    );
    if let Ok(expect) = std::env::var("FAUCET_EXPECT_PRESERVE_ORDER") {
        assert_eq!(
            preserves,
            expect == "1",
            "this lane expects preserve_order = {expect}, the probe says {preserves}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::columnar::{ColumnarPage, ScalarRead, values_to_record_batch_inferred};
    use faucet_core::{Capabilities, FaucetError, async_trait, json};

    /// Two pages of rows; the scalar read returns `scalar` as batches.
    struct Doubled {
        rows: Vec<Vec<Value>>,
        scalar: Vec<Vec<Value>>,
        declare: bool,
    }

    #[async_trait]
    impl Source for Doubled {
        async fn fetch_with_context(
            &self,
            _: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.rows.concat())
        }

        fn stream_pages<'a>(
            &'a self,
            _: &'a HashMap<String, Value>,
            _: usize,
        ) -> std::pin::Pin<
            Box<dyn faucet_core::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>,
        > {
            Box::pin(futures::stream::iter(self.rows.iter().map(|r| {
                Ok(StreamPage {
                    records: r.clone(),
                    bookmark: None,
                })
            })))
        }

        fn stream_scalar_pages<'a>(
            &'a self,
            _: &'a HashMap<String, Value>,
            _: usize,
        ) -> Option<ScalarRead<'a>> {
            Some(Box::pin(futures::stream::iter(self.scalar.iter().map(
                |r| {
                    Ok(ScalarReadPage::Batch(ColumnarPage::new(
                        values_to_record_batch_inferred(r).unwrap(),
                        None,
                    )))
                },
            ))))
        }

        fn capabilities(&self) -> Capabilities {
            Capabilities::builder()
                .scalar_columnar(self.declare)
                .build()
        }
    }

    fn pages() -> Vec<Vec<Value>> {
        vec![
            vec![
                json!({"id": 1, "f": 1.5, "t": "a"}),
                json!({"id": 2, "f": -0.0, "t": null}),
            ],
            vec![json!({"id": 3, "f": 2.5, "t": "c"})],
        ]
    }

    #[tokio::test]
    async fn equal_reads_pass() {
        let src = Doubled {
            rows: pages(),
            scalar: pages(),
            declare: true,
        };
        assert_scalar_matches_rows(&src, &["id"]).await;
    }

    #[tokio::test]
    #[should_panic(expected = "differs from the row record")]
    async fn a_different_value_is_caught() {
        let mut other = pages();
        other[1][0] = json!({"id": 3, "f": 2.5, "t": "X"});
        let src = Doubled {
            rows: pages(),
            scalar: other,
            declare: true,
        };
        assert_scalar_matches_rows(&src, &["id"]).await;
    }

    #[tokio::test]
    #[should_panic(expected = "page boundaries differ")]
    async fn different_page_boundaries_are_caught() {
        let src = Doubled {
            rows: pages(),
            scalar: vec![
                pages().concat()[..1].to_vec(),
                pages().concat()[1..].to_vec(),
            ],
            declare: true,
        };
        assert_scalar_matches_rows(&src, &["id"]).await;
    }

    #[tokio::test]
    #[should_panic(expected = "does not declare `scalar_columnar`")]
    async fn an_undeclared_capability_is_caught() {
        let src = Doubled {
            rows: pages(),
            scalar: pages(),
            declare: false,
        };
        assert_scalar_matches_rows(&src, &["id"]).await;
    }

    #[tokio::test]
    #[should_panic(expected = "different number of pages")]
    async fn a_missing_page_is_caught() {
        let src = Doubled {
            rows: pages(),
            scalar: pages()[..1].to_vec(),
            declare: true,
        };
        assert_scalar_matches_rows(&src, &["id"]).await;
    }

    #[test]
    fn the_lane_probe_agrees_with_a_fresh_map() {
        assert_column_order_lane();
    }
}
