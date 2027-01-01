//! Proves the pipeline actually negotiates the Arrow columnar fast path
//! (feature `arrow`, RFC 0002 / #375) — not just that it compiles.
//!
//! The mock source/sink are **columnar-only**: their `Value` methods
//! (`stream_pages` / `write_batch`) return errors, while their columnar methods
//! (`stream_batches` / `write_batch_columnar`) work. So a successful
//! `Pipeline::run` is only possible if the pipeline drove the columnar path;
//! if it fell back to the `Value` path the run would error.
#![cfg(feature = "arrow")]

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use faucet_core::columnar::{ColumnarPage, values_to_record_batch_inferred};
use faucet_core::{FaucetError, Pipeline, Sink, Source, Stream, StreamPage, async_trait};
use serde_json::{Value, json};

/// A source that ONLY works columnar: `stream_pages` errors, `stream_batches`
/// yields one batch built from `rows`.
struct ColumnarOnlySource {
    rows: Vec<Value>,
}

#[async_trait]
impl Source for ColumnarOnlySource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("value path must not be used".into()))
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(futures::stream::once(async {
            Err(FaucetError::Source(
                "stream_pages must not be called on the columnar path".into(),
            ))
        }))
    }

    fn connector_name(&self) -> &'static str {
        "columnar-only-source"
    }

    fn state_key(&self) -> Option<String> {
        Some("columnar-test".to_string())
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    fn stream_batches<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>> {
        let batch = values_to_record_batch_inferred(&self.rows).unwrap();
        Box::pin(futures::stream::once(async move {
            Ok(ColumnarPage::new(batch, Some(json!({"done": true}))))
        }))
    }
}

/// A sink that ONLY works columnar: `write_batch` errors, `write_batch_columnar`
/// records the row count.
struct ColumnarOnlySink {
    rows: Arc<AtomicUsize>,
    columnar_calls: Arc<AtomicUsize>,
    /// Records the sink actually received, materialized back to `Value` so a
    /// test can assert on the *content* the columnar path delivered.
    schema: std::sync::Mutex<Option<arrow::datatypes::SchemaRef>>,
    seen: Arc<std::sync::Mutex<Vec<Value>>>,
}

impl ColumnarOnlySink {
    fn new(rows: Arc<AtomicUsize>, columnar_calls: Arc<AtomicUsize>) -> Self {
        Self {
            rows,
            columnar_calls,
            schema: std::sync::Mutex::new(None),
            seen: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl Sink for ColumnarOnlySink {
    async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
        Err(FaucetError::Sink("value path must not be used".into()))
    }

    fn connector_name(&self) -> &'static str {
        "columnar-only-sink"
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.columnar_calls.fetch_add(1, Ordering::SeqCst);
        *self.schema.lock().unwrap() = Some(batch.schema());
        let n = batch.num_rows();
        self.rows.fetch_add(n, Ordering::SeqCst);
        if let Ok(vals) = faucet_core::columnar::record_batch_to_values(batch) {
            self.seen.lock().expect("seen lock").extend(vals);
        }
        Ok(n)
    }
}

#[cfg(feature = "masking")]
struct TypedColumnarSource(arrow::array::RecordBatch);

#[cfg(feature = "masking")]
#[async_trait]
impl Source for TypedColumnarSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("value path must not be used".into()))
    }

    fn state_key(&self) -> Option<String> {
        Some("typed-columnar".into())
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    fn stream_batches<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        _: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>> {
        let page = ColumnarPage::new(self.0.clone(), Some(json!(1)));
        Box::pin(futures::stream::iter([Ok(page)]))
    }
}

#[cfg(feature = "masking")]
fn redact_id() -> Arc<faucet_core::masking::CompiledMasking> {
    let spec = serde_json::from_value(json!({"rules": [{
        "match": {"fields": ["id"]},
        "action": {"type": "redact", "mask": "***"}
    }]}))
    .unwrap();
    Arc::new(faucet_core::masking::CompiledMasking::compile(&spec).unwrap())
}

#[cfg(feature = "masking")]
#[tokio::test]
async fn masking_another_column_keeps_exact_arrow_decimals() {
    use arrow::array::{Decimal128Array, Decimal256Array, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema, i256};
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("a", DataType::Decimal128(8, 2), true),
        Field::new("b", DataType::Decimal256(40, 3), true),
    ]));
    let source = TypedColumnarSource(
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(
                    Decimal128Array::from(vec![123])
                        .with_precision_and_scale(8, 2)
                        .unwrap(),
                ),
                Arc::new(
                    Decimal256Array::from(vec![i256::from_i128(4560)])
                        .with_precision_and_scale(40, 3)
                        .unwrap(),
                ),
            ],
        )
        .unwrap(),
    );
    let sink = ColumnarOnlySink::new(Arc::default(), Arc::default());
    Pipeline::new(&source, &sink)
        .with_masking(redact_id())
        .run()
        .await
        .unwrap();

    let got = sink.schema.lock().unwrap().clone().unwrap();
    assert_eq!(got.field(0).data_type(), &DataType::Utf8);
    assert_eq!(&got.fields()[1..], &schema.fields()[1..]);
    assert_eq!(
        *sink.seen.lock().unwrap(),
        [json!({"id": "***", "a": "1.23", "b": "4.560"})]
    );
}

#[cfg(feature = "masking")]
#[tokio::test]
async fn duplicate_arrow_fields_cannot_write_or_checkpoint_a_governed_page() {
    use arrow::array::{ArrayRef, Int32Array, RecordBatch};
    let source = TypedColumnarSource(
        RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            ("a", Arc::new(Int32Array::from(vec![3])) as ArrayRef),
        ])
        .unwrap(),
    );
    let sink = ColumnarOnlySink::new(Arc::default(), Arc::default());
    let store = Arc::new(faucet_core::MemoryStateStore::new());
    let error = Pipeline::new(&source, &sink)
        .with_masking(redact_id())
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("duplicate field name 'a'"),
        "{error}"
    );
    assert_eq!(sink.columnar_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        faucet_core::StateStore::get(store.as_ref(), "typed-columnar")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn pipeline_negotiates_columnar_path_when_both_sides_support_it() {
    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "region": "NA"}),
            json!({"id": 2, "region": "EU"}),
            json!({"id": 3, "region": "APAC"}),
        ],
    };
    let rows = Arc::new(AtomicUsize::new(0));
    let columnar_calls = Arc::new(AtomicUsize::new(0));
    let sink = ColumnarOnlySink::new(Arc::clone(&rows), Arc::clone(&columnar_calls));

    // If the pipeline used the Value path, stream_pages / write_batch would
    // error and this would be `Err`.
    let result = Pipeline::new(&source, &sink)
        .run()
        .await
        .expect("columnar path should succeed");

    assert_eq!(
        result.records_written, 3,
        "all rows written via columnar path"
    );
    assert_eq!(rows.load(Ordering::SeqCst), 3);
    assert_eq!(
        columnar_calls.load(Ordering::SeqCst),
        1,
        "exactly one columnar write for the single batch"
    );
    assert_eq!(
        result.bookmark,
        Some(json!({"done": true})),
        "the columnar page's bookmark propagates to the result"
    );
}

/// When the sink does NOT support columnar, the pipeline must fall back to the
/// `Value` path — verified here by a columnar-only *source* (whose `stream_pages`
/// errors) paired with a value-only sink, so the run fails rather than silently
/// mis-routing. This pins the negotiation predicate (both sides required).
#[tokio::test]
async fn pipeline_falls_back_when_sink_lacks_columnar() {
    struct ValueOnlySink;
    #[async_trait]
    impl Sink for ValueOnlySink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "value-only-sink"
        }
        // supports_columnar() defaults to false.
    }

    let source = ColumnarOnlySource {
        rows: vec![json!({"id": 1})],
    };
    let sink = ValueOnlySink;

    // Sink is not columnar → Value path → source.stream_pages errors.
    let result = Pipeline::new(&source, &sink).run().await;
    assert!(
        result.is_err(),
        "with a non-columnar sink the pipeline must use the Value path (which this source rejects)"
    );
}

/// The columnar loop honors the checkpoint contract: a page carrying a bookmark
/// flushes and persists it to the state store (same write→flush→persist ordering
/// as the `Value` path).
#[tokio::test]
async fn columnar_path_persists_bookmark_to_state_store() {
    use faucet_core::{MemoryStateStore, StateStore};

    let source = ColumnarOnlySource {
        rows: vec![json!({"id": 1}), json!({"id": 2})],
    };
    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());

    let result = Pipeline::new(&source, &sink)
        .with_state_store(Arc::clone(&store))
        .run()
        .await
        .expect("columnar path with a state store should succeed");

    assert_eq!(result.records_written, 2);
    let persisted = store
        .get("columnar-test")
        .await
        .unwrap()
        .map(|v| faucet_core::state_version::peel_versioned(&v));
    assert_eq!(
        persisted,
        Some(json!({"done": true})),
        "the columnar page's bookmark is persisted under the source's state key"
    );
}

/// A source that advertises `supports_columnar` but never overrides
/// `stream_batches` hits the defaulted error stream — proving the default fails
/// loudly rather than silently emitting nothing.
#[tokio::test]
async fn columnar_source_without_stream_batches_override_errors() {
    struct BadColumnarSource;
    #[async_trait]
    impl Source for BadColumnarSource {
        async fn fetch_with_context(
            &self,
            _context: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(Vec::new())
        }
        fn connector_name(&self) -> &'static str {
            "bad-columnar-source"
        }
        fn supports_columnar(&self) -> bool {
            true
        }
        // stream_batches intentionally NOT overridden → defaulted error stream.
    }

    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let result = Pipeline::new(&BadColumnarSource, &sink).run().await;
    match result {
        Err(FaucetError::Source(msg)) => {
            assert!(
                msg.contains("does not support columnar streaming"),
                "expected the defaulted unsupported-error, got: {msg}"
            );
        }
        other => panic!("expected a Source error from the default stream_batches, got: {other:?}"),
    }
}

// ── Governance on the columnar path (#636) ──────────────────────────────────
//
// The mocks are columnar-only, so a run that *succeeds* proves the columnar
// path was taken. That is what makes these assertions meaningful: governance is
// not merely "configured", it ran without the pipeline falling back to `Value`.

#[cfg(feature = "masking")]
#[tokio::test]
async fn masking_runs_on_the_columnar_path_and_the_sink_sees_masked_values() {
    use faucet_core::masking::{CompiledMasking, MaskAction, MaskRule, MaskingSpec, MatchSpec};

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "email": "ada@example.com"}),
            json!({"id": 2, "email": "grace@example.com"}),
        ],
    };
    let rows = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let sink = ColumnarOnlySink::new(Arc::clone(&rows), Arc::clone(&calls));
    let seen = Arc::clone(&sink.seen);

    let spec = MaskingSpec {
        description: None,
        key: None,
        rules: vec![MaskRule {
            name: Some("email".into()),
            matcher: MatchSpec {
                fields: vec!["email".into()],
                ..Default::default()
            },
            action: MaskAction::Redact { mask: json!("***") },
            applies_to: vec![],
        }],
    };
    let masking = Arc::new(CompiledMasking::compile(&spec).expect("compile masking"));

    let result = Pipeline::new(&source, &sink)
        .with_masking(masking)
        .run()
        .await
        .expect("masking must not disqualify the columnar path");

    assert_eq!(result.records_written, 2);
    let got = seen.lock().unwrap().clone();
    assert_eq!(got.len(), 2);
    for r in &got {
        assert_eq!(
            r["email"],
            json!("***"),
            "PII must be masked before the sink: {r}"
        );
    }
    assert_eq!(got[0]["id"], json!(1), "untouched columns survive");
}

/// Masking a numeric column turns its values into strings; the columnar path
/// widens that column to Utf8 instead of failing to re-encode the page.
#[cfg(feature = "masking")]
#[tokio::test]
async fn masking_a_numeric_column_on_the_columnar_path_widens_it() {
    use faucet_core::masking::{CompiledMasking, MaskAction, MaskRule, MaskingSpec, MatchSpec};

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "acct": 4111111111111111u64, "n": 7}),
            json!({"id": 2, "acct": 5500000000000004u64, "n": 8}),
        ],
    };
    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let seen = Arc::clone(&sink.seen);
    let rule = |matcher: MatchSpec| MaskRule {
        name: None,
        matcher,
        action: MaskAction::Hash,
        applies_to: vec![],
    };
    let spec = MaskingSpec {
        description: None,
        key: None,
        rules: vec![
            rule(MatchSpec {
                fields: vec!["id".into()],
                ..Default::default()
            }),
            rule(MatchSpec {
                field_pattern: Some("^acct$".into()),
                ..Default::default()
            }),
        ],
    };
    let result = Pipeline::new(&source, &sink)
        .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
        .run()
        .await
        .expect("a masked numeric column must not fail the page");
    assert_eq!(result.records_written, 2);
    let got = seen.lock().unwrap().clone();
    for r in &got {
        assert!(r["id"].is_string(), "{r}");
        assert!(r["acct"].is_string(), "{r}");
        assert!(r["n"].is_number(), "an unmasked column keeps its type: {r}");
    }
}

/// A string-only value detector cannot re-type a column, so the run stays on
/// the columnar path (the columnar-only mocks would fail otherwise).
#[cfg(feature = "masking")]
#[tokio::test]
async fn a_string_only_value_detector_keeps_the_columnar_path() {
    use faucet_core::masking::{
        CompiledMasking, Detector, MaskAction, MaskRule, MaskingSpec, MatchSpec,
    };

    let source = ColumnarOnlySource {
        rows: vec![json!({"id": 1, "contact": "ada@example.com"})],
    };
    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let seen = Arc::clone(&sink.seen);
    let spec = MaskingSpec {
        description: None,
        key: None,
        rules: vec![MaskRule {
            name: None,
            matcher: MatchSpec {
                value_detector: Some(Detector::Email),
                ..Default::default()
            },
            action: MaskAction::Hash,
            applies_to: vec![],
        }],
    };
    Pipeline::new(&source, &sink)
        .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
        .run()
        .await
        .expect("an email detector must not disqualify the columnar path");
    let got = seen.lock().unwrap().clone();
    assert_eq!(got[0]["id"], json!(1));
    assert_ne!(got[0]["contact"], json!("ada@example.com"));
}

/// A value detector that matches integers (`credit_card`) would widen a
/// numeric column only from the first page holding a card number, so the
/// sink would see Int64 on page 1 and Utf8 on page 2 (#862 M-016). Such a run
/// takes the row path; both columnar entry points stay unused.
#[cfg(feature = "masking")]
#[tokio::test]
async fn a_number_matching_value_detector_takes_the_row_path() {
    use faucet_core::masking::{
        CompiledMasking, Detector, MaskAction, MaskRule, MaskingSpec, MatchSpec,
    };

    struct DualSource {
        batch_calls: Arc<AtomicUsize>,
    }
    fn pages() -> Vec<Vec<Value>> {
        vec![
            vec![json!({"id": 1, "acct": 12345u64})],
            vec![json!({"id": 2, "acct": 4111111111111111u64})],
        ]
    }
    #[async_trait]
    impl Source for DualSource {
        async fn fetch_with_context(
            &self,
            _c: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(pages().concat())
        }
        fn stream_pages<'a>(
            &'a self,
            _c: &'a HashMap<String, Value>,
            _b: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
            let n = pages().len();
            Box::pin(futures::stream::iter(pages().into_iter().enumerate().map(
                move |(i, records)| {
                    Ok(StreamPage {
                        records,
                        bookmark: (i + 1 == n).then(|| json!({"done": true})),
                    })
                },
            )))
        }
        fn supports_columnar(&self) -> bool {
            true
        }
        fn stream_batches<'a>(
            &'a self,
            _c: &'a HashMap<String, Value>,
            _b: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>> {
            self.batch_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::stream::iter(pages().into_iter().map(|rows| {
                Ok(ColumnarPage::new(
                    values_to_record_batch_inferred(&rows).unwrap(),
                    None,
                ))
            })))
        }
    }
    struct DualSink {
        columnar_calls: Arc<AtomicUsize>,
        seen: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Sink for DualSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.seen.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        fn supports_columnar(&self) -> bool {
            true
        }
        async fn write_batch_columnar(
            &self,
            batch: &arrow::array::RecordBatch,
        ) -> Result<usize, FaucetError> {
            self.columnar_calls.fetch_add(1, Ordering::SeqCst);
            Ok(batch.num_rows())
        }
    }

    let batch_calls = Arc::new(AtomicUsize::new(0));
    let columnar_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let source = DualSource {
        batch_calls: Arc::clone(&batch_calls),
    };
    let sink = DualSink {
        columnar_calls: Arc::clone(&columnar_calls),
        seen: Arc::clone(&seen),
    };
    let spec = MaskingSpec {
        description: None,
        key: None,
        rules: vec![MaskRule {
            name: None,
            matcher: MatchSpec {
                value_detector: Some(Detector::CreditCard),
                ..Default::default()
            },
            action: MaskAction::Hash,
            applies_to: vec![],
        }],
    };
    let result = Pipeline::new(&source, &sink)
        .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
        .run()
        .await
        .expect("row-path run");

    assert_eq!(result.records_written, 2);
    assert_eq!(
        batch_calls.load(Ordering::SeqCst),
        0,
        "stream_batches unused"
    );
    assert_eq!(
        columnar_calls.load(Ordering::SeqCst),
        0,
        "write_batch_columnar unused"
    );
    let got = seen.lock().unwrap().clone();
    for column in ["id", "acct"] {
        assert!(
            got.iter().all(|r| r[column].is_string()),
            "`{column}` keeps one JSON type on every page: {got:?}"
        );
    }
    assert_eq!(
        got[0]["acct"],
        json!("12345"),
        "a non-card value keeps its digits"
    );
    assert_ne!(
        got[1]["acct"],
        json!("4111111111111111"),
        "the card number is masked"
    );
}

/// A non-quarantining quality policy (`abort`) must run *on* the columnar path
/// and stop the run — proving the pass executed rather than being skipped.
#[cfg(feature = "quality")]
#[tokio::test]
async fn a_quality_abort_fires_on_the_columnar_path() {
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    let source = ColumnarOnlySource {
        rows: vec![json!({"id": 1, "email": null})],
    };
    let rows = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let sink = ColumnarOnlySink::new(Arc::clone(&rows), Arc::clone(&calls));

    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Abort,
        }],
        batch: vec![],
    };
    let quality = Arc::new(CompiledQuality::compile(&spec).expect("compile quality"));

    let err = Pipeline::new(&source, &sink)
        .with_quality(quality)
        .run()
        .await
        .expect_err("the abort check must fail the run");
    assert!(
        matches!(err, FaucetError::QualityFailure { .. }),
        "quality must run on the columnar path; got {err:?}"
    );
    assert_eq!(
        rows.load(Ordering::SeqCst),
        0,
        "an abort writes nothing from the page"
    );
}

/// Quarantine now runs **on** the columnar path: the offending rows go to the
/// DLQ, the survivors are written, and the run stays green. With columnar-only
/// mocks a successful run is itself proof the fast path was taken.
#[cfg(feature = "quality")]
#[tokio::test]
async fn a_quarantining_quality_policy_routes_to_the_dlq_on_the_columnar_path() {
    use faucet_core::dlq::DlqConfig;
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    struct CapturingDlq {
        seen: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Sink for CapturingDlq {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.seen.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "capturing-dlq"
        }
    }

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "email": "ada@example.com"}),
            json!({"id": 2, "email": null}),
            json!({"id": 3, "email": "hopper@example.com"}),
        ],
    };
    let rows = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let sink = ColumnarOnlySink::new(Arc::clone(&rows), Arc::clone(&calls));
    let seen = Arc::clone(&sink.seen);
    let dlq_seen = Arc::new(std::sync::Mutex::new(Vec::new()));

    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Quarantine,
        }],
        batch: vec![],
    };
    let quality = Arc::new(CompiledQuality::compile(&spec).expect("compile quality"));

    let result = Pipeline::new(&source, &sink)
        .with_quality(quality)
        .with_dlq(DlqConfig::new(Arc::new(CapturingDlq {
            seen: Arc::clone(&dlq_seen),
        })))
        .run()
        .await
        .expect("quarantine must not fail the run on the columnar path");

    // Two survivors written columnar, one row dead-lettered.
    assert_eq!(result.records_written, 2);
    let written = seen.lock().unwrap().clone();
    assert_eq!(written.len(), 2);
    assert!(
        written.iter().all(|r| r["email"] != json!(null)),
        "the offending row must not reach the sink: {written:?}"
    );
    let envelopes = dlq_seen.lock().unwrap().clone();
    assert_eq!(envelopes.len(), 1, "exactly one envelope: {envelopes:?}");
    assert_eq!(
        result.dlq.map(|d| d.records_dlq),
        Some(1),
        "the run result reports the DLQ count"
    );
}

/// The per-page DLQ budget is enforced on the columnar path too — and the
/// overshoot is still **written** before the run aborts, so quarantined rows
/// are never dropped on the way out.
#[cfg(feature = "quality")]
#[tokio::test]
async fn the_dlq_budget_aborts_on_the_columnar_path_after_writing_the_envelopes() {
    use faucet_core::dlq::DlqConfig;
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    struct CapturingDlq {
        seen: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Sink for CapturingDlq {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.seen.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "capturing-dlq"
        }
    }

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "email": null}),
            json!({"id": 2, "email": null}),
        ],
    };
    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let dlq_seen = Arc::new(std::sync::Mutex::new(Vec::new()));

    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Quarantine,
        }],
        batch: vec![],
    };
    let mut dlq = DlqConfig::new(Arc::new(CapturingDlq {
        seen: Arc::clone(&dlq_seen),
    }));
    dlq.max_failures_per_page = Some(1); // 2 quarantined > 1 → trips

    let err = Pipeline::new(&source, &sink)
        .with_quality(Arc::new(CompiledQuality::compile(&spec).unwrap()))
        .with_dlq(dlq)
        .run()
        .await
        .expect_err("exceeding the budget must abort");
    assert!(err.to_string().contains("budget exceeded"), "{err}");
    assert_eq!(
        dlq_seen.lock().unwrap().len(),
        2,
        "the overshoot is written before aborting — losing those rows would be worse"
    );
}

#[cfg(feature = "quality")]
#[tokio::test]
async fn columnar_dlq_metrics_track_success_budget_and_refused_writes() {
    use faucet_core::dlq::DlqConfig;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    struct Dlq(bool);
    #[async_trait]
    impl Sink for Dlq {
        async fn write_batch(&self, rows: &[Value]) -> Result<usize, FaucetError> {
            if self.0 {
                Err(FaucetError::Sink("DLQ rejected batch".into()))
            } else {
                Ok(rows.len())
            }
        }

        fn connector_name(&self) -> &'static str {
            "telemetry-dlq"
        }
    }

    for (scope, refused) in [
        (None, false),
        (Some("per_page"), false),
        (Some("total"), false),
        (None, true),
    ] {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let source = ColumnarOnlySource {
            rows: vec![json!({"email": null}), json!({"email": "a@x"})],
        };
        let sink = FlushCountingSink::default();
        let mut dlq = DlqConfig::new(Arc::new(Dlq(refused)));
        if scope == Some("per_page") {
            dlq.max_failures_per_page = Some(0);
        } else if scope == Some("total") {
            dlq.max_failures_total = Some(0);
        }
        let result = Pipeline::new(&source, &sink)
            .with_name("columnar_metrics")
            .with_row("r1")
            .with_quality(quarantine_null_email())
            .with_dlq(dlq)
            .run()
            .await;
        assert_eq!(result.is_err(), scope.is_some() || refused, "{result:?}");

        let snapshot = snapshotter.snapshot().into_vec();
        let metric = |name: &str, label: (&str, &str)| {
            snapshot.iter().find_map(|(key, _, _, value)| {
                let key = key.key();
                (key.name() == name
                    && key
                        .labels()
                        .any(|l| l.key() == "pipeline" && l.value() == "columnar_metrics")
                    && key.labels().any(|l| l.key() == "row" && l.value() == "r1")
                    && key
                        .labels()
                        .any(|l| l.key() == label.0 && l.value() == label.1))
                .then_some(value)
            })
        };
        assert!(matches!(
            metric("faucet_sink_dlq_write_duration_seconds", ("dlq_connector", "telemetry-dlq")),
            Some(DebugValue::Histogram(values)) if values.len() == 1
        ));
        let records = metric(
            "faucet_sink_dlq_records_total",
            ("dlq_connector", "telemetry-dlq"),
        );
        let pages = metric("faucet_sink_dlq_pages_total", ("reason", "quality"));
        let errors = metric(
            "faucet_sink_dlq_errors_total",
            ("dlq_connector", "telemetry-dlq"),
        );
        if refused {
            assert!(records.is_none() && pages.is_none());
            assert_eq!(errors, Some(&DebugValue::Counter(1)));
        } else {
            assert_eq!(records, Some(&DebugValue::Counter(1)));
            assert_eq!(pages, Some(&DebugValue::Counter(1)));
            assert!(errors.is_none());
        }
        if let Some(scope) = scope {
            assert_eq!(
                metric("faucet_sink_dlq_budget_exceeded_total", ("scope", scope)),
                Some(&DebugValue::Counter(1))
            );
        }
    }
}

/// The governance result must be identical whichever path ran it. Same records,
/// same masking policy, through the columnar mocks and through `Value`-capable
/// ones — the outputs must match exactly.
#[cfg(feature = "masking")]
#[tokio::test]
async fn columnar_governance_matches_the_value_path() {
    use faucet_core::masking::{CompiledMasking, MaskAction, MaskRule, MaskingSpec, MatchSpec};

    /// A source/sink pair that works on the `Value` path only.
    struct ValueSource {
        rows: Vec<Value>,
    }
    #[async_trait]
    impl Source for ValueSource {
        async fn fetch_with_context(
            &self,
            _c: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.rows.clone())
        }
    }
    struct ValueSink {
        seen: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Sink for ValueSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.seen.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "value-sink"
        }
    }

    let records = vec![
        json!({"id": 1, "email": "ada@example.com", "note": "keep"}),
        json!({"id": 2, "email": "grace@example.com", "note": "keep"}),
    ];
    let spec = MaskingSpec {
        description: None,
        key: None,
        rules: vec![MaskRule {
            name: Some("email".into()),
            matcher: MatchSpec {
                fields: vec!["email".into()],
                ..Default::default()
            },
            action: MaskAction::Redact { mask: json!("***") },
            applies_to: vec![],
        }],
    };

    // Columnar path.
    let c_sink =
        ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let c_seen = Arc::clone(&c_sink.seen);
    Pipeline::new(
        &ColumnarOnlySource {
            rows: records.clone(),
        },
        &c_sink,
    )
    .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
    .run()
    .await
    .expect("columnar run");

    // Value path.
    let v_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    Pipeline::new(
        &ValueSource {
            rows: records.clone(),
        },
        &ValueSink {
            seen: Arc::clone(&v_seen),
        },
    )
    .with_masking(Arc::new(CompiledMasking::compile(&spec).unwrap()))
    .run()
    .await
    .expect("value run");

    assert_eq!(
        c_seen.lock().unwrap().clone(),
        v_seen.lock().unwrap().clone(),
        "governance output must be identical across paths"
    );
}

/// A DLQ in front of a sink that reports per-row outcomes keeps the run on the
/// row path: the one rejected row goes to the DLQ and the rest are written,
/// exactly as when the pair could not speak Arrow.
#[tokio::test]
async fn a_dlq_before_a_per_row_sink_keeps_rejected_rows_out_of_the_columnar_path() {
    use faucet_core::dlq::{BatchAtomicity, DlqConfig};

    struct PerRowSink {
        columnar_calls: AtomicUsize,
        written: std::sync::Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl Sink for PerRowSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.written.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        async fn write_batch_partial(
            &self,
            records: &[Value],
        ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
            let mut out = Vec::new();
            for r in records {
                if r["id"] == json!(2) {
                    out.push(Err(FaucetError::Sink("rejected".into())));
                } else {
                    self.written.lock().unwrap().push(r.clone());
                    out.push(Ok(()));
                }
            }
            Ok(out)
        }
        fn batch_atomicity(&self) -> BatchAtomicity {
            BatchAtomicity::PerRow
        }
        fn supports_columnar(&self) -> bool {
            true
        }
        async fn write_batch_columnar(
            &self,
            _batch: &arrow::array::RecordBatch,
        ) -> Result<usize, FaucetError> {
            self.columnar_calls.fetch_add(1, Ordering::SeqCst);
            Err(FaucetError::Sink(
                "one row rejected; the whole load fails".into(),
            ))
        }
    }
    struct Both(Vec<Value>);
    #[async_trait]
    impl Source for Both {
        async fn fetch_with_context(
            &self,
            _c: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(self.0.clone())
        }
        fn supports_columnar(&self) -> bool {
            true
        }
        fn stream_batches<'a>(
            &'a self,
            _context: &'a HashMap<String, Value>,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>> {
            let batch = values_to_record_batch_inferred(&self.0).unwrap();
            Box::pin(futures::stream::once(async move {
                Ok(ColumnarPage::new(batch, None))
            }))
        }
    }
    struct Dlq(std::sync::Mutex<Vec<Value>>);
    #[async_trait]
    impl Sink for Dlq {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
    }

    let source = Both(vec![json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
    let sink = PerRowSink {
        columnar_calls: AtomicUsize::new(0),
        written: std::sync::Mutex::new(Vec::new()),
    };
    let dlq = Arc::new(Dlq(std::sync::Mutex::new(Vec::new())));
    let result = Pipeline::new(&source, &sink)
        .with_dlq(DlqConfig::new(Arc::clone(&dlq) as Arc<dyn Sink>))
        .run()
        .await
        .expect("the rejected row is dead-lettered, not fatal");
    assert_eq!(sink.columnar_calls.load(Ordering::SeqCst), 0);
    assert_eq!(result.records_written, 2);
    assert_eq!(
        *sink.written.lock().unwrap(),
        vec![json!({"id": 1}), json!({"id": 3})]
    );
    let envelopes = dlq.0.lock().unwrap().clone();
    assert_eq!(envelopes.len(), 1);
    assert_eq!(envelopes[0]["payload"], json!({"id": 2}));
}

/// A columnar source yielding one batch per page, optionally failing after
/// some pages. Its row path errors, so a run that succeeds took the fast path.
struct PagedColumnarSource {
    pages: Vec<(Vec<Value>, Option<Value>)>,
    fail_after: Option<usize>,
}

#[async_trait]
impl Source for PagedColumnarSource {
    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("value path must not be used".into()))
    }

    fn state_key(&self) -> Option<String> {
        Some("columnar-paged".to_string())
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    fn stream_batches<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>> {
        Box::pin(async_stream::stream! {
            for (i, (rows, bookmark)) in self.pages.iter().enumerate() {
                let batch = values_to_record_batch_inferred(rows).unwrap();
                yield Ok(ColumnarPage::new(batch, bookmark.clone()));
                if self.fail_after == Some(i + 1) {
                    yield Err(FaucetError::Source("connection lost".into()));
                    return;
                }
            }
        })
    }
}

/// A columnar sink that counts flushes; its row path errors.
#[derive(Default)]
struct FlushCountingSink {
    columnar_calls: AtomicUsize,
    row_calls: AtomicUsize,
    flushes: AtomicUsize,
}

#[async_trait]
impl Sink for FlushCountingSink {
    async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
        self.row_calls.fetch_add(1, Ordering::SeqCst);
        Err(FaucetError::Sink("value path must not be used".into()))
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.columnar_calls.fetch_add(1, Ordering::SeqCst);
        Ok(batch.num_rows())
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

impl FlushCountingSink {
    fn assert_columnar(&self) {
        assert!(self.columnar_calls.load(Ordering::SeqCst) > 0);
        assert_eq!(self.row_calls.load(Ordering::SeqCst), 0);
    }
}

/// A DLQ that makes envelopes durable only in `flush`, like a file or
/// object-store sink that publishes its part file there.
#[derive(Default)]
struct CommitOnFlushDlq {
    buffered: std::sync::Mutex<Vec<Value>>,
    committed: Arc<std::sync::Mutex<Vec<Value>>>,
    fail_flush: bool,
}

#[async_trait]
impl Sink for CommitOnFlushDlq {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.buffered.lock().unwrap().extend_from_slice(records);
        Ok(records.len())
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        if self.fail_flush {
            return Err(FaucetError::Sink("dlq unavailable".into()));
        }
        let mut buffered = self.buffered.lock().unwrap();
        self.committed.lock().unwrap().append(&mut buffered);
        Ok(())
    }
}

/// A state store recording, at each write, how many envelopes the DLQ had
/// committed.
struct WatchingStore {
    committed: Arc<std::sync::Mutex<Vec<Value>>>,
    puts: std::sync::Mutex<Vec<(Value, usize)>>,
}

#[async_trait]
impl faucet_core::StateStore for WatchingStore {
    async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
        Ok(None)
    }
    async fn put(&self, _key: &str, value: &Value) -> Result<(), FaucetError> {
        let committed = self.committed.lock().unwrap().len();
        let bookmark = faucet_core::state_version::peel_versioned(value);
        self.puts.lock().unwrap().push((bookmark, committed));
        Ok(())
    }
    async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
        Ok(())
    }
}

#[cfg(feature = "quality")]
fn quarantine_null_email() -> Arc<faucet_core::quality::CompiledQuality> {
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};
    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Quarantine,
        }],
        batch: vec![],
    };
    Arc::new(CompiledQuality::compile(&spec).unwrap())
}

#[cfg(feature = "quality")]
#[tokio::test]
async fn a_quarantining_policy_on_the_columnar_path_flushes_the_dlq_before_the_bookmark() {
    let source = PagedColumnarSource {
        pages: vec![
            (
                vec![
                    json!({"id": 1, "email": "a@x"}),
                    json!({"id": 2, "email": null}),
                ],
                Some(json!({"page": 0})),
            ),
            (
                vec![
                    json!({"id": 3, "email": null}),
                    json!({"id": 4, "email": "b@x"}),
                ],
                Some(json!({"page": 1})),
            ),
        ],
        fail_after: None,
    };
    let sink = FlushCountingSink::default();
    let dlq = Arc::new(CommitOnFlushDlq::default());
    let store = Arc::new(WatchingStore {
        committed: Arc::clone(&dlq.committed),
        puts: std::sync::Mutex::new(Vec::new()),
    });
    let result = Pipeline::new(&source, &sink)
        .with_quality(quarantine_null_email())
        .with_dlq(faucet_core::dlq::DlqConfig::new(dlq.clone()))
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap();
    sink.assert_columnar();
    assert_eq!(result.records_written, 2);
    assert_eq!(dlq.committed.lock().unwrap().len(), 2);
    assert_eq!(
        *store.puts.lock().unwrap(),
        vec![(json!({"page": 0}), 1), (json!({"page": 1}), 2)],
        "each bookmark is written only after its page's envelopes are durable"
    );
}

#[cfg(feature = "quality")]
#[tokio::test]
async fn a_source_error_on_the_columnar_path_flushes_sink_and_dlq() {
    let source = PagedColumnarSource {
        pages: vec![(
            vec![
                json!({"id": 1, "email": "a@x"}),
                json!({"id": 2, "email": null}),
            ],
            None,
        )],
        fail_after: Some(1),
    };
    let sink = FlushCountingSink::default();
    let dlq = Arc::new(CommitOnFlushDlq::default());
    let err = Pipeline::new(&source, &sink)
        .with_quality(quarantine_null_email())
        .with_dlq(faucet_core::dlq::DlqConfig::new(dlq.clone()))
        .run()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("connection lost"), "{err}");
    sink.assert_columnar();
    assert_eq!(dlq.committed.lock().unwrap().len(), 1);
    assert_eq!(sink.flushes.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "quality")]
#[tokio::test]
async fn a_failed_dlq_flush_on_the_columnar_path_keeps_the_bookmark_back() {
    let source = PagedColumnarSource {
        pages: vec![(
            vec![
                json!({"id": 1, "email": "a@x"}),
                json!({"id": 2, "email": null}),
            ],
            Some(json!({"page": 0})),
        )],
        fail_after: None,
    };
    let sink = FlushCountingSink::default();
    let dlq = Arc::new(CommitOnFlushDlq {
        fail_flush: true,
        ..CommitOnFlushDlq::default()
    });
    let store = Arc::new(WatchingStore {
        committed: Arc::clone(&dlq.committed),
        puts: std::sync::Mutex::new(Vec::new()),
    });
    let err = Pipeline::new(&source, &sink)
        .with_quality(quarantine_null_email())
        .with_dlq(faucet_core::dlq::DlqConfig::new(dlq.clone()))
        .with_state_store(store.clone())
        .run()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("DLQ sink flush failed"), "{err}");
    sink.assert_columnar();
    assert!(store.puts.lock().unwrap().is_empty());
}

/// A columnar sink that reports a fixed destination schema.
struct SchemaColumnarSink;

#[async_trait]
impl Sink for SchemaColumnarSink {
    async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
        Err(FaucetError::Sink("value path must not be used".into()))
    }
    fn supports_columnar(&self) -> bool {
        true
    }
    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        Ok(batch.num_rows())
    }
    async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
        Ok(Some(json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "email": {"type": ["string", "null"]}}
        })))
    }
}

/// A drift `fail` on the columnar path writes the page's quarantined rows to
/// the DLQ before the run stops.
#[cfg(feature = "quality")]
#[tokio::test]
async fn a_drift_failure_on_the_columnar_path_keeps_the_quarantined_rows() {
    use faucet_core::dlq::DlqConfig;
    use faucet_core::drift::{SchemaDriftPolicy, SchemaDriftSpec};
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    struct CapturingDlq(Arc<std::sync::Mutex<Vec<Value>>>);
    #[async_trait]
    impl Sink for CapturingDlq {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
    }

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "email": null, "extra": "x"}),
            json!({"id": 2, "email": "a@example.com", "extra": "y"}),
        ],
    };
    let quality = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Quarantine,
        }],
        batch: vec![],
    };
    let drift: SchemaDriftSpec = serde_json::from_value(json!({"on_drift": "fail"})).unwrap();
    let dlq_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let err = Pipeline::new(&source, &SchemaColumnarSink)
        .with_quality(Arc::new(CompiledQuality::compile(&quality).unwrap()))
        .with_schema_drift(SchemaDriftPolicy::compile(&drift))
        .with_dlq(DlqConfig::new(Arc::new(CapturingDlq(Arc::clone(
            &dlq_seen,
        )))))
        .run()
        .await
        .expect_err("drift fail stops the run");
    assert!(err.to_string().contains("extra"), "{err}");
    assert_eq!(dlq_seen.lock().unwrap().len(), 1);
}

/// A columnar sink reporting `{id, name}` and recording each batch's columns.
type Seen = Arc<std::sync::Mutex<Vec<(Vec<String>, usize)>>>;

struct IdNameSink(Seen);

#[async_trait]
impl Sink for IdNameSink {
    async fn write_batch(&self, _records: &[Value]) -> Result<usize, FaucetError> {
        Err(FaucetError::Sink("value path must not be used".into()))
    }
    fn supports_columnar(&self) -> bool {
        true
    }
    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        let names = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        self.0.lock().unwrap().push((names, batch.num_rows()));
        Ok(batch.num_rows())
    }
    async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
        Ok(Some(json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "name": {"type": ["string", "null"]}}
        })))
    }
}

/// `on_drift: ignore` on the columnar path hands the sink no column for the
/// ignored field (it used to arrive as an all-null column).
#[tokio::test]
async fn ignore_drops_the_ignored_columns_on_the_columnar_path() {
    use faucet_core::drift::{SchemaDriftPolicy, SchemaDriftSpec};
    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "name": "a", "extra": "x"}),
            json!({"id": 2, "name": "b", "extra": "y"}),
        ],
    };
    let drift: SchemaDriftSpec = serde_json::from_value(json!({"on_drift": "ignore"})).unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    Pipeline::new(&source, &IdNameSink(Arc::clone(&seen)))
        .with_schema_drift(SchemaDriftPolicy::compile(&drift))
        .run()
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let mut names = seen[0].0.clone();
    names.sort();
    assert_eq!(names, vec!["id", "name"]);
    assert_eq!(seen[0].1, 2);
}

/// When every field is ignored the sink still sees every row (as `{}`), the
/// same as the Value path.
#[tokio::test]
async fn ignoring_every_column_keeps_the_row_count() {
    use faucet_core::drift::{SchemaDriftPolicy, SchemaDriftSpec};
    let source = ColumnarOnlySource {
        rows: vec![json!({"zz": 1}), json!({"zz": 2}), json!({"zz": 3})],
    };
    let drift: SchemaDriftSpec = serde_json::from_value(json!({"on_drift": "ignore"})).unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    Pipeline::new(&source, &IdNameSink(Arc::clone(&seen)))
        .with_schema_drift(SchemaDriftPolicy::compile(&drift))
        .run()
        .await
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].0.is_empty());
    assert_eq!(seen[0].1, 3);
}

/// A cancel before the first batch stops the columnar path at once.
#[tokio::test]
async fn a_cancelled_columnar_run_writes_nothing() {
    let source = ColumnarOnlySource {
        rows: vec![json!({"id": 1})],
    };
    let rows = Arc::new(AtomicUsize::new(0));
    let sink = ColumnarOnlySink::new(Arc::clone(&rows), Arc::new(AtomicUsize::new(0)));
    let cancel = faucet_core::CancellationToken::new();
    cancel.cancel();
    let result = Pipeline::new(&source, &sink)
        .with_cancel(cancel)
        .run()
        .await
        .unwrap();
    assert_eq!(result.records_written, 0);
    assert_eq!(rows.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "quality")]
#[tokio::test]
async fn the_total_dlq_budget_aborts_on_the_columnar_path() {
    use faucet_core::dlq::DlqConfig;
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    struct CapturingDlq {
        seen: Arc<std::sync::Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Sink for CapturingDlq {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.seen.lock().unwrap().extend_from_slice(records);
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "capturing-dlq"
        }
    }

    let source = ColumnarOnlySource {
        rows: vec![
            json!({"id": 1, "email": null}),
            json!({"id": 2, "email": null}),
        ],
    };
    let sink = ColumnarOnlySink::new(Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let dlq_seen = Arc::new(std::sync::Mutex::new(Vec::new()));

    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "email".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Quarantine,
        }],
        batch: vec![],
    };
    let mut dlq = DlqConfig::new(Arc::new(CapturingDlq {
        seen: Arc::clone(&dlq_seen),
    }));
    dlq.max_failures_total = Some(1);

    let err = Pipeline::new(&source, &sink)
        .with_quality(Arc::new(CompiledQuality::compile(&spec).unwrap()))
        .with_dlq(dlq)
        .run()
        .await
        .expect_err("exceeding the budget must abort");
    assert!(err.to_string().contains("budget exceeded"), "{err}");
    assert_eq!(
        dlq_seen.lock().unwrap().len(),
        2,
        "the overshoot is written before aborting — losing those rows would be worse"
    );
}

/// A columnar sink whose second flush fails.
#[derive(Default)]
struct SecondFlushFails(FlushCountingSink);

#[async_trait]
impl Sink for SecondFlushFails {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.0.write_batch(records).await
    }

    fn supports_columnar(&self) -> bool {
        true
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.0.write_batch_columnar(batch).await
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        match self.0.flushes.fetch_add(1, Ordering::SeqCst) {
            1 => Err(FaucetError::Sink("store refused".into())),
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn a_failed_columnar_run_confirms_the_rows_of_completed_checkpoints() {
    let source = PagedColumnarSource {
        pages: vec![
            (vec![json!({"id": 1}), json!({"id": 2})], Some(json!(1))),
            (vec![json!({"id": 3})], Some(json!(2))),
        ],
        fail_after: None,
    };
    let sink = SecondFlushFails::default();
    let accounts = Arc::new(faucet_core::RowAccounts::new());
    let err = Pipeline::new(&source, &sink)
        .with_row_accounts(Arc::clone(&accounts))
        .run()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("store refused"), "{err}");
    sink.0.assert_columnar();
    let rows = accounts.snapshot();
    assert_eq!((rows.accepted, rows.confirmed), (3, 2));
}

struct ScalarSource {
    batches: bool,
    reads: AtomicUsize,
}

#[async_trait]
impl Source for ScalarSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source(
            "the scalar read must use one stream".into(),
        ))
    }

    fn stream_scalar_pages<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        _: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;

        self.reads.fetch_add(1, Ordering::SeqCst);
        Some(Box::pin(futures::stream::iter((1..=2).map(|id| {
            let records = vec![json!({"id": id})];
            Ok(if self.batches {
                let batch = values_to_record_batch_inferred(&records).unwrap();
                ScalarReadPage::Batch(ColumnarPage::new(batch, None))
            } else {
                ScalarReadPage::Rows(StreamPage {
                    records,
                    bookmark: None,
                })
            })
        }))))
    }
}

#[derive(Default)]
struct ScalarSink {
    rows: std::sync::Mutex<Vec<Value>>,
    batches: AtomicUsize,
}

#[async_trait]
impl Sink for ScalarSink {
    fn accepts_scalar_batches(&self) -> bool {
        true
    }

    async fn write_batch(&self, rows: &[Value]) -> Result<usize, FaucetError> {
        self.rows.lock().unwrap().extend_from_slice(rows);
        Ok(rows.len())
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.batches.fetch_add(1, Ordering::SeqCst);
        self.write_batch(&faucet_core::columnar::record_batch_to_values(batch)?)
            .await
    }
}

#[tokio::test]
async fn scalar_read_keeps_its_first_page_and_reuses_the_same_stream_for_rows() {
    for batches in [false, true] {
        let source = ScalarSource {
            batches,
            reads: AtomicUsize::new(0),
        };
        let sink = ScalarSink::default();
        let result = Pipeline::new(&source, &sink).run().await.unwrap();
        assert_eq!(result.records_written, 2);
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            sink.batches.load(Ordering::SeqCst),
            if batches { 2 } else { 0 }
        );
        assert_eq!(
            *sink.rows.lock().unwrap(),
            [json!({"id": 1}), json!({"id": 2})]
        );
    }
}

/// A scalar source that yields one batch page, then a demoted rows page, then
/// (when `batch_after_rows`) a batch again, which is an error.
struct DemotingSource {
    batch_after_rows: bool,
}

#[async_trait]
impl Source for DemotingSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("the scalar read must be used".into()))
    }

    fn stream_scalar_pages<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        _: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;

        let batch = |id: i64| {
            let batch = values_to_record_batch_inferred(&[json!({"id": id})]).unwrap();
            Ok(ScalarReadPage::Batch(ColumnarPage::new(batch, None)))
        };
        let rows = |ids: &[i64]| {
            Ok(ScalarReadPage::Rows(StreamPage {
                records: ids.iter().map(|id| json!({"id": id})).collect(),
                bookmark: None,
            }))
        };
        let mut pages = vec![batch(1), rows(&[2, 3])];
        if self.batch_after_rows {
            pages.push(batch(4));
        }
        Some(Box::pin(futures::stream::iter(pages)))
    }
}

#[tokio::test]
async fn a_rows_page_after_a_batch_is_written_through_the_sinks_row_entry() {
    let source = DemotingSource {
        batch_after_rows: false,
    };
    let sink = ScalarSink::default();
    let accounts = Arc::new(faucet_core::RowAccounts::new());
    let result = Pipeline::new(&source, &sink)
        .with_row_accounts(Arc::clone(&accounts))
        .run()
        .await
        .unwrap();
    assert_eq!(result.records_written, 3);
    // The batch went to the columnar entry, the rows page to the row entry.
    assert_eq!(sink.batches.load(Ordering::SeqCst), 1);
    assert_eq!(
        *sink.rows.lock().unwrap(),
        [json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]
    );
    let rows = accounts.snapshot();
    assert_eq!((rows.offered, rows.accepted), (3, 3));
    assert!(rows.balanced());
}

#[tokio::test]
async fn a_batch_after_a_rows_page_fails_the_read() {
    let source = DemotingSource {
        batch_after_rows: true,
    };
    let sink = ScalarSink::default();
    let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
    assert!(matches!(err, FaucetError::Source(_)), "{err}");
    assert!(err.to_string().contains("scalar batch after a rows page"));
}

/// A sink whose row entry refuses everything: the rows page of a demoted read
/// fails the run with the sink's own error, class `Sink`, as the row path does.
#[derive(Default)]
struct RefusingRowSink(ScalarSink);

#[async_trait]
impl Sink for RefusingRowSink {
    fn accepts_scalar_batches(&self) -> bool {
        true
    }

    async fn write_batch(&self, _: &[Value]) -> Result<usize, FaucetError> {
        Err(FaucetError::Sink("row entry refused".into()))
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.0.write_batch_columnar(batch).await
    }
}

#[tokio::test]
async fn a_refusal_in_the_rows_arm_keeps_the_sinks_error_class() {
    let source = DemotingSource {
        batch_after_rows: false,
    };
    let sink = RefusingRowSink::default();
    let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
    assert!(
        matches!(&err, FaucetError::Sink(m) if m == "row entry refused"),
        "{err}"
    );
}

/// A wrapper that defines a row write entry of its own must never be offered
/// scalar batches: `forward_sink!` withholds `accepts_scalar_batches` whenever
/// the wrapper excepts `write_batch`, `write_batch_reported` or
/// `write_governed` (defence in depth for #1191).
struct CountingWrapper<S>(S);

#[async_trait]
impl<S: Sink> Sink for CountingWrapper<S> {
    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        self.0.write_batch(records).await
    }

    faucet_core::forward_sink!(0; except write_batch);
}

struct ReportedWrapper<S>(S);

#[async_trait]
impl<S: Sink> Sink for ReportedWrapper<S> {
    async fn write_batch_reported(
        &self,
        records: &[Value],
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        self.0.write_batch_reported(records).await
    }

    faucet_core::forward_sink!(0; except write_batch_reported);
}

#[test]
fn a_wrapper_with_its_own_row_entry_is_never_offered_scalar_batches() {
    assert!(ScalarSink::default().accepts_scalar_batches());
    assert!(!CountingWrapper(ScalarSink::default()).accepts_scalar_batches());
    assert!(!ReportedWrapper(ScalarSink::default()).accepts_scalar_batches());
}

/// A scalar source whose read is whatever `make` builds: lets a test script the
/// first page (an error, nothing at all, a read that never answers).
struct ScriptedScalarSource(fn() -> faucet_core::columnar::ScalarRead<'static>);

#[async_trait]
impl Source for ScriptedScalarSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("the scalar read must be used".into()))
    }

    fn stream_scalar_pages<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        _: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        Some((self.0)())
    }
}

/// A scalar-accepting sink that counts its flushes.
#[derive(Default)]
struct ScalarFlushSink {
    inner: ScalarSink,
    flushes: AtomicUsize,
}

#[async_trait]
impl Sink for ScalarFlushSink {
    fn accepts_scalar_batches(&self) -> bool {
        true
    }

    async fn write_batch(&self, rows: &[Value]) -> Result<usize, FaucetError> {
        self.inner.write_batch(rows).await
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.inner.write_batch_columnar(batch).await
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn a_scalar_read_whose_first_page_fails_reports_that_error_and_writes_nothing() {
    let source = ScriptedScalarSource(|| {
        Box::pin(futures::stream::iter([Err(FaucetError::Source(
            "first page refused".into(),
        ))]))
    });
    let sink = ScalarFlushSink::default();
    let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
    assert!(
        matches!(&err, FaucetError::Source(m) if m == "first page refused"),
        "{err}"
    );
    assert!(sink.inner.rows.lock().unwrap().is_empty());
    assert_eq!(sink.inner.batches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_scalar_read_with_no_pages_ends_ok_with_nothing_written() {
    let source = ScriptedScalarSource(|| Box::pin(futures::stream::empty()));
    let sink = ScalarFlushSink::default();
    let result = Pipeline::new(&source, &sink).run().await.unwrap();
    assert_eq!(result.records_written, 0);
    assert!(sink.inner.rows.lock().unwrap().is_empty());
    assert!(
        sink.flushes.load(Ordering::SeqCst) >= 1,
        "the sink is still flushed at the end of an empty read"
    );
}

#[tokio::test]
async fn a_cancel_while_the_first_scalar_page_is_in_flight_ends_the_run_ok_and_flushes() {
    let source = ScriptedScalarSource(|| Box::pin(futures::stream::pending()));
    let sink = ScalarFlushSink::default();
    let cancel = faucet_core::CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        #[allow(clippy::disallowed_methods)] // a test paces its own cancel
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        trigger.cancel();
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        Pipeline::new(&source, &sink).with_cancel(cancel).run(),
    )
    .await
    .expect("a cancel must end a read stuck on its first page")
    .unwrap();
    assert_eq!(result.records_written, 0);
    assert!(sink.inner.rows.lock().unwrap().is_empty());
    assert!(sink.flushes.load(Ordering::SeqCst) >= 1);
}

// ── Rows arm of the scalar columnar loop (design rev6, #1191) ─────────────

/// One page of a [`SeqSource`]: a batch (`true`) or a demoted rows page.
type SeqPage = (bool, Vec<Value>, Option<Value>);

/// A scalar source yielding exactly the listed pages, Batch or Rows, in order.
struct SeqSource {
    pages: Vec<SeqPage>,
}

#[async_trait]
impl Source for SeqSource {
    async fn fetch_with_context(
        &self,
        _: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Err(FaucetError::Source("the scalar read must be used".into()))
    }

    fn state_key(&self) -> Option<String> {
        Some("seq-source".into())
    }

    fn stream_scalar_pages<'a>(
        &'a self,
        _: &'a HashMap<String, Value>,
        _: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;

        let pages: Vec<_> = self
            .pages
            .iter()
            .map(|(batch, records, bookmark)| {
                Ok(if *batch {
                    let b = values_to_record_batch_inferred(records).unwrap();
                    ScalarReadPage::Batch(ColumnarPage::new(b, bookmark.clone()))
                } else {
                    ScalarReadPage::Rows(StreamPage {
                        records: records.clone(),
                        bookmark: bookmark.clone(),
                    })
                })
            })
            .collect();
        Some(Box::pin(futures::stream::iter(pages)))
    }
}

/// A sink with switchable misbehaviour on its row entry.
#[derive(Default)]
struct SeqSink {
    rows: std::sync::Mutex<Vec<Value>>,
    flushes: AtomicUsize,
    panic_on_rows: bool,
    fail_on_rows: bool,
    /// Cancelled from inside the first columnar write.
    cancel_on_batch: Option<faucet_core::CancellationToken>,
}

#[async_trait]
impl Sink for SeqSink {
    fn accepts_scalar_batches(&self) -> bool {
        true
    }

    async fn write_batch(&self, rows: &[Value]) -> Result<usize, FaucetError> {
        if self.panic_on_rows {
            panic!("sink row entry panicked");
        }
        if self.fail_on_rows {
            return Err(FaucetError::Sink("row entry refused".into()));
        }
        self.rows.lock().unwrap().extend_from_slice(rows);
        Ok(rows.len())
    }

    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        if let Some(cancel) = &self.cancel_on_batch {
            cancel.cancel();
        }
        let rows = faucet_core::columnar::record_batch_to_values(batch)?;
        self.rows.lock().unwrap().extend_from_slice(&rows);
        Ok(rows.len())
    }

    async fn flush(&self) -> Result<(), FaucetError> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn mixed_pages() -> Vec<SeqPage> {
    vec![
        (true, vec![json!({"id": 1})], None),
        (false, vec![json!({"id": 2}), json!({"id": 3})], None),
    ]
}

/// Runs `pages` and returns the named counter's value (label `pipeline` =
/// `rev6`) read from a local recorder.
fn counter_after<F: std::future::Future<Output = ()>>(
    names: &[&str],
    run: impl FnOnce() -> F,
) -> Vec<u64> {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(run());
    });
    let snapshot = snapshotter.snapshot().into_vec();
    names
        .iter()
        .map(|name| {
            snapshot
                .iter()
                .filter(|(key, _, _, _)| {
                    key.key().name() == *name
                        && key
                            .key()
                            .labels()
                            .any(|l| l.key() == "pipeline" && l.value() == "rev6")
                })
                .map(|(_, _, _, v)| match v {
                    DebugValue::Counter(n) => *n,
                    _ => 0,
                })
                .sum()
        })
        .collect()
}

#[test]
fn a_batch_and_rows_mix_counts_sink_records_and_writes_like_the_row_path() {
    let names = ["faucet_sink_records_total", "faucet_sink_writes_total"];
    let mixed = counter_after(&names, || async {
        let source = SeqSource {
            pages: mixed_pages(),
        };
        let sink = SeqSink::default();
        Pipeline::new(&source, &sink)
            .with_name("rev6")
            .run()
            .await
            .unwrap();
        assert_eq!(sink.rows.lock().unwrap().len(), 3);
    });
    // The same two pages on the row path: a sink that does not accept scalar
    // batches is fed by `stream_pages`.
    struct RowPages;
    #[async_trait]
    impl Source for RowPages {
        async fn fetch_with_context(
            &self,
            _: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
        fn stream_pages<'a>(
            &'a self,
            _: &'a HashMap<String, Value>,
            _: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
            Box::pin(futures::stream::iter(
                [
                    vec![json!({"id": 1})],
                    vec![json!({"id": 2}), json!({"id": 3})],
                ]
                .map(|records| {
                    Ok(StreamPage {
                        records,
                        bookmark: None,
                    })
                }),
            ))
        }
    }
    let row_path = counter_after(&names, || async {
        let sink = SeqSink::default();
        Pipeline::new(&RowPages, &sink)
            .with_name("rev6")
            .run()
            .await
            .unwrap();
    });
    assert_eq!(mixed, vec![3, 2]);
    assert_eq!(mixed, row_path);
}

#[tokio::test]
async fn the_rows_arm_feeds_the_batch_outcome_ledger() {
    let counters = Arc::new(faucet_core::dlq::BatchOutcomeCounters::new());
    let source = SeqSource {
        pages: mixed_pages(),
    };
    let sink = SeqSink::default();
    Pipeline::new(&source, &sink)
        .with_batch_outcomes(Arc::clone(&counters))
        .run()
        .await
        .unwrap();
    let ok = counters.snapshot();
    assert_eq!((ok.attempted, ok.committed, ok.failed), (2, 2, 0));

    let counters = Arc::new(faucet_core::dlq::BatchOutcomeCounters::new());
    let sink = SeqSink {
        fail_on_rows: true,
        ..SeqSink::default()
    };
    Pipeline::new(&source, &sink)
        .with_batch_outcomes(Arc::clone(&counters))
        .run()
        .await
        .unwrap_err();
    let failed = counters.snapshot();
    // The batch committed, the rows page failed once.
    assert_eq!((failed.committed, failed.failed), (1, 1));
}

#[tokio::test]
async fn a_sink_panic_in_the_rows_arm_is_a_typed_error() {
    let source = SeqSource {
        pages: mixed_pages(),
    };
    let sink = SeqSink {
        panic_on_rows: true,
        ..SeqSink::default()
    };
    let err = Pipeline::new(&source, &sink).run().await.unwrap_err();
    assert!(err.to_string().contains("panic"), "{err}");
}

#[tokio::test]
async fn cancel_after_a_batch_flushes_with_the_bookmark_of_the_last_written_page() {
    let cancel = faucet_core::CancellationToken::new();
    let source = SeqSource {
        pages: vec![
            (true, vec![json!({"id": 1})], Some(json!(1))),
            (false, vec![json!({"id": 2})], Some(json!(2))),
        ],
    };
    let sink = SeqSink {
        cancel_on_batch: Some(cancel.clone()),
        ..SeqSink::default()
    };
    let store = Arc::new(faucet_core::MemoryStateStore::new());
    let result = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .with_cancel(cancel)
        .run()
        .await
        .unwrap();
    // The rows page was pending when the token fired: it is not written.
    assert_eq!(result.records_written, 1);
    assert_eq!(*sink.rows.lock().unwrap(), [json!({"id": 1})]);
    assert!(sink.flushes.load(Ordering::SeqCst) >= 1);
    use faucet_core::StateStore;
    // The state store holds the versioned envelope around the bookmark.
    let stored = store.get("seq-source").await.unwrap().expect("a bookmark");
    assert_eq!(
        stored.get("data"),
        Some(&json!(1)),
        "the stored bookmark is the last written page's: {stored}"
    );
}

#[tokio::test]
async fn the_bytes_meter_of_a_mix_is_the_sum_of_the_per_kind_bases() {
    async fn bytes(pages: Vec<SeqPage>) -> (u64, u64) {
        let meter = Arc::new(faucet_core::usage::UsageMeter::new());
        let source = SeqSource { pages };
        let sink = SeqSink::default();
        Pipeline::new(&source, &sink)
            .with_usage_meter(Arc::clone(&meter))
            .run()
            .await
            .unwrap();
        let s = meter.snapshot();
        (s.bytes_read, s.bytes_written)
    }
    let pages = mixed_pages();
    let batch_only = bytes(vec![pages[0].clone()]).await;
    let rows_only = bytes(vec![pages[1].clone()]).await;
    let mixed = bytes(pages).await;
    assert!(batch_only.0 > 0 && rows_only.0 > 0);
    assert_eq!(mixed.0, batch_only.0 + rows_only.0);
    assert_eq!(mixed.1, batch_only.1 + rows_only.1);
}

#[test]
fn the_rows_arms_only_write_is_the_governed_gateway() {
    let src = include_str!("../src/pipeline.rs");
    let start = src
        .find("ScalarReadPage::Rows(rows_page) =>")
        .expect("the Rows arm exists");
    let arm = &src[start..];
    let arm = &arm[..arm.find("continue;").expect("the arm ends")];
    assert!(arm.contains("gate::reported("), "{arm}");
    for forbidden in [
        ".write_batch",
        ".write_governed(",
        ".load_native(",
        "gate::partial",
        "gate::columnar",
        "gate::idempotent",
    ] {
        assert!(!arm.contains(forbidden), "the Rows arm calls {forbidden}");
    }
    assert_eq!(arm.matches("gate::").count(), 1, "{arm}");
}

/// A DLQ or a record pass keeps the run off the scalar route altogether: the
/// source's scalar read is never started, so a Rows page cannot reach a
/// governed run (the in-crate test `a_rows_page_in_a_dlq_run_is_a_config_error`
/// covers the arm's own refusal).
#[cfg(feature = "quality")]
#[tokio::test]
async fn a_governed_run_never_starts_the_scalar_read() {
    use faucet_core::quality::{CompiledQuality, OnFailure, QualitySpec, RecordCheck};

    struct Probe(AtomicUsize);
    #[async_trait]
    impl Source for Probe {
        async fn fetch_with_context(
            &self,
            _: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
        fn stream_scalar_pages<'a>(
            &'a self,
            _: &'a HashMap<String, Value>,
            _: usize,
        ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            None
        }
    }
    let spec = QualitySpec {
        record: vec![RecordCheck::NotNull {
            field: "id".into(),
            treat_missing_as_null: true,
            on_failure: OnFailure::Abort,
        }],
        batch: vec![],
    };
    let source = Probe(AtomicUsize::new(0));
    let sink = SeqSink::default();
    Pipeline::new(&source, &sink)
        .with_quality(Arc::new(CompiledQuality::compile(&spec).unwrap()))
        .run()
        .await
        .unwrap();
    assert_eq!(source.0.load(Ordering::SeqCst), 0);
}
