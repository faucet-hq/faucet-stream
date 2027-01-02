use super::*;
use crate::columnar::{infer_arrow_schema, record_batch_to_values};
use serde_json::json;

fn schema(cols: &[(&str, ScalarKind)]) -> ScalarSchema {
    ScalarSchema::new(
        cols.iter().map(|(n, _)| (*n).to_owned()).collect(),
        cols.iter().map(|(_, k)| *k).collect(),
    )
    .expect("schema")
}

fn batch_of(s: ScalarSchema) -> ScalarBatch {
    ScalarBatch::new(Arc::new(s), 8)
}

/// The record the row path builds for one row: a map filled in column order.
fn record(cols: &[(&str, Value)]) -> Value {
    let mut m = Map::new();
    for (n, v) in cols {
        m.insert((*n).to_owned(), v.clone());
    }
    Value::Object(m)
}

fn as_batch(page: ScalarReadPage) -> arrow::array::RecordBatch {
    match page {
        ScalarReadPage::Batch(p) => {
            assert!(p.bookmark.is_none(), "a scalar batch carries no bookmark");
            p.batch
        }
        ScalarReadPage::Rows(_) => panic!("expected a batch page"),
    }
}

fn as_rows(page: ScalarReadPage) -> Vec<Value> {
    match page {
        ScalarReadPage::Rows(p) => {
            assert!(p.bookmark.is_none());
            p.records
        }
        ScalarReadPage::Batch(_) => panic!("expected a rows page"),
    }
}

// ── gate ────────────────────────────────────────────────────────────────────

#[test]
fn gate_decides_from_config_alone() {
    assert_eq!(ScalarGate::decide(false, 0, true), Gate::Off);
    assert_eq!(ScalarGate::decide(false, 1000, false), Gate::Off);
    assert_eq!(
        ScalarGate::decide(true, 0, false),
        Gate::Rows(Reason::BatchSizeZero)
    );
    assert_eq!(
        ScalarGate::decide(true, 1000, true),
        Gate::Rows(Reason::Incremental)
    );
    assert_eq!(ScalarGate::decide(true, 1000, false), Gate::Scalar);
}

#[test]
fn reasons_are_a_closed_distinct_label_set() {
    let all = [
        Reason::Incremental,
        Reason::BatchSizeZero,
        Reason::UnsupportedType,
        Reason::DescribeFailed,
        Reason::EmptyColumns,
        Reason::NoArrowFeature,
        Reason::Backend,
        Reason::CellSurprise,
        Reason::TextTooLarge,
        Reason::PipelineTransforms,
        Reason::PipelineDlq,
        Reason::PipelineGovernance,
        Reason::WriteMode,
        Reason::SinkNotColumnar,
    ];
    let labels: HashSet<_> = all.iter().map(|r| r.as_str()).collect();
    assert_eq!(labels.len(), all.len());
    let calls = crate::CallContext::new();
    log_fallback_once(&calls, "test", Reason::Backend, "first");
    log_fallback_once(&calls, "test", Reason::Backend, "second is only counted");
}

// ── schema ──────────────────────────────────────────────────────────────────

#[test]
fn a_schema_needs_distinct_names_and_columns() {
    assert!(ScalarSchema::new(vec![], vec![]).is_none());
    assert!(ScalarSchema::new(vec!["a".into()], vec![]).is_none());
    assert!(
        ScalarSchema::new(
            vec!["a".into(), "a".into()],
            vec![ScalarKind::Int, ScalarKind::Int]
        )
        .is_none()
    );
    // Exact case: `A` and `a` are two columns, as the row path's map has them.
    let s = ScalarSchema::new(
        vec!["A".into(), "a".into()],
        vec![ScalarKind::Int, ScalarKind::Text],
    )
    .expect("two columns");
    assert_eq!(s.len(), 2);
    assert!(!s.is_empty());
    assert_eq!(s.names(), &["A".to_owned(), "a".to_owned()]);
    assert_eq!(s.kinds(), &[ScalarKind::Int, ScalarKind::Text]);
}

#[test]
fn columns_follow_the_order_the_row_path_map_iterates() {
    let s = schema(&[("b", ScalarKind::Int), ("a", ScalarKind::Int)]);
    let mut b = batch_of(s);
    assert_eq!(b.push_i64(0, 1), Push::Ok);
    assert_eq!(b.push_i64(1, 2), Push::Ok);
    b.end_row();
    let batch = b.finish().unwrap();
    let names: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let want = if map_preserves_order() {
        vec!["b", "a"]
    } else {
        vec!["a", "b"]
    };
    assert_eq!(names, want);
    // Whatever the order, the records read back are the row path's.
    assert_eq!(
        record_batch_to_values(&batch).unwrap(),
        vec![record(&[("b", json!(1)), ("a", json!(2))])]
    );
    assert_eq!(
        serde_json::to_string(&record_batch_to_values(&batch).unwrap()[0]).unwrap(),
        serde_json::to_string(&record(&[("b", json!(1)), ("a", json!(2))])).unwrap()
    );
}

// ── batch ───────────────────────────────────────────────────────────────────

#[test]
fn typed_columns_round_trip_and_match_schema_inference() {
    let s = schema(&[
        ("i", ScalarKind::Int),
        ("f", ScalarKind::Float),
        ("b", ScalarKind::Bool),
        ("t", ScalarKind::Text),
    ]);
    let mut batch = batch_of(s);
    let rows = [
        (1i64, 1.5f64, true, "x"),
        (-2, -0.0, false, ""),
        (i64::MAX, f64::MAX, true, "ü"),
    ];
    let mut want = Vec::new();
    for (i, f, b, t) in rows {
        assert_eq!(batch.push_i64(0, i), Push::Ok);
        assert_eq!(batch.push_f64(1, f), Push::Ok);
        assert_eq!(batch.push_bool(2, b), Push::Ok);
        assert_eq!(batch.push_str(3, t), Push::Ok);
        batch.end_row();
        want.push(record(&[
            ("i", json!(i)),
            ("f", Number::from_f64(f).map(Value::Number).unwrap()),
            ("b", json!(b)),
            ("t", json!(t)),
        ]));
    }
    assert_eq!(batch.rows(), 3);
    let rb = batch.finish().unwrap();
    assert_eq!(batch.rows(), 0, "finish resets the page");
    let got = record_batch_to_values(&rb).unwrap();
    assert_eq!(got, want);
    for (g, w) in got.iter().zip(&want) {
        assert_eq!(
            serde_json::to_string(g).unwrap(),
            serde_json::to_string(w).unwrap()
        );
    }
    let inferred = infer_arrow_schema(&want).unwrap();
    let names = |s: &arrow::datatypes::Schema| {
        s.fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&rb.schema()), names(&inferred));
}

#[test]
fn a_u64_column_is_typed_per_page() {
    let mut b = batch_of(schema(&[("u", ScalarKind::U64)]));
    // A page within i64: Int64, as the row path's inference types it.
    assert_eq!(b.push_u64(0, 7), Push::Ok);
    assert_eq!(b.push_i64(0, 9), Push::Ok);
    b.end_row();
    b.end_row();
    let small = b.finish().unwrap();
    assert_eq!(
        small.column(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    // A page past i64::MAX: UInt64.
    assert_eq!(b.push_u64(0, 7), Push::Ok);
    assert_eq!(b.push_u64(0, u64::MAX), Push::Ok);
    b.end_row();
    b.end_row();
    let big = b.finish().unwrap();
    assert_eq!(
        big.column(0).data_type(),
        &arrow::datatypes::DataType::UInt64
    );
    assert_eq!(
        record_batch_to_values(&big).unwrap(),
        vec![json!({"u": 7}), json!({"u": u64::MAX})]
    );
    // The max is per page: the next small page is Int64 again.
    assert_eq!(b.push_u64(0, 1), Push::Ok);
    b.end_row();
    assert_eq!(
        b.finish().unwrap().column(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    // A negative integer is not an unsigned value.
    assert_eq!(b.push_i64(0, -1), Push::Surprise(Reason::CellSurprise));
}

#[test]
fn an_int_column_holds_u64_only_when_it_fits() {
    let mut b = batch_of(schema(&[("i", ScalarKind::Int)]));
    assert_eq!(b.push_u64(0, i64::MAX as u64), Push::Ok);
    assert_eq!(
        b.push_u64(0, i64::MAX as u64 + 1),
        Push::Surprise(Reason::CellSurprise)
    );
}

#[test]
fn a_float_column_refuses_what_the_row_path_would_type_otherwise() {
    let mut b = batch_of(schema(&[("f", ScalarKind::Float)]));
    // An integer-valued number is Int64 on the row path, not Float64.
    assert_eq!(
        b.push(0, &Cell::Value(json!(1))),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(b.push_i64(0, 1), Push::Surprise(Reason::CellSurprise));
    assert_eq!(b.push(0, &Cell::Value(json!(1.0))), Push::Ok);
    // A non-finite float has no JSON number: the decoder must have scrubbed it.
    assert_eq!(
        b.push_f64(0, f64::NAN),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(
        b.push_f64(0, f64::INFINITY),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(b.rows(), 0);
}

#[test]
fn a_surprise_pushes_nothing_and_leaves_the_page_usable() {
    let mut b = batch_of(schema(&[("t", ScalarKind::Text), ("i", ScalarKind::Int)]));
    assert_eq!(b.push_str(0, "ok"), Push::Ok);
    assert_eq!(
        b.push_str(1, "not an int"),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(
        b.push(1, &Cell::Value(json!([1]))),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(
        b.push(1, &Cell::Value(json!({"a": 1}))),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(b.push_i64(1, 5), Push::Ok);
    b.end_row();
    assert_eq!(
        record_batch_to_values(&b.finish().unwrap()).unwrap(),
        vec![json!({"i": 5, "t": "ok"})]
    );
    // An index past the schema is a surprise, not a panic.
    assert_eq!(b.push_null(9), Push::Surprise(Reason::CellSurprise));
}

#[test]
fn a_column_holding_only_nulls_is_null_typed_for_every_kind() {
    for kind in [
        ScalarKind::Bool,
        ScalarKind::Int,
        ScalarKind::U64,
        ScalarKind::Float,
        ScalarKind::Text,
        ScalarKind::Infer,
    ] {
        let mut b = batch_of(schema(&[("c", kind), ("k", ScalarKind::Int)]));
        for k in 0..3 {
            assert_eq!(b.push_null(0), Push::Ok);
            assert_eq!(b.push_i64(1, k), Push::Ok);
            b.end_row();
        }
        let rb = b.finish().unwrap();
        let col = rb.schema().index_of("c").unwrap();
        assert_eq!(
            rb.column(col).data_type(),
            &arrow::datatypes::DataType::Null,
            "{kind:?}"
        );
        // The row path infers Null for the all-null column too.
        let records = record_batch_to_values(&rb).unwrap();
        assert_eq!(
            infer_arrow_schema(&records)
                .unwrap()
                .field_with_name("c")
                .unwrap()
                .data_type(),
            &arrow::datatypes::DataType::Null
        );
        // The next page of the same builder types it again.
        assert_eq!(b.push_null(0), Push::Ok);
        assert_eq!(b.push_i64(1, 1), Push::Ok);
        b.end_row();
        assert!(b.finish().is_ok());
    }
}

#[test]
fn an_inferred_column_is_fixed_per_page_by_its_first_non_null_cell() {
    let mut b = batch_of(schema(&[("x", ScalarKind::Infer)]));
    // Nulls first, then an integer: the column is Int64 for this page.
    assert_eq!(b.push_null(0), Push::Ok);
    b.end_row();
    assert_eq!(b.push_i64(0, 4), Push::Ok);
    b.end_row();
    // A float in an integer page is a surprise.
    assert_eq!(b.push_f64(0, 1.5), Push::Surprise(Reason::CellSurprise));
    let rb = b.finish().unwrap();
    assert_eq!(rb.column(0).data_type(), &arrow::datatypes::DataType::Int64);
    assert_eq!(
        record_batch_to_values(&rb).unwrap(),
        vec![json!({"x": null}), json!({"x": 4})]
    );
    // The next page starts pending again: now text.
    assert_eq!(b.push_str(0, "t"), Push::Ok);
    b.end_row();
    assert_eq!(
        b.finish().unwrap().column(0).data_type(),
        &arrow::datatypes::DataType::Utf8
    );
    // Booleans and floats fix a page too; an unsigned beyond i64 cannot.
    assert_eq!(
        b.push_u64(0, u64::MAX),
        Push::Surprise(Reason::CellSurprise)
    );
    assert_eq!(b.push_bool(0, true), Push::Ok);
    b.end_row();
    assert_eq!(
        b.finish().unwrap().column(0).data_type(),
        &arrow::datatypes::DataType::Boolean
    );
    assert_eq!(b.push_f64(0, 2.5), Push::Ok);
    b.end_row();
    assert_eq!(
        b.finish().unwrap().column(0).data_type(),
        &arrow::datatypes::DataType::Float64
    );
}

#[test]
fn finish_refuses_an_empty_page_and_a_half_pushed_row() {
    let mut b = batch_of(schema(&[("a", ScalarKind::Int), ("b", ScalarKind::Int)]));
    assert!(b.finish().is_err());
    assert_eq!(b.push_i64(0, 1), Push::Ok);
    b.end_row();
    assert!(b.finish().is_err(), "column b is one cell short");
}

#[test]
fn into_parts_is_exact_for_completed_rows_and_the_row_in_progress() {
    let s = schema(&[
        ("a", ScalarKind::Int),
        ("b", ScalarKind::Float),
        ("c", ScalarKind::Text),
        ("d", ScalarKind::U64),
        ("e", ScalarKind::Bool),
    ]);
    let mut b = batch_of(s);
    for i in 0..2i64 {
        assert_eq!(b.push_i64(0, i), Push::Ok);
        assert_eq!(b.push_f64(1, i as f64 + 0.5), Push::Ok);
        assert_eq!(b.push_str(2, "s"), Push::Ok);
        assert_eq!(b.push_u64(3, u64::MAX - i as u64), Push::Ok);
        assert_eq!(b.push_null(4), Push::Ok);
        b.end_row();
    }
    // A third row, two cells in.
    assert_eq!(b.push_i64(0, 9), Push::Ok);
    assert_eq!(b.push_f64(1, 9.5), Push::Ok);
    let (records, partial) = b.into_parts();
    assert_eq!(records.len(), 2);
    assert_eq!(
        records[1],
        json!({"a": 1, "b": 1.5, "c": "s", "d": u64::MAX - 1, "e": null})
    );
    assert_eq!(Value::Object(partial), json!({"a": 9, "b": 9.5}));
}

// ── pager ───────────────────────────────────────────────────────────────────

fn feed(p: &mut ScalarPager, a: i64, t: &str) -> Option<ScalarReadPage> {
    assert!(p.cell(0, Cell::Int(a)).unwrap().is_none());
    assert!(p.cell(1, Cell::Text(t)).unwrap().is_none());
    p.end_row().unwrap()
}

#[test]
fn the_pager_cuts_at_batch_size_and_flushes_the_remainder_once() {
    let mut p = ScalarPager::scalar(
        schema(&[("a", ScalarKind::Int), ("t", ScalarKind::Text)]),
        2,
    );
    assert!(feed(&mut p, 1, "x").is_none());
    assert_eq!(p.pending(), 1);
    let first = as_batch(feed(&mut p, 2, "y").expect("page"));
    assert_eq!(first.num_rows(), 2);
    assert!(feed(&mut p, 3, "z").is_none());
    let last = as_batch(p.finish().unwrap().expect("remainder"));
    assert_eq!(last.num_rows(), 1);
    assert!(p.finish().unwrap().is_none(), "no empty page");
    assert!(p.is_scalar());
}

#[test]
fn an_empty_result_emits_no_page() {
    let mut scalar = ScalarPager::scalar(schema(&[("a", ScalarKind::Int)]), 3);
    assert!(scalar.finish().unwrap().is_none());
    let mut rows = ScalarPager::rows(3);
    assert!(rows.finish().unwrap().is_none());
}

#[test]
fn an_exact_multiple_has_no_trailing_page() {
    let mut p = ScalarPager::scalar(schema(&[("a", ScalarKind::Int)]), 2);
    for i in 0..4 {
        assert!(p.cell(0, Cell::Int(i)).unwrap().is_none());
        let page = p.end_row().unwrap();
        assert_eq!(page.is_some(), i % 2 == 1);
    }
    assert!(p.finish().unwrap().is_none());
}

#[test]
fn a_surprise_demotes_the_in_flight_page_to_the_same_boundary() {
    // Page size 3; the surprise is the second row of the first page.
    let mut p = ScalarPager::scalar(
        schema(&[("a", ScalarKind::Int), ("t", ScalarKind::Text)]),
        3,
    );
    assert!(feed(&mut p, 1, "x").is_none());
    // The text cell is fine; the integer cell is a string: a surprise in cell 0.
    let d = p
        .cell(0, Cell::Value(json!("oops")))
        .unwrap()
        .expect("demotion");
    assert_eq!(
        (d.row, d.column.as_str(), d.reason),
        (1, "a", Reason::CellSurprise)
    );
    assert!(!p.is_scalar());
    // The rest of this row continues in rows mode.
    assert!(p.cell(1, Cell::Text("y")).unwrap().is_none());
    assert!(p.end_row().unwrap().is_none());
    // One more row completes the page of three, as rows.
    assert!(
        p.push_record(json!({"a": 3, "t": "z"}))
            .unwrap()
            .is_some_and(|page| {
                let rows = as_rows(page);
                assert_eq!(rows.len(), 3);
                assert_eq!(rows[0], json!({"a": 1, "t": "x"}));
                assert_eq!(rows[1], json!({"a": "oops", "t": "y"}));
                assert_eq!(rows[2], json!({"a": 3, "t": "z"}));
                true
            })
    );
    // The statement stays rows, and the next page is cut at the boundary too.
    assert!(p.push_record(json!({"a": 4})).unwrap().is_none());
    let tail = as_rows(p.finish().unwrap().unwrap());
    assert_eq!(tail, vec![json!({"a": 4})]);
}

#[test]
fn demotion_on_the_first_cell_of_the_first_row_and_at_a_boundary() {
    let mut p = ScalarPager::scalar(schema(&[("a", ScalarKind::Int)]), 2);
    let d = p.cell(0, Cell::Text("s")).unwrap().expect("demotion");
    assert_eq!(d.row, 0);
    assert!(p.end_row().unwrap().is_none());
    let page = p.push_record(json!({"a": 2})).unwrap().expect("page");
    assert_eq!(as_rows(page), vec![json!({"a": "s"}), json!({"a": 2})]);

    // A surprise right after a full page: the next page is the rows page.
    let mut p = ScalarPager::scalar(schema(&[("a", ScalarKind::Int)]), 1);
    assert!(p.cell(0, Cell::Int(1)).unwrap().is_none());
    as_batch(p.end_row().unwrap().expect("batch"));
    assert!(p.cell(0, Cell::Text("s")).unwrap().is_some());
    as_rows(p.end_row().unwrap().expect("rows page"));
}

#[test]
fn a_demoted_row_keeps_the_stored_nulls_of_earlier_cells() {
    // A non-finite float was counted by the decoder and stored as null; the
    // demotion re-emits that null and counts nothing.
    let counter = crate::fidelity::NonFiniteCounter::new();
    let mut p = ScalarPager::scalar(
        schema(&[("f", ScalarKind::Float), ("t", ScalarKind::Text)]),
        4,
    );
    counter.scope_sync(|| {
        crate::fidelity::record_non_finite();
    });
    assert!(p.cell(0, Cell::Null).unwrap().is_none());
    assert!(p.cell(1, Cell::Value(json!(7))).unwrap().is_some());
    assert!(p.end_row().unwrap().is_none());
    let rows = as_rows(p.finish().unwrap().unwrap());
    assert_eq!(rows, vec![json!({"f": null, "t": 7})]);
    assert_eq!(
        counter.count(),
        1,
        "the one decode counted once; demotion counts nothing"
    );
}

#[test]
fn pushing_a_record_while_scalar_is_an_error_and_demoting_at_a_boundary_converts() {
    let mut p = ScalarPager::scalar(schema(&[("a", ScalarKind::Int)]), 5);
    assert!(p.push_record(json!({"a": 1})).is_err());
    assert!(p.cell(0, Cell::Int(1)).unwrap().is_none());
    p.end_row().unwrap();
    let d = p
        .demote_at_row_boundary(Reason::Backend)
        .unwrap()
        .expect("demotion");
    assert_eq!((d.row, d.reason), (1, Reason::Backend));
    assert!(p.demote_at_row_boundary(Reason::Backend).unwrap().is_none());
    assert_eq!(as_rows(p.finish().unwrap().unwrap()), vec![json!({"a": 1})]);
}

#[test]
fn a_rows_pager_cuts_like_the_row_path() {
    let mut p = ScalarPager::rows(2);
    assert!(!p.is_scalar());
    assert!(p.push_record(json!({"a": 1})).unwrap().is_none());
    assert_eq!(
        as_rows(p.push_record(json!({"a": 2})).unwrap().expect("page")),
        vec![json!({"a": 1}), json!({"a": 2})]
    );
    assert!(p.push_record(json!({"a": 3})).unwrap().is_none());
    assert_eq!(as_rows(p.finish().unwrap().unwrap()), vec![json!({"a": 3})]);
    // Cells need a schema.
    assert!(ScalarPager::rows(2).cell(0, Cell::Int(1)).is_err());
    // batch_size 0 never cuts.
    let mut all = ScalarPager::rows(0);
    for i in 0..5 {
        assert!(all.push_record(json!({"a": i})).unwrap().is_none());
    }
    assert_eq!(as_rows(all.finish().unwrap().unwrap()).len(), 5);
}

#[test]
fn a_text_cell_that_would_overflow_demotes_with_its_own_reason_and_equal_records() {
    let sch = schema(&[("id", ScalarKind::Int), ("t", ScalarKind::Text)]);
    let mut pager = ScalarPager::scalar(sch, 10).with_text_cap(8);
    // Row 0 fits (5 bytes); row 1 would pass the 8-byte cap.
    assert!(pager.cell(0, Cell::Int(1)).unwrap().is_none());
    assert!(pager.cell(1, Cell::Text("abcde")).unwrap().is_none());
    assert!(pager.end_row().unwrap().is_none());
    assert!(pager.cell(0, Cell::Int(2)).unwrap().is_none());
    let d = pager
        .cell(1, Cell::Text("fghij"))
        .unwrap()
        .expect("the cell demotes");
    assert_eq!(d.reason, Reason::TextTooLarge);
    assert_eq!(d.reason.as_str(), "text_too_large");
    assert_eq!(d.row, 1);
    assert_eq!(d.column, "t");
    assert!(!pager.is_scalar());
    assert!(pager.end_row().unwrap().is_none());
    let rows = as_rows(pager.finish().unwrap().unwrap());
    assert_eq!(
        rows,
        vec![
            record(&[("id", json!(1)), ("t", json!("abcde"))]),
            record(&[("id", json!(2)), ("t", json!("fghij"))]),
        ]
    );
}

/// Differential: over a mixed corpus the scalar path and a hand-built row
/// path agree on records, key order and inferred schema, page by page.
#[test]
fn the_scalar_path_equals_the_row_path_over_a_corpus() {
    let cols = [
        ("id", ScalarKind::Int),
        ("f", ScalarKind::Float),
        ("u", ScalarKind::U64),
        ("t", ScalarKind::Text),
        ("b", ScalarKind::Bool),
    ];
    let corpus: Vec<[Value; 5]> = vec![
        [json!(1), json!(1.0), json!(0), json!("a"), json!(true)],
        [
            json!(2),
            json!(-0.0),
            json!(u64::MAX),
            json!(""),
            json!(false),
        ],
        [json!(3), Value::Null, Value::Null, Value::Null, Value::Null],
        [json!(4), json!(f64::MAX), json!(1), json!("ü"), json!(true)],
        [json!(5), json!(5e-324), json!(2), json!("e"), Value::Null],
    ];
    for batch_size in [1, 2, 3, 5, 100] {
        let mut scalar = ScalarPager::scalar(schema(&cols), batch_size);
        let mut rows = ScalarPager::rows(batch_size);
        let (mut got, mut want) = (Vec::new(), Vec::new());
        for row in &corpus {
            for (idx, v) in row.iter().enumerate() {
                assert!(scalar.cell(idx, Cell::Value(v.clone())).unwrap().is_none());
            }
            got.extend(scalar.end_row().unwrap());
            let record = record(
                &cols
                    .iter()
                    .zip(row)
                    .map(|((n, _), v)| (*n, v.clone()))
                    .collect::<Vec<_>>(),
            );
            want.extend(rows.push_record(record).unwrap());
        }
        got.extend(scalar.finish().unwrap());
        want.extend(rows.finish().unwrap());
        assert_eq!(
            got.len(),
            want.len(),
            "page boundaries, batch_size {batch_size}"
        );
        for (g, w) in got.into_iter().zip(want) {
            let want_records = as_rows(w);
            let batch = as_batch(g);
            let got_records = record_batch_to_values(&batch).unwrap();
            assert_eq!(got_records.len(), want_records.len());
            for (a, b) in got_records.iter().zip(&want_records) {
                assert_eq!(
                    serde_json::to_string(a).unwrap(),
                    serde_json::to_string(b).unwrap()
                );
            }
            let inferred = infer_arrow_schema(&want_records).unwrap();
            let got_schema: Vec<_> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            let want_schema: Vec<_> = inferred
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect();
            assert_eq!(got_schema, want_schema, "batch_size {batch_size}");
        }
    }
}

#[test]
fn kind_type_names_the_finished_arrow_type() {
    use arrow::datatypes::DataType::*;
    assert_eq!(kind_type(ScalarKind::Bool, 0), Some(Boolean));
    assert_eq!(kind_type(ScalarKind::Int, 0), Some(Int64));
    assert_eq!(kind_type(ScalarKind::U64, 5), Some(Int64));
    assert_eq!(kind_type(ScalarKind::U64, u64::MAX), Some(UInt64));
    assert_eq!(kind_type(ScalarKind::Float, 0), Some(Float64));
    assert_eq!(kind_type(ScalarKind::Text, 0), Some(Utf8));
    assert_eq!(kind_type(ScalarKind::Infer, 0), None);
}

#[test]
fn cells_convert_to_the_row_paths_values() {
    assert_eq!(Cell::Null.to_value(), Value::Null);
    assert_eq!(Cell::Bool(true).to_value(), json!(true));
    assert_eq!(Cell::Int(-3).to_value(), json!(-3));
    assert_eq!(Cell::U64(u64::MAX).to_value(), json!(u64::MAX));
    assert_eq!(Cell::Float(1.0).to_value().to_string(), "1.0");
    assert_eq!(Cell::Float(f64::NAN).to_value(), Value::Null);
    assert_eq!(Cell::Text("s").to_value(), json!("s"));
    assert_eq!(Cell::Value(json!({"a": 1})).to_value(), json!({"a": 1}));
}

#[test]
fn demotion_conversion_equals_the_row_path_and_keeps_source_key_order() {
    let mut p = ScalarPager::scalar(
        schema(&[
            ("z", ScalarKind::Int),
            ("a", ScalarKind::Text),
            ("m", ScalarKind::Float),
        ]),
        10,
    );
    for i in 0..3_i64 {
        assert!(p.cell(0, Cell::Int(i)).unwrap().is_none());
        assert!(p.cell(1, Cell::Text("x")).unwrap().is_none());
        assert!(p.cell(2, Cell::Float(1.5)).unwrap().is_none());
        p.end_row().unwrap();
    }
    let d = p
        .demote_at_row_boundary(Reason::Backend)
        .unwrap()
        .expect("demotion");
    assert_eq!(d.row, 3);
    let rows = as_rows(p.finish().unwrap().unwrap());
    let expected: Vec<Value> = (0..3)
        .map(|i| json!({"z": i, "a": "x", "m": 1.5}))
        .collect();
    assert_eq!(rows, expected);
    for (got, want) in rows.iter().zip(&expected) {
        let g: Vec<_> = got.as_object().unwrap().keys().collect();
        let w: Vec<_> = want.as_object().unwrap().keys().collect();
        assert_eq!(g, w);
    }
}

#[test]
fn demoting_in_the_middle_of_a_row_is_an_error_not_a_panic() {
    let mut p = ScalarPager::scalar(
        schema(&[("a", ScalarKind::Int), ("b", ScalarKind::Int)]),
        10,
    );
    assert!(p.cell(0, Cell::Int(1)).unwrap().is_none());
    let err = p.demote_at_row_boundary(Reason::Backend).unwrap_err();
    assert!(err.to_string().contains("middle of a row"), "{err}");
}

#[test]
fn fallback_keys_are_per_pipeline_and_row_and_bounded() {
    let key = |p: &str, r: &str| (p.to_owned(), r.to_owned(), "pg", "backend");
    let mut seen = HashSet::new();
    assert_eq!(sight(&mut seen, key("p1", "r"), 2), Sighting::First);
    assert_eq!(sight(&mut seen, key("p1", "r"), 2), Sighting::Repeat);
    // A later pipeline with the same connector and reason is its own first.
    assert_eq!(sight(&mut seen, key("p2", "r"), 2), Sighting::First);
    // Over the cap a new key is not remembered, and an old one still repeats.
    assert_eq!(sight(&mut seen, key("p3", "r"), 2), Sighting::Full);
    assert_eq!(sight(&mut seen, key("p3", "r"), 2), Sighting::Full);
    assert_eq!(sight(&mut seen, key("p1", "r"), 2), Sighting::Repeat);
    assert_eq!(seen.len(), 2);
}

/// COLUMNAR-L2: each pipeline-level cause of a row-path read has its own reason.
#[test]
fn the_pipeline_names_why_it_serves_a_columnar_read_on_rows() {
    use crate::compat::Feature as F;
    let why = |f: &[F], sink: bool| pipeline_fallback_reason(f, sink);
    assert_eq!(why(&[], true), None);
    assert_eq!(why(&[], false), Some(Reason::SinkNotColumnar));
    assert_eq!(
        why(&[F::Transforms], true),
        Some(Reason::PipelineTransforms)
    );
    assert_eq!(why(&[F::DlqPropagate], true), Some(Reason::PipelineDlq));
    assert_eq!(why(&[F::DlqAll], true), Some(Reason::PipelineDlq));
    assert_eq!(why(&[F::DlqPerRowSink], true), Some(Reason::PipelineDlq));
    assert_eq!(why(&[F::KeyedWrites], true), Some(Reason::WriteMode));
    assert_eq!(why(&[F::Overwrite], true), Some(Reason::WriteMode));
    assert_eq!(why(&[F::ExactlyOnce], true), Some(Reason::WriteMode));
    for f in [
        F::Masking,
        F::Quality,
        F::Contract,
        F::SchemaDrift,
        F::Budget,
        F::Adaptive,
    ] {
        assert_eq!(why(&[f], true), Some(Reason::PipelineGovernance), "{f:?}");
    }
}
