//! Integration tests for the compiled `SqlTransform`: per-page execution,
//! reference relations, schema drift, validation, and connection reuse.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use faucet_core::stage::{CompiledStage, apply_stages_to_page, compile_stage};
use faucet_transform_sql::{RelationSource, RelationSpec, SqlTransform, SqlTransformConfig};
use serde_json::{Value, json};

/// Compile a config into a runnable page stage.
fn stage(cfg: SqlTransformConfig) -> CompiledStage {
    compile_stage(&SqlTransform::compile(&cfg).unwrap().into_page_stage()).unwrap()
}

/// Convenience: compile a bare query (no relations) and run one page through it.
fn run(query: &str, page: Vec<Value>) -> Vec<Value> {
    let s = stage(SqlTransformConfig {
        query: query.into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    });
    apply_stages_to_page(page, &[s]).unwrap()
}

#[test]
fn select_passthrough_and_projection() {
    let out = run(
        "SELECT id, upper(name) AS name FROM batch WHERE id > 1",
        vec![json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})],
    );
    assert_eq!(out, vec![json!({"id": 2, "name": "B"})]);
}

#[test]
fn group_by_aggregation_within_page() {
    let out = run(
        "SELECT k, SUM(v) AS total FROM batch GROUP BY k ORDER BY k",
        vec![
            json!({"k": "a", "v": 1}),
            json!({"k": "a", "v": 2}),
            json!({"k": "b", "v": 5}),
        ],
    );
    assert_eq!(
        out,
        vec![json!({"k": "a", "total": 3}), json!({"k": "b", "total": 5})]
    );
}

#[test]
fn empty_page_returns_empty_without_error() {
    let out = run("SELECT * FROM batch", vec![]);
    assert!(out.is_empty());
}

#[test]
fn empty_result_set_is_valid() {
    let out = run("SELECT * FROM batch WHERE false", vec![json!({"a": 1})]);
    assert!(out.is_empty());
}

#[test]
fn schema_drift_recreates_batch() {
    let s = stage(SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    });
    let p1 = apply_stages_to_page(vec![json!({"a": 1})], std::slice::from_ref(&s)).unwrap();
    let p2 =
        apply_stages_to_page(vec![json!({"a": 2, "b": "x"})], std::slice::from_ref(&s)).unwrap();
    assert_eq!(p1[0]["a"], json!(1));
    assert_eq!(p2[0]["b"], json!("x"));
}

#[test]
fn join_to_csv_reference_relation() {
    let path = format!("{}/tests/data/countries.csv", env!("CARGO_MANIFEST_DIR"));
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, c.country FROM batch b LEFT JOIN countries c ON b.code = c.code ORDER BY b.id".into(),
        relations: vec![RelationSpec {
            name: "countries".into(),
            source: RelationSource::Csv { path, has_header: true },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    });
    let out = apply_stages_to_page(
        vec![
            json!({"id": 1, "code": "US"}),
            json!({"id": 2, "code": "IN"}),
        ],
        &[s],
    )
    .unwrap();
    assert_eq!(out[0]["country"], json!("United States"));
    assert_eq!(out[1]["country"], json!("India"));
}

#[test]
fn values_relation_join() {
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, t.label FROM batch b JOIN tiers t ON b.tier = t.id ORDER BY b.id"
            .into(),
        relations: vec![RelationSpec {
            name: "tiers".into(),
            source: RelationSource::Values {
                columns: vec!["id".into(), "label".into()],
                rows: vec![
                    vec![json!(1), json!("gold")],
                    vec![json!(2), json!("silver")],
                ],
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    });
    let out = apply_stages_to_page(vec![json!({"id": 9, "tier": 2})], &[s]).unwrap();
    assert_eq!(out[0]["label"], json!("silver"));
}

#[test]
fn bad_query_fails_at_compile_with_message() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELEKT * FROM batch".into(), // syntax error
        relations: vec![],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    let msg = format!("{err}").to_lowercase();
    assert!(msg.contains("sel") || msg.contains("syntax"), "got: {err}");
}

#[test]
fn query_referencing_only_batch_compiles() {
    // `batch` doesn't exist yet at compile — referencing only its columns must
    // be tolerated (the binder error is about `batch` missing).
    SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT x, y FROM batch WHERE z > 1".into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    })
    .expect("references only batch columns -> tolerated at compile");
}

#[test]
fn reserved_relation_name_batch_rejected() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![RelationSpec {
            name: "batch".into(),
            source: RelationSource::Values {
                columns: vec!["a".into()],
                rows: vec![],
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    assert!(format!("{err}").contains("batch"));
}

#[test]
fn missing_reference_file_fails_at_compile() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch JOIN nope USING (id)".into(),
        relations: vec![RelationSpec {
            name: "nope".into(),
            source: RelationSource::Csv {
                path: "/does/not/exist.csv".into(),
                has_header: true,
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    let msg = format!("{err}").to_lowercase();
    assert!(
        msg.contains("exist") || msg.contains("no such") || msg.contains("nope"),
        "got: {err}"
    );
}

#[test]
fn connection_reused_across_pages() {
    let s = stage(SqlTransformConfig {
        query: "SELECT count(*) AS n FROM batch".into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    });
    for i in 1..=3 {
        let out = apply_stages_to_page(
            (0..i).map(|j| json!({"x": j})).collect(),
            std::slice::from_ref(&s),
        )
        .unwrap();
        assert_eq!(out[0]["n"], json!(i));
    }
}

#[test]
fn aggregation_is_per_page_over_two_pages() {
    let s = stage(SqlTransformConfig {
        query: "SELECT SUM(v) AS total FROM batch".into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    });
    let p1 = apply_stages_to_page(
        vec![json!({"v": 1}), json!({"v": 2})],
        std::slice::from_ref(&s),
    )
    .unwrap();
    let p2 = apply_stages_to_page(vec![json!({"v": 10})], std::slice::from_ref(&s)).unwrap();
    assert_eq!(p1[0]["total"], json!(3)); // per-page, not global
    assert_eq!(p2[0]["total"], json!(10));
}

/// `batch_size: 0` (single-page) gives global aggregation: the whole result set
/// arrives in one page, so the SUM is computed across every record at once.
#[test]
fn global_aggregation_single_page() {
    let out = run(
        "SELECT SUM(v) AS total FROM batch",
        vec![json!({"v": 1}), json!({"v": 2}), json!({"v": 10})],
    );
    assert_eq!(out, vec![json!({"total": 13})]);
}

#[test]
fn memory_limit_and_threads_pragmas_apply() {
    // Both pragmas must be accepted by DuckDB and the query still runs.
    let s = stage(SqlTransformConfig {
        query: "SELECT count(*) AS n FROM batch".into(),
        relations: vec![],
        memory_limit: Some("256MB".into()),
        threads: Some(2),
    });
    let out = apply_stages_to_page(vec![json!({"x": 1}), json!({"x": 2})], &[s]).unwrap();
    assert_eq!(out[0]["n"], json!(2));
}

#[test]
fn duplicate_relation_name_rejected() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![
            RelationSpec {
                name: "dup".into(),
                source: RelationSource::Values {
                    columns: vec!["a".into()],
                    rows: vec![vec![json!(1)]],
                },
                reload_on_change: false,
            },
            RelationSpec {
                name: "dup".into(),
                source: RelationSource::Values {
                    columns: vec!["b".into()],
                    rows: vec![vec![json!(2)]],
                },
                reload_on_change: false,
            },
        ],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("duplicate relation name 'dup'"), "got: {msg}");
}

#[test]
fn relation_names_are_checked_before_lookups_load() {
    let missing = tempfile::tempdir().unwrap().path().join("missing.csv");
    let relation = |name: &str| RelationSpec {
        name: name.into(),
        source: RelationSource::Csv {
            path: missing.to_string_lossy().into_owned(),
            has_header: true,
        },
        reload_on_change: false,
    };
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![relation("lookup"), relation("LOOKUP")],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains("duplicate relation name 'LOOKUP'"),
        "{err}"
    );
}

#[test]
fn query_accepts_one_statement_with_semicolons_in_text_and_comments() {
    let out = run(
        "/* ; */ SELECT ';' AS value FROM batch; -- ;",
        vec![json!({"id": 1})],
    );
    assert_eq!(out, vec![json!({"value": ";"})]);
}

#[test]
fn query_requires_exactly_one_statement() {
    for query in ["-- comment only", "SELECT 1; SELECT 2"] {
        let err = SqlTransform::compile(&SqlTransformConfig {
            query: query.into(),
            relations: vec![],
            memory_limit: None,
            threads: None,
        })
        .unwrap_err();
        assert!(
            err.to_string().contains("exactly one SQL statement"),
            "{err}"
        );
    }
}

#[test]
fn invalid_relation_name_rejected() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![RelationSpec {
            name: "1bad name".into(), // starts with a digit + has a space
            source: RelationSource::Values {
                columns: vec!["a".into()],
                rows: vec![vec![json!(1)]],
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    let msg = format!("{err}");
    assert!(
        msg.contains("invalid relation name '1bad name'"),
        "got: {msg}"
    );
}

#[test]
fn values_relation_with_no_columns_rejected() {
    let err = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![RelationSpec {
            name: "empty".into(),
            source: RelationSource::Values {
                columns: vec![],
                rows: vec![],
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    })
    .unwrap_err();
    let msg = format!("{err}");
    assert!(
        msg.contains("values relation 'empty' has no columns"),
        "got: {msg}"
    );
}

#[test]
fn jsonl_reference_relation_join() {
    let path = format!("{}/tests/data/regions.jsonl", env!("CARGO_MANIFEST_DIR"));
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, r.region FROM batch b LEFT JOIN regions r ON b.code = r.code ORDER BY b.id".into(),
        relations: vec![RelationSpec {
            name: "regions".into(),
            source: RelationSource::Jsonl { path },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    });
    let out = apply_stages_to_page(
        vec![
            json!({"id": 1, "code": "US"}),
            json!({"id": 2, "code": "IN"}),
        ],
        &[s],
    )
    .unwrap();
    assert_eq!(out[0]["region"], json!("NA"));
    assert_eq!(out[1]["region"], json!("APAC"));
}

/// A query that fully validates at compile time (no `batch` reference at all)
/// takes the `Ok` arm of `validate_query` rather than the missing-`batch`
/// tolerance arm.
#[test]
fn query_without_batch_reference_compiles_and_runs() {
    let out = run("SELECT 1 AS one, 'hi' AS greeting", vec![json!({"x": 1})]);
    assert_eq!(out, vec![json!({"one": 1, "greeting": "hi"})]);
}

#[test]
fn debug_impl_exposes_query() {
    let t = SqlTransform::compile(&SqlTransformConfig {
        query: "SELECT * FROM batch".into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    })
    .unwrap();
    let dbg = format!("{t:?}");
    assert!(dbg.contains("SqlTransform"), "got: {dbg}");
    assert!(dbg.contains("SELECT * FROM batch"), "got: {dbg}");
}

/// A CSV reference relation with `reload_on_change: true` must pick up edits to
/// the file between pages (re-stat mtime → rebuild + swap the table).
#[test]
fn reload_on_change_csv_picks_up_edits_between_pages() {
    use std::io::Write;
    let dir = std::env::temp_dir();
    let path = dir.join(format!(
        "faucet_sql_reload_{}_{}.csv",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path_str = path.to_string_lossy().to_string();

    std::fs::write(&path, "code,country\nUS,United States\n").unwrap();

    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, c.country FROM batch b LEFT JOIN refs c ON b.code = c.code".into(),
        relations: vec![RelationSpec {
            name: "refs".into(),
            source: RelationSource::Csv {
                path: path_str.clone(),
                has_header: true,
            },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: None,
    });

    let p1 = apply_stages_to_page(
        vec![json!({"id": 1, "code": "US"})],
        std::slice::from_ref(&s),
    )
    .unwrap();
    assert_eq!(p1[0]["country"], json!("United States"));

    // Rewrite the file with a different value for US; sleep guards against the
    // filesystem mtime resolution coalescing the two writes.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(b"code,country\nUS,Reloaded\n").unwrap();
        f.flush().unwrap();
    }

    let p2 = apply_stages_to_page(
        vec![json!({"id": 2, "code": "US"})],
        std::slice::from_ref(&s),
    )
    .unwrap();
    assert_eq!(p2[0]["country"], json!("Reloaded"));

    let _ = std::fs::remove_file(&path);
}

/// #862 M-014: a relative reference path still reloads once the connection
/// is sandboxed.
#[test]
fn reload_on_change_follows_a_relative_path_under_the_sandbox() {
    let name = format!("faucet_sql_reload_rel_{}.csv", std::process::id());
    let abs = std::env::current_dir().unwrap().join(&name);
    std::fs::write(&abs, "code,country\nUS,Before\n").unwrap();
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, c.country FROM batch b LEFT JOIN refs c ON b.code = c.code".into(),
        relations: vec![RelationSpec {
            name: "refs".into(),
            source: RelationSource::Csv {
                path: format!("./{name}"),
                has_header: true,
            },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: None,
    });
    let page = |id: i64| {
        apply_stages_to_page(
            vec![json!({"id": id, "code": "US"})],
            std::slice::from_ref(&s),
        )
    };
    assert_eq!(page(1).unwrap()[0]["country"], json!("Before"));
    std::thread::sleep(std::time::Duration::from_millis(1100));
    std::fs::write(&abs, "code,country\nUS,After\n").unwrap();
    let after = page(2);
    let _ = std::fs::remove_file(&abs);
    assert_eq!(after.unwrap()[0]["country"], json!("After"));
}

/// Same as above for a JSONL relation — exercises the non-CSV reload branch.
#[test]
fn reload_on_change_jsonl_picks_up_edits_between_pages() {
    use std::io::Write;
    let dir = std::env::temp_dir();
    let path = dir.join(format!(
        "faucet_sql_reload_{}_{}.jsonl",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let path_str = path.to_string_lossy().to_string();

    std::fs::write(&path, "{\"code\":\"US\",\"region\":\"NA\"}\n").unwrap();

    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, r.region FROM batch b LEFT JOIN refs r ON b.code = r.code".into(),
        relations: vec![RelationSpec {
            name: "refs".into(),
            source: RelationSource::Jsonl {
                path: path_str.clone(),
            },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: None,
    });

    let p1 = apply_stages_to_page(
        vec![json!({"id": 1, "code": "US"})],
        std::slice::from_ref(&s),
    )
    .unwrap();
    assert_eq!(p1[0]["region"], json!("NA"));

    std::thread::sleep(std::time::Duration::from_millis(1100));
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(b"{\"code\":\"US\",\"region\":\"EMEA\"}\n")
            .unwrap();
        f.flush().unwrap();
    }

    let p2 = apply_stages_to_page(
        vec![json!({"id": 2, "code": "US"})],
        std::slice::from_ref(&s),
    )
    .unwrap();
    assert_eq!(p2[0]["region"], json!("EMEA"));

    let _ = std::fs::remove_file(&path);
}

// ── Compile-time validation must fail CLOSED (#654 H7) ──────────────────────

/// Compile just the config (no page run), returning the validation result.
fn compile_only(query: &str) -> Result<(), String> {
    SqlTransform::compile(&SqlTransformConfig {
        query: query.into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    })
    .map(|_| ())
    .map_err(|e| e.to_string())
}

#[test]
fn validation_rejects_a_genuinely_missing_table() {
    // The audit's exact case: the old rule tolerated ANY error whose text
    // contained "batch", so a join against a table that does not exist was
    // accepted — the advertised compile-time gate passed and the pipeline
    // died on page 1 of a real run. The missing table's name deliberately
    // contains the word "batch".
    let err = compile_only("SELECT * FROM batch b JOIN daily_batches d USING (id)")
        .expect_err("a missing table must fail validation");
    assert!(
        err.contains("daily_batches"),
        "the error must name the missing table: {err}"
    );
}

#[test]
fn validation_rejects_syntax_errors_and_unknown_functions() {
    assert!(compile_only("SELECT * FROM").is_err(), "syntax error");
    assert!(
        compile_only("SELECT no_such_fn(id) FROM batch").is_err(),
        "unknown function"
    );
}

#[test]
fn validation_still_accepts_the_unknown_page_schema() {
    // `batch`'s columns only exist once the first page arrives, so selecting
    // them must NOT fail at config-load time — in either DuckDB wording
    // (unqualified, and qualified through an alias).
    compile_only("SELECT id, SUM(amount) AS total FROM batch GROUP BY id")
        .expect("unqualified batch columns are tolerated");
    compile_only("SELECT b.id, b.amount FROM batch b WHERE b.amount > 0")
        .expect("qualified batch columns are tolerated");
}

#[test]
fn the_validation_placeholder_never_reaches_output() {
    // Validation registers a zero-row `batch` placeholder; the real run must
    // replace it, so no placeholder column can appear in transformed records.
    let out = run("SELECT * FROM batch", vec![json!({"id": 1, "v": "a"})]);
    assert_eq!(out, vec![json!({"id": 1, "v": "a"})]);
}

fn compile_and_run(query: &str) -> Result<Vec<Value>, String> {
    let t = SqlTransform::compile(&SqlTransformConfig {
        query: query.into(),
        relations: vec![],
        memory_limit: None,
        threads: None,
    })
    .map_err(|e| e.to_string())?;
    let s = compile_stage(&t.into_page_stage()).map_err(|e| e.to_string())?;
    apply_stages_to_page(vec![json!({"id": 1})], &[s]).map_err(|e| e.to_string())
}

#[test]
fn queries_cannot_reach_the_host_or_change_settings() {
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.txt");
    std::fs::write(&secret, "top secret").unwrap();
    let path = secret.display().to_string();
    let read = compile_and_run(&format!("SELECT content FROM read_text('{path}')"));
    assert!(read.is_err(), "read_text must be refused: {read:?}");
    let out = dir.path().join("out.csv");
    let copy = compile_and_run(&format!(
        "COPY (SELECT * FROM batch) TO '{}'",
        out.display()
    ));
    assert!(copy.is_err(), "COPY TO must be refused: {copy:?}");
    assert!(!out.exists());
    let set = compile_and_run("SET memory_limit='100GB'");
    assert!(set.is_err(), "SET must be refused: {set:?}");
    let install = compile_and_run("INSTALL httpfs");
    assert!(install.is_err(), "INSTALL must be refused: {install:?}");
}

#[test]
fn absent_keys_stay_absent_and_explicit_nulls_stay_null() {
    let out = run(
        "SELECT * FROM batch",
        vec![
            json!({"id": 1, "email": "a@x"}),
            json!({"id": 2}),
            json!({"id": 3, "email": null}),
        ],
    );
    assert_eq!(
        out,
        vec![
            json!({"id": 1, "email": "a@x"}),
            json!({"id": 2}),
            json!({"id": 3, "email": null}),
        ]
    );
    let out = run(
        "SELECT * FROM batch WHERE id > 1",
        vec![json!({"id": 1, "n": 1}), json!({"id": 2})],
    );
    assert_eq!(out, vec![json!({"id": 2})]);
    let out = run(
        "SELECT *, 'x' AS tag FROM batch",
        vec![json!({"id": 1, "v": 1}), json!({"id": 2})],
    );
    assert_eq!(out[1], json!({"id": 2, "tag": "x"}));
}

#[test]
fn wildcard_grouping_and_distinct_ignore_sparse_row_provenance() {
    let sparse = vec![json!({"v": null}), json!({}), json!({"v": 1})];
    let grouped = run(
        "SELECT *, COUNT(*) AS n FROM batch GROUP BY ALL ORDER BY v NULLS FIRST",
        sparse.clone(),
    );
    assert_eq!(
        grouped,
        [json!({"v": null, "n": 2}), json!({"v": 1, "n": 1})]
    );
    let distinct = run(
        "SELECT DISTINCT * FROM batch ORDER BY v NULLS FIRST",
        sparse,
    );
    assert_eq!(distinct, [json!({"v": null}), json!({"v": 1})]);
}

/// #862 M-013: the absence marker never fails a set operation, leaks into a
/// nested row, or overwrites a record's own key of that name.
#[test]
fn the_absence_marker_stays_out_of_the_output() {
    let s = stage(SqlTransformConfig {
        query: "SELECT * FROM batch UNION ALL SELECT * FROM seed ORDER BY id".into(),
        relations: vec![RelationSpec {
            name: "seed".into(),
            source: RelationSource::Values {
                columns: vec!["id".into(), "email".into()],
                rows: vec![vec![json!(9), json!("s@x")]],
            },
            reload_on_change: false,
        }],
        memory_limit: None,
        threads: None,
    });
    let sparse = vec![json!({"id": 1, "email": "a@x"}), json!({"id": 2})];
    let out = apply_stages_to_page(sparse, &[s]).unwrap();
    assert_eq!(out.len(), 3, "a sparse page still unions: {out:?}");
    assert_eq!(out[2], json!({"id": 9, "email": "s@x"}));
    assert!(out.iter().all(|r| r.get("__faucet_absent").is_none()));

    let out = run(
        "SELECT id, b AS doc FROM batch b ORDER BY id",
        vec![json!({"id": 1, "email": "a@x"}), json!({"id": 2})],
    );
    let doc = |v: &Value| match v {
        Value::String(s) => serde_json::from_str::<Value>(s).unwrap(),
        other => other.clone(),
    };
    assert!(
        out.iter()
            .all(|r| !r["doc"].to_string().contains("__faucet_absent")),
        "{out:?}"
    );
    assert_eq!(doc(&out[1]["doc"]), json!({"id": 2}));

    let out = run(
        "SELECT * FROM batch",
        vec![
            json!({"id": 1, "__faucet_absent": "mine"}),
            json!({"id": 2, "v": 1}),
        ],
    );
    assert_eq!(out[0]["__faucet_absent"], json!("mine"));
}

#[test]
fn mixed_number_and_string_field_coerces_to_string() {
    let out = run(
        "SELECT * FROM batch ORDER BY k",
        vec![json!({"k": 1, "v": 1}), json!({"k": "2", "v": "x"})],
    );
    assert_eq!(
        out,
        vec![json!({"k": "1", "v": "1"}), json!({"k": "2", "v": "x"})]
    );
}

#[test]
fn a_relation_path_starting_with_a_tilde_is_refused() {
    for path in ["~/data.csv", "~"] {
        let err = SqlTransform::compile(&SqlTransformConfig {
            query: "SELECT * FROM batch JOIN home USING (id)".into(),
            relations: vec![RelationSpec {
                name: "home".into(),
                source: RelationSource::Csv {
                    path: path.into(),
                    has_header: true,
                },
                reload_on_change: false,
            }],
            memory_limit: None,
            threads: None,
        })
        .unwrap_err();
        assert!(format!("{err}").contains("may not start with `~`"), "{err}");
    }
}

#[test]
fn a_relation_reached_through_a_relative_path_reads_that_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ref.jsonl");
    std::fs::write(&file, "{\"id\":1,\"label\":\"one\"}\n").unwrap();
    let dotted = format!("{}/./ref.jsonl", dir.path().display());
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, r.label FROM batch b JOIN r ON r.id = b.id".into(),
        relations: vec![RelationSpec {
            name: "r".into(),
            source: RelationSource::Jsonl { path: dotted },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: None,
    });
    let out = apply_stages_to_page(vec![json!({"id": 1})], &[s]).unwrap();
    assert_eq!(out, vec![json!({"id": 1, "label": "one"})]);
}

#[test]
fn reload_detects_a_replacement_with_the_same_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("labels.jsonl");
    std::fs::write(&path, b"{\"label\":\"old\"}\n").unwrap();
    let initial_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    let stage = stage(SqlTransformConfig {
        query: "SELECT label FROM batch CROSS JOIN labels".into(),
        relations: vec![RelationSpec {
            name: "labels".into(),
            source: RelationSource::Jsonl {
                path: path.to_string_lossy().into_owned(),
            },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: Some(1),
    });
    let read = || apply_stages_to_page(vec![json!({"id": 1})], std::slice::from_ref(&stage));
    assert_eq!(read().unwrap(), vec![json!({"label": "old"})]);

    let mut replacement = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
    std::io::Write::write_all(&mut replacement, b"{\"label\":\"replacement\"}\n").unwrap();
    replacement.as_file().set_modified(initial_mtime).unwrap();
    replacement.persist(&path).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().modified().unwrap(),
        initial_mtime
    );
    assert_eq!(read().unwrap(), vec![json!({"label": "replacement"})]);
}

/// A reloadable reference file that disappears fails the page, naming the
/// relation, rather than running the query against a stale copy silently.
#[test]
fn a_vanished_reloadable_relation_fails_the_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("labels.csv");
    std::fs::write(&path, "id,label\n1,one\n").unwrap();
    let s = stage(SqlTransformConfig {
        query: "SELECT b.id, l.label FROM batch b LEFT JOIN labels l ON b.id = l.id".into(),
        relations: vec![RelationSpec {
            name: "labels".into(),
            source: RelationSource::Csv {
                path: path.display().to_string(),
                has_header: true,
            },
            reload_on_change: true,
        }],
        memory_limit: None,
        threads: Some(1),
    });
    let out = apply_stages_to_page(vec![json!({"id": 1})], std::slice::from_ref(&s)).unwrap();
    assert_eq!(out, vec![json!({"id": 1, "label": "one"})]);
    std::fs::remove_file(&path).unwrap();
    let err = apply_stages_to_page(vec![json!({"id": 1})], std::slice::from_ref(&s))
        .unwrap_err()
        .to_string();
    assert!(err.contains("reload 'labels'"), "{err}");
}
