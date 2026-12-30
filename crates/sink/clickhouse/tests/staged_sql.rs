//! The typed staged-load statement (R72): the load names the columns on both
//! sides and gives the file's structure from the destination's types, so a
//! `"007"` stays text for a `String` column.
#![cfg(feature = "staging")]

use faucet_core::staging::{StagingFormat, StagingScheme};
use faucet_sink_clickhouse::clickhouse_stage_insert_sql_typed;

fn cols() -> Vec<(String, String)> {
    vec![
        ("b".to_string(), "String".to_string()),
        ("a".to_string(), "Nullable(Int64)".to_string()),
    ]
}

#[test]
fn the_typed_statement_names_columns_and_gives_the_structure() {
    let sql = clickhouse_stage_insert_sql_typed(
        "\"db\".\"t\"",
        StagingScheme::S3,
        "https://buk.s3.amazonaws.com/k",
        Some(("AK", "SK")),
        StagingFormat::Csv,
        &cols(),
    )
    .unwrap();
    assert!(sql.starts_with("INSERT INTO \"db\".\"t\" ("), "{sql}");
    assert!(
        sql.contains("FROM s3('https://buk.s3.amazonaws.com/k', 'AK', 'SK', 'CSVWithNames', '")
    );
    assert!(sql.contains("String") && sql.contains("Nullable(Int64)"));
    assert!(!sql.contains("SELECT *"), "{sql}");
}

#[test]
fn gcs_without_credentials_and_an_empty_page_are_handled() {
    let sql = clickhouse_stage_insert_sql_typed(
        "t",
        StagingScheme::Gcs,
        "u",
        None,
        StagingFormat::Jsonl,
        &cols(),
    )
    .unwrap();
    assert!(sql.contains("FROM gcs('u', 'JSONEachRow', '"), "{sql}");
    let err = clickhouse_stage_insert_sql_typed(
        "t",
        StagingScheme::S3,
        "u",
        None,
        StagingFormat::Csv,
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("no columns"), "{err}");
}
