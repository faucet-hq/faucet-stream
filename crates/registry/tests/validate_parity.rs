//! `validate_*_config` must refuse what the connector's constructor refuses
//! before it connects, with the same message: a config that passes `faucet
//! validate` must not fail the first run on a check nothing mirrored.
//!
//! Each row is an invalid config for a connector whose constructor runs pure
//! config checks. The constructor validates before any I/O, so building it
//! fails fast with no network.

#![cfg(all(
    feature = "source-redis",
    feature = "sink-redis",
    feature = "sink-mongodb",
    feature = "source-s3",
    feature = "source-sftp",
    feature = "source-parquet",
    feature = "source-grpc",
    feature = "source-sqlite",
    feature = "sink-sqlite",
    feature = "sink-postgres",
    feature = "sink-mysql"
))]

use std::time::Duration;

use faucet_registry::{
    auth_catalog, build_sink, build_source, validate_sink_config, validate_source_config,
};
use serde_json::{Value, json};

struct Case {
    sink: bool,
    kind: &'static str,
    config: Value,
    fragment: &'static str,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            sink: false,
            kind: "redis",
            config: json!({
                "url": "redis://127.0.0.1:1",
                "source_type": {"type": "List", "key": "k"},
                "batch_size": 2_000_000,
            }),
            fragment: "exceeds maximum",
        },
        Case {
            sink: true,
            kind: "redis",
            config: json!({
                "url": "redis://127.0.0.1:1",
                "sink_type": {"type": "List", "key": "k"},
                "batch_size": 2_000_000,
            }),
            fragment: "exceeds maximum",
        },
        Case {
            sink: true,
            kind: "mongodb",
            config: json!({
                "connection_uri": "mongodb://127.0.0.1:1",
                "database": "d",
                "collection": "c",
                "batch_size": 2_000_000,
            }),
            fragment: "exceeds maximum",
        },
        Case {
            sink: false,
            kind: "s3",
            config: json!({"bucket": "b", "include": "["}),
            fragment: "S3 source",
        },
        Case {
            sink: false,
            kind: "sftp",
            config: json!({
                "host": "127.0.0.1",
                "username": "u",
                "type": "password",
                "config": {"password": "p"},
                "path": "/",
                "max_listed_entries": 0,
            }),
            fragment: "max_listed_entries",
        },
        Case {
            sink: false,
            kind: "parquet",
            config: json!({
                "source": {"type": "local_path", "path": "x.parquet"},
                "concurrency": 0,
            }),
            fragment: "concurrency must be > 0",
        },
        Case {
            sink: false,
            kind: "grpc",
            config: json!({
                "endpoint": "http://127.0.0.1:1",
                "service_name": "s.S",
                "method_name": "M",
                "request": {},
                "descriptor_set_path": "d.bin",
                "auth": {"type": "none"},
                "reconnect_initial_backoff": 0,
            }),
            fragment: "reconnect_initial_backoff",
        },
        Case {
            sink: false,
            kind: "sqlite",
            config: json!({
                "database_url": "sqlite::memory:",
                "query": "SELECT 1",
                "batch_size": 2_000_000,
            }),
            fragment: "exceeds maximum",
        },
        Case {
            sink: true,
            kind: "sqlite",
            config: json!({
                "database_url": "sqlite::memory:",
                "table_name": "t",
                "column_mapping": {"json": {"column": "data"}},
                "write_mode": "upsert",
                "key": ["id"],
            }),
            fragment: "requires column_mapping: auto_map",
        },
        Case {
            sink: true,
            kind: "postgres",
            config: json!({
                "connection_url": "postgres://127.0.0.1:1/d",
                "table_name": "t",
                "write_mode": "upsert",
                "key": ["id"],
            }),
            fragment: "requires column_mapping: auto_map",
        },
        Case {
            sink: true,
            kind: "mysql",
            config: json!({
                "connection_url": "mysql://127.0.0.1:1/d",
                "table_name": "t",
                "write_mode": "upsert",
                "key": ["id"],
            }),
            fragment: "requires column_mapping: auto_map",
        },
    ]
}

#[tokio::test]
async fn validate_and_the_constructor_refuse_the_same_configs_with_the_same_text() {
    let auth = auth_catalog::build_auth_catalog(None).unwrap();
    for case in cases() {
        let what = format!(
            "{} {}",
            if case.sink { "sink" } else { "source" },
            case.kind
        );
        let validated = if case.sink {
            validate_sink_config(case.kind, "parity", case.config.clone())
        } else {
            validate_source_config(case.kind, "parity", case.config.clone())
        };
        let from_validate = validated.expect_err(&what).to_string();
        assert!(
            from_validate.contains(case.fragment),
            "{what}: validate said {from_validate:?}, expected {:?}",
            case.fragment
        );
        // Built straight away: it must fail on the same check, fast, without
        // trying to connect.
        let built = tokio::time::timeout(Duration::from_secs(5), async {
            if case.sink {
                build_sink(case.kind, case.config.clone(), &auth)
                    .await
                    .map(|_| ())
            } else {
                build_source(case.kind, case.config.clone(), &auth, None)
                    .await
                    .map(|_| ())
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}: the constructor tried to connect"));
        let from_build = built.expect_err(&what).to_string();
        assert!(
            from_build.contains(case.fragment),
            "{what}: the constructor said {from_build:?}, expected {:?}",
            case.fragment
        );
    }
}
