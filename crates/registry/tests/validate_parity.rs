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
    feature = "source-s3"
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
