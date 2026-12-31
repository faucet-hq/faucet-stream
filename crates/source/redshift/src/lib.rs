#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-source-redshift
//!
//! Amazon Redshift query source connector for the faucet-stream ecosystem.
//!
//! Redshift is PostgreSQL wire-compatible, so this source connects through
//! `sqlx`'s Postgres driver, executes a configurable SQL query, and streams the
//! result rows as `serde_json::Value` records with `O(batch_size)` memory.
//! It supports full and incremental (bookmark-based) replication.

#[cfg(feature = "arrow")]
mod columnar;
pub mod config;
pub mod convert;
mod plan;
pub mod stream;

pub use faucet_core::{FaucetError, Source};

pub use config::{BOOKMARK_TOKEN, RedshiftReplication, RedshiftSourceConfig};
pub use faucet_common_redshift::{RedshiftConnection, RedshiftCredentials, RedshiftTlsMode};
pub use stream::RedshiftSource;

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: faucet_core::ConnectorDescriptor =
    faucet_core::ConnectorDescriptor::new("redshift", capabilities)
        .with_host_identity(faucet_common_redshift::host_identity);

/// The query's columns are declared from its describe (#955); the opt-in scalar
/// columnar read is offered for a full, batched read over the wire protocol.
fn capabilities(config: &faucet_core::Value) -> faucet_core::Capabilities {
    faucet_core::Capabilities::plain_source()
        .to_builder()
        .declared_columns(true)
        .scalar_columnar(scalar_columnar(config))
        .build()
}

/// The scalar columnar read is offered when the crate has `arrow` and the
/// config turns it on for a full read with batching over the wire protocol
/// (the kind-level view, `Null`, answers true: some config enables it). The
/// Data API is read on rows.
fn scalar_columnar(config: &faucet_core::Value) -> bool {
    use faucet_core::capabilities::config::{bool_field, tag};
    cfg!(feature = "arrow")
        && (config.is_null()
            || (bool_field(config, "columnar", false)
                && config
                    .get("batch_size")
                    .and_then(faucet_core::Value::as_u64)
                    != Some(0)
                && tag(config, "replication") != Some("incremental")
                && config
                    .get("credentials")
                    .and_then(|c| c.get("type"))
                    .and_then(faucet_core::Value::as_str)
                    != Some("redshift_data_api")))
}

#[cfg(test)]
mod descriptor_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scalar_columnar_follows_the_config() {
        let on = |c: faucet_core::Value| DESCRIPTOR.capabilities(&c).scalar_columnar();
        let arrow = cfg!(feature = "arrow");
        let wire = json!({"type": "password", "config": {"password": "p"}});
        assert_eq!(on(json!({"columnar": true, "credentials": wire})), arrow);
        assert!(!on(json!({})));
        assert!(!on(json!({"columnar": false, "credentials": wire})));
        assert!(!on(
            json!({"columnar": true, "batch_size": 0, "credentials": wire})
        ));
        assert!(!on(json!({
            "columnar": true,
            "credentials": wire,
            "replication": {"type": "incremental", "column": "id", "initial_value": 0}
        })));
        assert!(!on(json!({
            "columnar": true,
            "credentials": {"type": "redshift_data_api", "config": {"workgroup_name": "w"}}
        })));
        assert_eq!(on(faucet_core::Value::Null), arrow);
        assert_eq!(DESCRIPTOR.kind(), "redshift");
    }
}
