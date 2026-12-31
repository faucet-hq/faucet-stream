//! The connector's static descriptor (RFC 0013).

use faucet_core::capabilities::config::{bool_field, is_set, tag};
use faucet_core::{Capabilities, ConnectorDescriptor, Value};

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: ConnectorDescriptor = ConnectorDescriptor::new("postgres", capabilities);

fn capabilities(config: &Value) -> Capabilities {
    Capabilities::builder()
        .discover(true)
        .shardable(config.is_null() || is_set(config, "shard"))
        .range_read(true)
        .range_digest(true)
        .declared_columns(true)
        .scalar_columnar(scalar_columnar(config))
        .build()
}

/// The scalar columnar read is offered when the crate has `arrow` and the
/// config turns it on for a full read with batching (the kind-level view,
/// `Null`, answers true: some config enables it).
fn scalar_columnar(config: &Value) -> bool {
    cfg!(feature = "arrow")
        && (config.is_null()
            || (bool_field(config, "columnar", false)
                && config.get("batch_size").and_then(Value::as_u64) != Some(0)
                && tag(config, "replication") != Some("incremental")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::json;

    #[test]
    fn shardable_follows_the_shard_block() {
        let plain = DESCRIPTOR.capabilities(&json!({"connection_url": "u", "query": "q"}));
        assert!(plain.discover() && plain.range_read() && plain.range_digest());
        assert!(plain.declared_columns());
        assert!(!plain.shardable() && !plain.exactly_once() && !plain.reports_lag());
        let sharded = DESCRIPTOR.capabilities(&json!({"shard": {"key": "id"}}));
        assert!(sharded.shardable() && sharded.range_digest());
        assert!(!DESCRIPTOR.capabilities(&json!({"shard": null})).shardable());
        let kind = DESCRIPTOR.capabilities(&Value::Null);
        assert!(kind.shardable() && kind.discover() && kind.range_read() && kind.range_digest());
        assert_eq!(DESCRIPTOR.kind(), "postgres");
    }

    #[test]
    fn scalar_columnar_follows_the_config() {
        let on = |c: Value| DESCRIPTOR.capabilities(&c).scalar_columnar();
        let arrow = cfg!(feature = "arrow");
        assert_eq!(on(json!({"columnar": true})), arrow);
        assert!(!on(json!({})));
        assert!(!on(json!({"columnar": false})));
        assert!(!on(json!({"columnar": true, "batch_size": 0})));
        assert!(!on(json!({
            "columnar": true,
            "replication": {"type": "incremental", "column": "id", "initial_value": 0}
        })));
        assert_eq!(
            on(json!({"columnar": true, "replication": {"type": "full"}})),
            arrow
        );
        assert_eq!(on(Value::Null), arrow);
    }
}
