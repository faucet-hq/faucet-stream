use faucet_core::capabilities::config::{bool_field, is_set, tag};
use faucet_core::{Capabilities, ConnectorDescriptor};
use serde_json::Value;

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: ConnectorDescriptor = ConnectorDescriptor::new("spanner", capabilities)
    .with_host_identity(faucet_common_spanner::host_identity);

fn capabilities(config: &Value) -> Capabilities {
    Capabilities::builder()
        .discover(true)
        .shardable(config.is_null() || is_set(config, "shard"))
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
    use serde_json::json;

    #[test]
    fn unsharded_config_discovers_only() {
        assert_eq!(DESCRIPTOR.kind(), "spanner");
        let c = DESCRIPTOR.capabilities(&json!({"query": "SELECT 1"}));
        assert!(c.discover() && !c.shardable());
        assert!(!c.exactly_once() && !c.columnar() && !c.native());
        assert!(!DESCRIPTOR.capabilities(&json!({"shard": null})).shardable());
    }

    #[test]
    fn scalar_columnar_follows_the_config() {
        let on = |c: Value| DESCRIPTOR.capabilities(&c).scalar_columnar();
        let enabled = cfg!(feature = "arrow");
        assert_eq!(on(json!({"columnar": true})), enabled);
        assert!(!on(json!({})));
        assert!(!on(json!({"columnar": false})));
        assert!(!on(json!({"columnar": true, "batch_size": 0})));
        assert!(!on(json!({
            "columnar": true,
            "replication": {"type": "incremental", "column": "id", "initial_value": 0}
        })));
        assert_eq!(
            on(json!({"columnar": true, "replication": {"type": "full"}})),
            enabled
        );
        assert_eq!(on(Value::Null), enabled);
    }

    #[test]
    fn shard_block_makes_it_shardable() {
        let c = DESCRIPTOR.capabilities(&json!({"shard": {"key": "id"}}));
        assert!(c.discover() && c.shardable());
    }

    #[test]
    fn kind_level_view() {
        let c = DESCRIPTOR.capabilities(&Value::Null);
        assert!(c.discover() && c.shardable() && !c.keyed_dedup());
    }
}
