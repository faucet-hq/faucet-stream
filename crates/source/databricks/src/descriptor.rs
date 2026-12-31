use faucet_core::capabilities::config::{bool_field, tag};
use faucet_core::{Capabilities, ConnectorDescriptor};
use serde_json::Value;

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: ConnectorDescriptor =
    ConnectorDescriptor::new("databricks", capabilities).with_host_identity(|_| Vec::new());

fn capabilities(config: &Value) -> Capabilities {
    let arrow_native = config.is_null() || bool_field(config, "arrow_native", false);
    Capabilities::builder()
        .columnar(cfg!(feature = "arrow") && arrow_native)
        .scalar_columnar(scalar_columnar(config))
        .build()
}

/// The scalar columnar read is offered when the crate has `columnar` (which
/// `arrow` implies) and the config turns it on for a full read with batching
/// (the kind-level view, `Null`, answers true: some config enables it).
fn scalar_columnar(config: &Value) -> bool {
    cfg!(feature = "columnar")
        && (config.is_null()
            || (bool_field(config, "columnar", false)
                && !bool_field(config, "arrow_native", false)
                && config.get("batch_size").and_then(Value::as_u64) != Some(0)
                && tag(config, "replication") != Some("incremental")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn row_path_declares_nothing() {
        assert_eq!(DESCRIPTOR.kind(), "databricks");
        let c = DESCRIPTOR.capabilities(&json!({"sql": "SELECT 1"}));
        assert_eq!(c, Capabilities::plain_source());
    }

    #[test]
    fn arrow_native_is_columnar_with_arrow() {
        let c = DESCRIPTOR.capabilities(&json!({"arrow_native": true}));
        assert_eq!(c.columnar(), cfg!(feature = "arrow"));
        assert!(!c.discover() && !c.shardable() && !c.exactly_once());
    }

    #[test]
    fn scalar_columnar_follows_the_config() {
        let on = |c: Value| DESCRIPTOR.capabilities(&c).scalar_columnar();
        let enabled = cfg!(feature = "columnar");
        assert_eq!(on(json!({"columnar": true})), enabled);
        assert!(!on(json!({})));
        assert!(!on(json!({"columnar": false})));
        assert!(!on(json!({"columnar": true, "batch_size": 0})));
        assert!(!on(json!({"columnar": true, "arrow_native": true})));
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
    fn kind_level_view() {
        let c = DESCRIPTOR.capabilities(&Value::Null);
        assert_eq!(c.columnar(), cfg!(feature = "arrow"));
        assert!(!c.keyed_dedup());
    }
}
