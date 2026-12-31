//! Pure helpers for building catalog observations (#279): dataset-URI
//! canonicalization (fold `${now.*}`-derived segments back to their tokens,
//! redact credentials) and schema inference over the run's record samples.

use serde_json::Value;

pub use crate::dataset_uri::canonicalize_uri;

/// Infer an `infer_schema`-shaped record schema from a run's sample, `None`
/// when no object record was sampled (an empty run, or scalar / array rows
/// only, which carry no record shape). A sample of **empty objects** is a real
/// observation: the empty schema is returned so the timeline records that every
/// column went away rather than keeping the earlier fields (R554).
pub fn schema_from_samples(samples: &[Value]) -> Option<Value> {
    if !samples.iter().any(Value::is_object) {
        return None;
    }
    Some(faucet_core::schema::infer_schema(samples))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A run that sampled only empty objects records the empty schema; scalars
    /// alone still record nothing (R554).
    #[test]
    fn schema_from_samples_records_empty_objects() {
        let empty = schema_from_samples(&[json!({}), json!({})]).unwrap();
        assert_eq!(empty["properties"], json!({}));
        assert!(schema_from_samples(&[json!({}), json!("scalar")]).is_some());
        assert!(schema_from_samples(&[json!("a"), json!(1)]).is_none());
        assert!(schema_from_samples(&[]).is_none());
    }

    #[test]
    fn schema_from_samples_requires_object_records() {
        assert!(schema_from_samples(&[]).is_none());
        assert!(schema_from_samples(&[json!("scalar")]).is_none());
        let schema = schema_from_samples(&[json!({"id": 1, "name": "a"})]).unwrap();
        assert_eq!(schema["type"], "object");
        assert!(schema["properties"]["id"].is_object());
    }
}
