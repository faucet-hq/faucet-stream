//! Confluent JSON Schema: payload is plain JSON, wrapped in the Confluent
//! wire envelope and optionally validated against the registered schema.

use crate::schema_registry::{client::SchemaRegistryClient, envelope, fault};
use faucet_core::FaucetError;
use serde_json::Value;

/// Decode `bytes` into a `serde_json::Value`. If `validate` is true, the
/// decoded JSON is validated against the writer schema from the registry.
pub async fn decode(
    client: &SchemaRegistryClient,
    bytes: &[u8],
    validate: bool,
) -> Result<Value, FaucetError> {
    let (schema_id, body) = envelope::decode(bytes)?;
    let (json, rewritten) = faucet_core::fidelity::from_slice_counting(body)
        .map_err(|e| FaucetError::Source(format!("json-schema decode: {e}")))?;
    if validate {
        let validator = match client.compiled_for::<jsonschema::Validator>("json-schema", schema_id)
        {
            Some(validator) => validator,
            None => {
                let registered = client.get_schema(schema_id).await?;
                registered.expect_type("JSON")?;
                let references: Vec<(String, String)> = client
                    .references(&registered)
                    .await?
                    .into_iter()
                    .map(|(name, s)| (name, s.schema))
                    .collect();
                let mut key = registered.schema.clone();
                for (name, text) in &references {
                    key.push('\u{0}');
                    key.push_str(name);
                    key.push('\u{0}');
                    key.push_str(text);
                }
                let validator = client
                    .parsed("json-schema", &key, |_| {
                        compile(&registered.schema, &references)
                    })
                    .map_err(fault::registry)?;
                client.remember_compiled("json-schema", schema_id, validator.clone());
                validator
            }
        };
        // Validate the payload as the producer wrote it: the fidelity parse
        // turns numbers JSON cannot hold exactly into strings, which a schema
        // declaring `integer` / `number` would refuse. A number beyond the
        // parser's range falls back to the decoded value.
        // With nothing rewritten the decoded value is the as-written one.
        let as_written: Option<Value> = if rewritten == 0 {
            None
        } else {
            serde_json::from_slice(body).ok()
        };
        let messages: Vec<String> = validator
            .iter_errors(as_written.as_ref().unwrap_or(&json))
            .map(|e| e.to_string())
            .collect();
        if !messages.is_empty() {
            return Err(FaucetError::Source(format!(
                "json-schema validation failed: {}",
                messages.join("; ")
            )));
        }
    }
    Ok(json)
}

/// The base every relative reference name resolves against.
const REFERENCE_BASE: &str = "https://schema-registry.faucet.invalid/";

fn reference_uri(name: &str) -> String {
    if name.contains(':') {
        name.to_string()
    } else {
        format!("{REFERENCE_BASE}{name}")
    }
}

/// A validator for `schema` whose `$ref`s may name `references` by their
/// reference names.
fn compile(
    schema: &str,
    references: &[(String, String)],
) -> Result<jsonschema::Validator, FaucetError> {
    let parse = |text: &str| -> Result<Value, FaucetError> {
        serde_json::from_str(text)
            .map_err(|e| FaucetError::Source(format!("json-schema parse: {e}")))
    };
    let schema_value = parse(schema)?;
    if references.is_empty() {
        return jsonschema::validator_for(&schema_value)
            .map_err(|e| FaucetError::Source(format!("json-schema compile: {e}")));
    }
    let mut registry = jsonschema::Registry::new();
    for (name, text) in references {
        registry = registry
            .add(reference_uri(name), parse(text)?)
            .map_err(|e| FaucetError::Source(format!("json-schema reference '{name}': {e}")))?;
    }
    let registry = registry
        .prepare()
        .map_err(|e| FaucetError::Source(format!("json-schema references: {e}")))?;
    jsonschema::options()
        .with_base_uri(format!("{REFERENCE_BASE}schema"))
        .with_registry(&registry)
        .build(&schema_value)
        .map_err(|e| FaucetError::Source(format!("json-schema compile: {e}")))
}

/// Encode `value` as JSON under `subject`, registering the schema first.
pub async fn encode(
    client: &SchemaRegistryClient,
    subject: &str,
    schema_text: &str,
    value: &Value,
) -> Result<Vec<u8>, FaucetError> {
    let id = client.register_schema(subject, "JSON", schema_text).await?;
    let payload =
        serde_json::to_vec(value).map_err(|e| FaucetError::Source(format!("json encode: {e}")))?;
    Ok(envelope::encode(id, &payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SchemaRegistryConfig;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn validation_follows_schema_references() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/31"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": r#"{"type":"object","properties":{"qty":{"$ref":"qty.json"}}}"#,
                "schemaType": "JSON",
                "references": [{"name": "qty.json", "subject": "qty", "version": 1}]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/subjects/qty/versions/1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": r#"{"type":"integer","minimum":1}"#, "schemaType": "JSON"
            })))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let good = envelope::encode(31, br#"{"qty": 3}"#);
        assert_eq!(
            decode(&client, &good, true).await.unwrap(),
            serde_json::json!({"qty": 3})
        );
        let cached = client
            .compiled_for::<jsonschema::Validator>("json-schema", 31)
            .expect("the validator is cached by schema id");
        let bad = envelope::encode(31, br#"{"qty": 0}"#);
        let err = decode(&client, &bad, true).await.unwrap_err();
        assert!(err.to_string().contains("validation failed"), "{err}");
        let reused = client
            .compiled_for::<jsonschema::Validator>("json-schema", 31)
            .unwrap();
        assert!(
            std::sync::Arc::ptr_eq(&cached, &reused),
            "reused, not rebuilt"
        );
    }

    #[tokio::test]
    async fn json_schema_round_trip_without_validation() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/subjects/orders-value/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 7})))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let value = serde_json::json!({"order_id": "abc", "qty": 3});
        let bytes = encode(&client, "orders-value", r#"{"type":"object"}"#, &value)
            .await
            .unwrap();
        let decoded = decode(&client, &bytes, false).await.unwrap();
        assert_eq!(decoded, value);
    }

    #[tokio::test]
    async fn json_schema_validation_rejects_bad_payload() {
        let server = MockServer::start().await;
        let schema_text =
            r#"{"type":"object","required":["qty"],"properties":{"qty":{"type":"integer"}}}"#;
        Mock::given(method("POST"))
            .and(path("/subjects/orders-value/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 9})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/9"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": schema_text,
                "schemaType": "JSON",
            })))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let value = serde_json::json!({"name": "no qty here"});
        let bytes = encode(&client, "orders-value", schema_text, &value)
            .await
            .unwrap();
        let err = decode(&client, &bytes, true).await.unwrap_err();
        assert!(format!("{err}").contains("validation failed"));
    }

    #[tokio::test]
    async fn json_schema_validation_accepts_valid_payload() {
        let server = MockServer::start().await;
        let schema_text =
            r#"{"type":"object","required":["qty"],"properties":{"qty":{"type":"integer"}}}"#;
        Mock::given(method("POST"))
            .and(path("/subjects/orders-value/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 9})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/9"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": schema_text,
                "schemaType": "JSON",
            })))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let value = serde_json::json!({"qty": 5});
        let bytes = encode(&client, "orders-value", schema_text, &value)
            .await
            .unwrap();
        let decoded = decode(&client, &bytes, true).await.unwrap();
        assert_eq!(decoded["qty"], 5);
    }
}
