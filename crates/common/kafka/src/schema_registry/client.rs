//! Cached HTTP client for the Confluent Schema Registry REST API.

use crate::schema_registry::{SchemaRegistryConfig, fault};
use faucet_core::FaucetError;
use lru::LruCache;
use serde::Deserialize;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Raw schema document returned by the registry.
#[derive(Debug, Clone, Deserialize)]
pub struct RegistrySchema {
    pub schema: String,
    #[serde(
        default = "default_schema_type",
        rename = "schemaType",
        alias = "schema_type"
    )]
    pub schema_type: String,
    #[serde(default)]
    pub references: Vec<SchemaReference>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

fn default_schema_type() -> String {
    "AVRO".into()
}

/// The most references followed from one schema, transitively.
const MAX_REFERENCES: usize = 256;

/// The largest registry response read (schemas are far smaller; Confluent's
/// own request limit is 8 MiB).
const SCHEMA_RESPONSE_MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Extra looks at an id the registry calls unknown, to ride out a follower
/// that has not yet replicated a just-registered schema.
const ID_NOT_FOUND_RETRIES: u32 = 2;

/// Whether a 404 body is the registry's "schema not found" (`40403`) rather
/// than a wrong URL or a gateway's own 404 page.
fn is_id_not_found(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("error_code").and_then(serde_json::Value::as_i64))
        == Some(40403)
}

/// Split URL userinfo off `url`: credentials move into Basic auth (an explicit
/// `auth` wins) and the base URL is kept without them, so no error text,
/// log line or Debug output can carry the password.
fn split_userinfo(
    url: &str,
    auth: Option<crate::BasicAuth>,
) -> Result<(String, Option<crate::BasicAuth>), FaucetError> {
    let mut parsed = url::Url::parse(url)
        .map_err(|_| FaucetError::Config("schema_registry.url is not a valid URL".to_string()))?;
    let mut auth = auth;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        if auth.is_none() {
            auth = Some(crate::BasicAuth {
                username: percent_decode(parsed.username()),
                password: percent_decode(parsed.password().unwrap_or("")),
            });
        } else {
            tracing::warn!(
                "schema_registry.url carries credentials and `auth` is set; the URL's are ignored"
            );
        }
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
    }
    Ok((parsed.as_str().trim_end_matches('/').to_string(), auth))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl RegistrySchema {
    /// Refuse a schema registered as another type than the codec reads
    /// (`AVRO`, `PROTOBUF`, `JSON`).
    pub fn expect_type(&self, want: &str) -> Result<(), FaucetError> {
        if self.schema_type.eq_ignore_ascii_case(want) {
            Ok(())
        } else {
            Err(FaucetError::Source(format!(
                "schema registry: the writer schema is registered as {}, but the configured \
                 format reads {want}",
                self.schema_type
            )))
        }
    }
}

/// HTTP client that fetches and caches Schema Registry entries.
///
/// Cloning is cheap (`Arc`); the cache is shared across clones.
#[derive(Clone)]
pub struct SchemaRegistryClient {
    http: faucet_core::http::Client,
    base_url: String,
    auth: Option<crate::BasicAuth>,
    cache: Arc<Mutex<LruCache<u32, RegistrySchema>>>,
    /// Caches `register_schema` results so the same `(subject, schema)` does
    /// not POST to the registry on every produced record (#78/#30). Keyed by
    /// subject, then schema type + schema text.
    register_cache: Arc<Mutex<RegisterCache>>,
    /// Parsed/compiled schemas keyed by codec + schema text, so a codec
    /// parses an Avro schema, compiles a `.proto` or builds a JSON Schema
    /// validator once per schema rather than once per message (#789 MSG-65).
    parsed: Arc<std::sync::Mutex<ParsedCache>>,
    /// Backend-call context (#880), shared by clones: the connector forwards
    /// the run's context here, so a registry request ends at the run's
    /// deadline and is metered (`schema`, `register`).
    calls: Arc<faucet_core::CallSlot>,
    /// Schemas fetched by subject and version, for references.
    versions: Arc<Mutex<LruCache<(String, i32), RegistrySchema>>>,
    /// The built codec / descriptor pool / validator per codec and schema
    /// id. A registered schema id never changes, so a hit skips fetching the
    /// schema and resolving its references again.
    compiled: Arc<std::sync::Mutex<CompiledCache>>,
}

type CompiledCache = LruCache<(&'static str, u32), Arc<dyn std::any::Any + Send + Sync>>;

type ParsedSchema = Arc<dyn std::any::Any + Send + Sync>;

/// Schema text → (codec kind, parsed schema).
type ParsedCache = LruCache<String, Vec<(String, ParsedSchema)>>;

/// Subject → (schema type, schema text, registered id).
type RegisterCache = LruCache<String, Vec<(String, String, u32)>>;

/// Entries one cache key keeps for its second key part (codec kind, schema
/// type and text); the oldest is dropped past it.
const ENTRIES_PER_KEY: usize = 16;

/// Look up `matches` among `key`'s entries without building a composite key.
fn entry_of<'a, E>(
    cache: &'a mut LruCache<String, Vec<E>>,
    key: &str,
    matches: impl Fn(&E) -> bool,
) -> Option<&'a E> {
    cache.get(key)?.iter().find(|e| matches(e))
}

/// Store `entry` under `key`, replacing one `matches` finds.
fn put_entry<E>(
    cache: &mut LruCache<String, Vec<E>>,
    key: &str,
    entry: E,
    matches: impl Fn(&E) -> bool,
) {
    match cache.get_mut(key) {
        Some(entries) => {
            entries.retain(|e| !matches(e));
            if entries.len() >= ENTRIES_PER_KEY {
                entries.remove(0);
            }
            entries.push(entry);
        }
        None => {
            cache.put(key.to_string(), vec![entry]);
        }
    }
}

impl SchemaRegistryClient {
    pub fn new(config: &SchemaRegistryConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let http = faucet_core::http::Client::builder()
            .timeout(config.request_timeout)
            .max_response_bytes(Some(SCHEMA_RESPONSE_MAX_BYTES))
            .build()
            .map_err(|e| FaucetError::Config(format!("schema-registry HTTP client: {e}")))?;
        let capacity = NonZeroUsize::new(config.cache_capacity).unwrap();
        let (base_url, auth) = split_userinfo(&config.url, config.auth.clone())?;
        Ok(Self {
            http,
            base_url,
            auth,
            cache: Arc::new(Mutex::new(LruCache::new(capacity))),
            register_cache: Arc::new(Mutex::new(LruCache::new(capacity))),
            parsed: Arc::new(std::sync::Mutex::new(LruCache::new(capacity))),
            versions: Arc::new(Mutex::new(LruCache::new(capacity))),
            compiled: Arc::new(std::sync::Mutex::new(LruCache::new(capacity))),
            calls: Arc::new(faucet_core::CallSlot::new(
                faucet_core::CallContext::new()
                    .without_timeout()
                    .with_retry(faucet_core::RetryPolicy {
                        max_attempts: 3,
                        base: std::time::Duration::from_millis(200),
                        ..faucet_core::RetryPolicy::default()
                    }),
            )),
        })
    }

    /// Install the run's call context (the connector forwards its own).
    pub fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    /// Install the round-trip recorder registry requests are counted on.
    pub fn set_roundtrip_recorder(
        &self,
        recorder: Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    /// The parsed form of `text` for codec `kind`, built with `build` on the
    /// first request and shared afterwards. A failed build is not cached.
    pub fn parsed<T, F>(&self, kind: &str, text: &str, build: F) -> Result<Arc<T>, FaucetError>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&str) -> Result<T, FaucetError>,
    {
        if let Some(hit) =
            self.parsed.lock().ok().and_then(|mut c| {
                entry_of(&mut c, text, |(k, _)| k == kind).map(|(_, v)| v.clone())
            })
            && let Ok(t) = hit.downcast::<T>()
        {
            return Ok(t);
        }
        let built = Arc::new(build(text)?);
        if let Ok(mut c) = self.parsed.lock() {
            put_entry(
                &mut c,
                text,
                (kind.to_string(), built.clone() as ParsedSchema),
                |(k, _)| k == kind,
            );
        }
        Ok(built)
    }

    /// The value a codec of `kind` built for `schema_id` and stored with
    /// [`remember_compiled`](Self::remember_compiled), if still cached.
    pub fn compiled_for<T>(&self, kind: &'static str, schema_id: u32) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        let hit = self
            .compiled
            .lock()
            .ok()
            .and_then(|mut c| c.get(&(kind, schema_id)).cloned())?;
        hit.downcast::<T>().ok()
    }

    /// Store what a codec of `kind` built for `schema_id` (with every
    /// reference resolved), so later messages with that id reuse it.
    pub fn remember_compiled<T>(&self, kind: &'static str, schema_id: u32, value: Arc<T>)
    where
        T: Send + Sync + 'static,
    {
        if let Ok(mut c) = self.compiled.lock() {
            c.put(
                (kind, schema_id),
                value as Arc<dyn std::any::Any + Send + Sync>,
            );
        }
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.auth {
            Some(a) => req.basic_auth(&a.username, Some(&a.password)),
            None => req,
        }
    }

    /// Fetch the schema by ID, consulting the LRU first.
    pub async fn get_schema(&self, schema_id: u32) -> Result<RegistrySchema, FaucetError> {
        {
            let mut cache = self.cache.lock().await;
            if let Some(hit) = cache.get(&schema_id) {
                return Ok(hit.clone());
            }
        }

        let url = format!("{}/schemas/ids/{schema_id}", self.base_url);
        let mut lag_retries = 0;
        let schema = loop {
            match self.fetch_schema(&url).await {
                Ok(schema) => break schema,
                Err(FaucetError::HttpStatus {
                    status: 404, body, ..
                }) if is_id_not_found(&body) => {
                    // A follower that has not replicated a just-registered
                    // schema answers 40403; look again briefly before calling
                    // the id unknown.
                    if lag_retries < ID_NOT_FOUND_RETRIES {
                        lag_retries += 1;
                        self.calls
                            .wait(std::time::Duration::from_millis(200))
                            .await
                            .map_err(fault::registry)?;
                        continue;
                    }
                    // The message's own writer schema id does not exist: a
                    // property of the payload.
                    return Err(FaucetError::Source(format!(
                        "schema registry: schema id {schema_id} not found"
                    )));
                }
                Err(e) => return Err(fault::registry(e)),
            }
        };

        let mut cache = self.cache.lock().await;
        cache.put(schema_id, schema.clone());
        Ok(schema)
    }

    /// GET one schema document from `url` through the call context: retried
    /// under the context's policy, body size bounded, errors credential-free.
    async fn fetch_schema(&self, url: &str) -> Result<RegistrySchema, FaucetError> {
        self.calls
            .call("schema", || async {
                let resp = self.http.send(self.apply_auth(self.http.get(url))).await?;
                if !resp.status().is_success() {
                    return Err(faucet_core::http::status_error(resp).await);
                }
                self.http.json(resp).await
            })
            .await
    }

    /// Every schema `schema` references, transitively, each named by the
    /// reference name the referring schema uses; a schema comes after those it
    /// references. A cycle or more than 256 references is an error.
    pub async fn references(
        &self,
        schema: &RegistrySchema,
    ) -> Result<Vec<(String, RegistrySchema)>, FaucetError> {
        let mut out: Vec<(String, RegistrySchema)> = Vec::new();
        let mut done: std::collections::HashSet<(String, i32)> = Default::default();
        let mut path: Vec<(String, i32)> = Vec::new();
        for r in &schema.references {
            Box::pin(self.collect_reference(r, &mut out, &mut done, &mut path))
                .await
                .map_err(fault::registry)?;
        }
        Ok(out)
    }

    async fn collect_reference(
        &self,
        r: &SchemaReference,
        out: &mut Vec<(String, RegistrySchema)>,
        done: &mut std::collections::HashSet<(String, i32)>,
        path: &mut Vec<(String, i32)>,
    ) -> Result<(), FaucetError> {
        let key = (r.subject.clone(), r.version);
        if done.contains(&key) {
            return Ok(());
        }
        if path.contains(&key) {
            return Err(FaucetError::Source(format!(
                "schema registry: schema references form a cycle through {} version {}",
                r.subject, r.version
            )));
        }
        if done.len() >= MAX_REFERENCES {
            return Err(FaucetError::Source(format!(
                "schema registry: a schema references more than {MAX_REFERENCES} schemas"
            )));
        }
        let referenced = self.get_subject_version(&r.subject, r.version).await?;
        path.push(key.clone());
        for inner in &referenced.references {
            Box::pin(self.collect_reference(inner, out, done, path)).await?;
        }
        path.pop();
        done.insert(key);
        out.push((r.name.clone(), referenced));
        Ok(())
    }

    /// Fetch the schema registered under `subject` at `version`.
    pub async fn get_subject_version(
        &self,
        subject: &str,
        version: i32,
    ) -> Result<RegistrySchema, FaucetError> {
        let key = (subject.to_string(), version);
        if let Some(hit) = self.versions.lock().await.get(&key) {
            return Ok(hit.clone());
        }
        let url = format!(
            "{}/subjects/{}/versions/{version}",
            self.base_url,
            faucet_core::encode_url_component(subject)
        );
        let schema = self.fetch_schema(&url).await.map_err(fault::registry)?;
        self.versions.lock().await.put(key, schema.clone());
        Ok(schema)
    }

    /// Register a schema under `subject`, returning the registry-assigned ID.
    pub async fn register_schema(
        &self,
        subject: &str,
        schema_type: &str,
        schema_text: &str,
    ) -> Result<u32, FaucetError> {
        // The registry's register endpoint is idempotent, but POSTing on every
        // record is a severe throughput ceiling — cache the assigned id keyed
        // by the full (subject, type, schema) tuple (#78/#30).
        let same = |(t, text, _): &(String, String, u32)| t == schema_type && text == schema_text;
        {
            let mut cache = self.register_cache.lock().await;
            if let Some(&(_, _, id)) = entry_of(&mut cache, subject, same) {
                return Ok(id);
            }
        }

        let url = format!(
            "{}/subjects/{}/versions",
            self.base_url,
            faucet_core::encode_url_component(subject)
        );
        let body = serde_json::json!({
            "schemaType": schema_type,
            "schema": schema_text,
        });
        #[derive(Deserialize)]
        struct RegisterResp {
            id: u32,
        }
        // The body is built once so a resend is byte-identical. Confluent's
        // register endpoint is idempotent (an existing identical schema
        // returns its id), so a retry after an unknown outcome cannot create a
        // second schema.
        let bytes = serde_json::to_vec(&body).map_err(FaucetError::Json)?;
        let parsed: RegisterResp = self
            .calls
            .call("register", || async {
                let resp = self
                    .http
                    .send(
                        self.apply_auth(
                            self.http
                                .post(&url)
                                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                                .body(bytes.clone()),
                        ),
                    )
                    .await?;
                if !resp.status().is_success() {
                    return Err(faucet_core::http::status_error(resp).await);
                }
                self.http.json(resp).await.map_err(|e| match e {
                    FaucetError::Json(e) => {
                        FaucetError::Sink(format!("schema registry register JSON decode: {e}"))
                    }
                    other => other,
                })
            })
            .await?;
        put_entry(
            &mut *self.register_cache.lock().await,
            subject,
            (schema_type.to_string(), schema_text.to_string(), parsed.id),
            same,
        );
        Ok(parsed.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SchemaRegistryConfig;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn entries_are_found_by_both_key_parts_and_capped_per_key() {
        let mut cache: LruCache<String, Vec<(String, u32)>> =
            LruCache::new(NonZeroUsize::new(4).unwrap());
        put_entry(&mut cache, "s", ("a".into(), 1), |(k, _)| k == "a");
        put_entry(&mut cache, "s", ("b".into(), 2), |(k, _)| k == "b");
        put_entry(&mut cache, "s", ("a".into(), 3), |(k, _)| k == "a");
        assert_eq!(
            entry_of(&mut cache, "s", |(k, _)| k == "a"),
            Some(&("a".into(), 3))
        );
        assert_eq!(
            entry_of(&mut cache, "s", |(k, _)| k == "b"),
            Some(&("b".into(), 2))
        );
        assert_eq!(entry_of(&mut cache, "t", |(k, _)| k == "a"), None);
        assert_eq!(cache.get("s").unwrap().len(), 2);
        for i in 0..ENTRIES_PER_KEY as u32 + 3 {
            let k = format!("k{i}");
            put_entry(&mut cache, "s", (k.clone(), i), |(e, _)| *e == k);
        }
        let kept = cache.get("s").unwrap();
        assert_eq!(kept.len(), ENTRIES_PER_KEY);
        assert_eq!(kept.last().unwrap().1, ENTRIES_PER_KEY as u32 + 2);
        assert!(entry_of(&mut cache, "s", |(k, _)| k == "a").is_none());
    }

    #[test]
    fn parsed_schemas_are_kept_per_codec_kind() {
        let client =
            SchemaRegistryClient::new(&SchemaRegistryConfig::new("http://127.0.0.1:1")).unwrap();
        let builds = std::sync::atomic::AtomicUsize::new(0);
        let build = |t: &str| {
            builds.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok::<String, FaucetError>(t.to_uppercase())
        };
        let a = client.parsed("avro", "text", build).unwrap();
        let b = client.parsed("avro", "text", build).unwrap();
        let c = client.parsed("protobuf", "text", build).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a, &c));
        assert_eq!(*c, "TEXT");
        assert_eq!(builds.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn register_schema_keeps_one_id_per_type_and_text() {
        use wiremock::matchers::body_partial_json;
        let server = MockServer::start().await;
        for (schema, id) in [("\"string\"", 1), ("\"long\"", 2)] {
            Mock::given(method("POST"))
                .and(path("/subjects/s-value/versions"))
                .and(body_partial_json(
                    serde_json::json!({"schema": schema, "schemaType": "AVRO"}),
                ))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": id})),
                )
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("POST"))
            .and(path("/subjects/s-value/versions"))
            .and(body_partial_json(serde_json::json!({"schemaType": "JSON"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 3})))
            .expect(1)
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        for _ in 0..3 {
            assert_eq!(
                client
                    .register_schema("s-value", "AVRO", "\"string\"")
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                client
                    .register_schema("s-value", "AVRO", "\"long\"")
                    .await
                    .unwrap(),
                2
            );
            assert_eq!(
                client
                    .register_schema("s-value", "JSON", "\"string\"")
                    .await
                    .unwrap(),
                3
            );
        }
        drop(server);
    }

    #[tokio::test]
    async fn get_schema_caches_after_first_fetch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": "{\"type\":\"string\"}",
                "schemaType": "AVRO",
            })))
            .expect(1) // exactly one network call
            .mount(&server)
            .await;

        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let first = client.get_schema(1).await.unwrap();
        let second = client.get_schema(1).await.unwrap();
        assert_eq!(first.schema, second.schema);
    }

    #[tokio::test]
    async fn a_hung_registry_request_ends_at_the_call_deadline() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/7"))
            .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(30)))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        client
            .set_call_context(faucet_core::CallContext::new().with_deadline(
                tokio::time::Instant::now() + std::time::Duration::from_millis(200),
            ));
        let started = std::time::Instant::now();
        let err = client.get_schema(7).await.unwrap_err();
        assert!(matches!(err, FaucetError::Timeout { .. }), "{err:?}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    #[tokio::test]
    async fn get_schema_returns_error_on_404() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/99"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        assert!(client.get_schema(99).await.is_err());
    }

    #[tokio::test]
    async fn a_503_is_retried_and_a_persistent_one_is_a_registry_fault() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/5"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/5"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "schema": "\"string\""
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/6"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        assert_eq!(client.get_schema(5).await.unwrap().schema, "\"string\"");
        let err = client.get_schema(6).await.unwrap_err();
        assert!(!fault::is_payload_fault(&err), "{err:?}");
    }

    #[tokio::test]
    async fn only_a_40403_body_is_a_payload_fault() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/40"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({
                "error_code": 40403, "message": "Schema 40 not found"
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/41"))
            .respond_with(ResponseTemplate::new(404).set_body_string("<html>gateway</html>"))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let unknown = client.get_schema(40).await.unwrap_err();
        assert!(fault::is_payload_fault(&unknown), "{unknown:?}");
        let gateway = client.get_schema(41).await.unwrap_err();
        assert!(!fault::is_payload_fault(&gateway), "{gateway:?}");
    }

    #[tokio::test]
    async fn an_oversize_or_malformed_body_is_a_registry_fault() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/8"))
            .respond_with(ResponseTemplate::new(200).set_body_string("not json"))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let err = client.get_schema(8).await.unwrap_err();
        assert!(!fault::is_payload_fault(&err), "{err:?}");
    }

    #[tokio::test]
    async fn url_credentials_move_to_basic_auth_and_never_appear_in_errors() {
        use wiremock::matchers::header;
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/schemas/ids/9"))
            .and(header("authorization", "Basic dXNlcjpwdw=="))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let url = server.uri().replacen("http://", "http://user:pw@", 1);
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(url.clone())).unwrap();
        let err = client.get_schema(9).await.unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("500"),
            "the basic credentials were sent: {text}"
        );
        assert!(!text.contains("pw"), "{text}");
        let dbg = format!("{:?}", SchemaRegistryConfig::new(url));
        assert!(!dbg.contains("pw"), "{dbg}");
    }

    #[test]
    fn a_zero_request_timeout_is_refused() {
        let mut c = SchemaRegistryConfig::new("http://localhost:8081");
        c.request_timeout = std::time::Duration::ZERO;
        assert!(c.validate().is_err());
    }

    #[tokio::test]
    async fn register_schema_returns_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/subjects/test-value/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 7})))
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        let id = client
            .register_schema("test-value", "AVRO", "\"string\"")
            .await
            .unwrap();
        assert_eq!(id, 7);
    }

    #[tokio::test]
    async fn register_schema_caches_after_first_post() {
        // Regression for #78/#30: registering the same (subject, schema) must
        // hit the registry only once, not once per produced record.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/subjects/test-value/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 7})))
            .expect(1) // exactly one network call across repeated registrations
            .mount(&server)
            .await;
        let client = SchemaRegistryClient::new(&SchemaRegistryConfig::new(server.uri())).unwrap();
        for _ in 0..5 {
            let id = client
                .register_schema("test-value", "AVRO", "\"string\"")
                .await
                .unwrap();
            assert_eq!(id, 7);
        }
        // wiremock asserts expect(1) on drop.
        drop(server);
    }

    #[test]
    fn validate_accepts_http_url() {
        let c = SchemaRegistryConfig::new("http://localhost:8081");
        assert!(c.validate().is_ok());
    }

    #[test]
    fn validate_rejects_non_http_scheme() {
        let mut c = SchemaRegistryConfig::new("ftp://localhost");
        c.cache_capacity = 1024;
        c.request_timeout = std::time::Duration::from_secs(10);
        assert!(c.validate().is_err());
    }

    #[test]
    fn validate_rejects_zero_cache_capacity() {
        let mut c = SchemaRegistryConfig::new("http://localhost");
        c.cache_capacity = 0;
        assert!(c.validate().is_err());
    }
}
