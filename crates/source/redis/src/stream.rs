//! Redis source stream executor.

use crate::config::{RedisBinary, RedisJsonParsing, RedisSourceConfig, RedisSourceType};
use async_trait::async_trait;
use base64::Engine as _;
use faucet_core::{FaucetError, Stream, StreamPage};
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::pin::Pin;

/// How the source turns raw Redis bytes into JSON values.
#[derive(Debug, Clone, Copy)]
struct Decoding {
    parse_json: RedisJsonParsing,
    binary: RedisBinary,
}

impl Decoding {
    fn of(config: &RedisSourceConfig) -> Self {
        Self {
            parse_json: config.parse_json,
            binary: config.binary,
        }
    }

    /// Decode one value read from `key`. Invalid UTF-8 follows `binary` (a
    /// whole reply used to fail on one binary value, #789 MSG-54); valid text
    /// is parsed as JSON only as `parse_json` allows (#789 MSG-85).
    fn value(self, bytes: &[u8], key: &str) -> Result<Value, FaucetError> {
        let text = match std::str::from_utf8(bytes) {
            Ok(t) => std::borrow::Cow::Borrowed(t),
            Err(_) => match self.binary {
                RedisBinary::Base64 => {
                    return Ok(Value::String(
                        base64::engine::general_purpose::STANDARD.encode(bytes),
                    ));
                }
                RedisBinary::Lossy => String::from_utf8_lossy(bytes),
                RedisBinary::Error => {
                    return Err(FaucetError::Source(format!(
                        "Redis value at '{key}' is not valid UTF-8 (set `binary: base64` or \
                         `binary: lossy` to read binary values)"
                    )));
                }
            },
        };
        Ok(self.text(&text))
    }

    /// A key name as the record's `key`: text when it is UTF-8, else per
    /// `binary` (a non-UTF-8 key used to fail the whole read).
    fn key_name(self, key: &[u8]) -> Result<Value, FaucetError> {
        match std::str::from_utf8(key) {
            Ok(t) => Ok(Value::String(t.to_string())),
            Err(_) => match self.binary {
                RedisBinary::Base64 => Ok(Value::String(
                    base64::engine::general_purpose::STANDARD.encode(key),
                )),
                RedisBinary::Lossy => Ok(Value::String(String::from_utf8_lossy(key).into_owned())),
                RedisBinary::Error => Err(FaucetError::Source(format!(
                    "Redis key '{}' is not valid UTF-8 (set `binary: base64` or `binary: lossy` \
                     to read binary key names)",
                    String::from_utf8_lossy(key)
                ))),
            },
        }
    }

    /// Whether `bytes` come out as base64 text under this decoding (non-UTF-8
    /// with `binary: base64`): the record then says so, because the text is
    /// otherwise indistinguishable from a literal key or value of that text.
    fn is_base64(self, bytes: &[u8]) -> bool {
        matches!(self.binary, RedisBinary::Base64) && std::str::from_utf8(bytes).is_err()
    }

    fn text(self, text: &str) -> Value {
        let parse = match self.parse_json {
            RedisJsonParsing::None => false,
            RedisJsonParsing::All => true,
            RedisJsonParsing::Containers => {
                matches!(text.trim_start().as_bytes().first(), Some(b'{' | b'['))
            }
        };
        if parse && let Ok(v) = faucet_core::fidelity::from_str(text) {
            return v;
        }
        Value::String(text.to_string())
    }
}

/// A configured Redis source that reads records from Redis data structures.
pub struct RedisSource {
    config: RedisSourceConfig,
    /// Lazily-opened connection, reused across every read. A
    /// [`ConnectionManager`] reconnects after the server connection drops (a
    /// failover), where a bare multiplexed connection failed every later
    /// command until it was rebuilt (#789 MSG-78). Cheap to clone.
    conn: std::panic::AssertUnwindSafe<tokio::sync::OnceCell<ConnectionManager>>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder.
    calls: std::panic::AssertUnwindSafe<faucet_core::CallSlot>,
}

impl RedisSource {
    /// Create a new Redis source from the given configuration. The connection
    /// is opened lazily on first use, so construction stays synchronous and does
    /// no I/O; it fails only on an invalid config (an out-of-range `batch_size`).
    pub fn new(config: RedisSourceConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        config.tls.validate("redis source")?;
        Ok(Self {
            config,
            conn: std::panic::AssertUnwindSafe(tokio::sync::OnceCell::new()),
            calls: std::panic::AssertUnwindSafe(faucet_core::CallSlot::new(
                faucet_core::CallContext::new().without_timeout(),
            )),
        })
    }

    /// Return a clone of the shared connection, opening it once on first call.
    async fn connection(&self) -> Result<ConnectionManager, FaucetError> {
        let calls = self.calls.get();
        let conn = self
            .conn
            .get_or_try_init(|| {
                calls.call_once("connect", async {
                    let client =
                        faucet_common_redis::build_client(&self.config.url, &self.config.tls)?;
                    let manager = redis::aio::ConnectionManagerConfig::new()
                        .set_number_of_retries(3)
                        .set_min_delay(std::time::Duration::from_millis(2))
                        .set_max_delay(std::time::Duration::from_secs(1))
                        .set_connection_timeout(Some(std::time::Duration::from_secs(10)))
                        .set_response_timeout(None);
                    ConnectionManager::new_with_config(client, manager)
                        .await
                        .map_err(|e| FaucetError::Source(format!("Redis connection failed: {e}")))
                })
            })
            .await?;
        Ok(conn.clone())
    }

    /// Fetch all records from the configured Redis source.
    ///
    /// The same reads as [`stream_pages`](faucet_core::Source::stream_pages),
    /// collected: a `Stream` source uses `XRANGE` here too, so a preview never
    /// claims entries into a consumer group's pending list (#789 MSG-18).
    pub async fn fetch_all(&self) -> Result<Vec<Value>, FaucetError> {
        self.collect(&std::collections::HashMap::new()).await
    }

    async fn collect(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        use faucet_core::Source as _;
        let mut records = Vec::new();
        let pages = self.stream_pages(context, self.config.batch_size);
        futures::pin_mut!(pages);
        while let Some(page) = futures::StreamExt::next(&mut pages).await {
            records.extend(page?.records);
        }
        tracing::info!(records = records.len(), "Redis fetch complete");
        Ok(records)
    }
}

/// One stream entry as the server sent it: the id and the fields in arrival
/// order. A field name that repeats (`XADD s * a 1 a 2`) appears twice here;
/// redis-rs' `StreamId.map` is a `HashMap` and would collapse it.
#[derive(Debug, Clone, PartialEq)]
struct RawEntry {
    id: String,
    fields: Vec<(String, redis::Value)>,
}

fn raw_text(v: &redis::Value) -> Option<String> {
    match v {
        redis::Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        redis::Value::SimpleString(s) => Some(s.clone()),
        redis::Value::VerbatimString { text, .. } => Some(text.clone()),
        _ => None,
    }
}

/// Pair a flat `[f1, v1, f2, v2, ..]` list, or a RESP3 map, into ordered
/// `(name, value)` pairs.
fn field_pairs(
    fields: &redis::Value,
    key: &str,
) -> Result<Vec<(String, redis::Value)>, FaucetError> {
    let bad =
        |what: &str| FaucetError::Source(format!("XRANGE on '{key}': malformed reply ({what})"));
    let name = |v: &redis::Value| raw_text(v).ok_or_else(|| bad("field name is not a string"));
    match fields {
        redis::Value::Nil => Ok(Vec::new()),
        redis::Value::Array(items) => {
            if items.len() % 2 != 0 {
                return Err(bad("odd number of field items"));
            }
            items
                .chunks(2)
                .map(|kv| Ok((name(&kv[0])?, kv[1].clone())))
                .collect()
        }
        redis::Value::Map(pairs) => pairs
            .iter()
            .map(|(k, v)| Ok((name(k)?, v.clone())))
            .collect(),
        _ => Err(bad("fields are not a list")),
    }
}

/// Decode a raw `XRANGE` reply (RESP2 arrays or RESP3 maps) into entries.
/// Pure.
fn parse_stream_entries(reply: redis::Value, key: &str) -> Result<Vec<RawEntry>, FaucetError> {
    let bad =
        |what: &str| FaucetError::Source(format!("XRANGE on '{key}': malformed reply ({what})"));
    let one = |id: &redis::Value, fields: &redis::Value| {
        Ok(RawEntry {
            id: raw_text(id).ok_or_else(|| bad("entry id is not a string"))?,
            fields: field_pairs(fields, key)?,
        })
    };
    match reply {
        redis::Value::Nil => Ok(Vec::new()),
        redis::Value::Array(entries) => entries
            .iter()
            .map(|e| match e {
                redis::Value::Array(parts) if parts.len() == 2 => one(&parts[0], &parts[1]),
                _ => Err(bad("entry is not [id, fields]")),
            })
            .collect(),
        redis::Value::Map(entries) => entries.iter().map(|(id, f)| one(id, f)).collect(),
        _ => Err(bad("reply is not a list")),
    }
}

fn field_value_to_json(
    name: &str,
    v: &redis::Value,
    decoding: Decoding,
) -> Result<Value, FaucetError> {
    Ok(match v {
        redis::Value::BulkString(bytes) => decoding.value(bytes, name)?,
        redis::Value::SimpleString(s) => decoding.text(s),
        redis::Value::Int(n) => json!(n),
        redis::Value::Double(n) => json!(n),
        redis::Value::Boolean(b) => json!(b),
        redis::Value::Nil => Value::Null,
        other => Value::String(format!("{other:?}")),
    })
}

/// Convert one stream entry into the JSON record shape. A field that occurs
/// once stays a scalar; one that repeats becomes an array of its values in
/// arrival order, so no value is dropped.
fn stream_entry_to_json(entry: &RawEntry, decoding: Decoding) -> Result<Value, FaucetError> {
    // Group by name first, so a field whose value is itself an array is never
    // mistaken for a repeated field.
    let mut order: Vec<&str> = Vec::new();
    let mut values: std::collections::HashMap<&str, Vec<Value>> = std::collections::HashMap::new();
    for (field_name, field_value) in &entry.fields {
        let val = field_value_to_json(field_name, field_value, decoding)?;
        values
            .entry(field_name.as_str())
            .or_insert_with(|| {
                order.push(field_name.as_str());
                Vec::new()
            })
            .push(val);
    }
    let mut fields = serde_json::Map::new();
    for name in order {
        let mut all = values.remove(name).unwrap_or_default();
        let v = if all.len() == 1 {
            all.remove(0)
        } else {
            Value::Array(all)
        };
        fields.insert(name.to_string(), v);
    }
    Ok(json!({
        "id": entry.id,
        "fields": Value::Object(fields),
    }))
}

/// Escape the glob metacharacters `SCAN MATCH` interprets, so a value
/// substituted into a `Keys` pattern matches literally instead of widening the
/// match (#789 MSG-94).
fn escape_glob(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if matches!(c, '*' | '?' | '[' | ']' | '\\' | '^') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Substitute `context` into a `Keys` pattern, escaping each value.
fn substitute_pattern(pattern: &str, context: &std::collections::HashMap<String, Value>) -> String {
    let escaped: std::collections::HashMap<String, Value> = context
        .iter()
        .map(|(k, v)| {
            let text = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            (k.clone(), Value::String(escape_glob(&text)))
        })
        .collect();
    faucet_core::util::substitute_context(pattern, &escaped)
}

/// Parse a Redis stream entry ID (`ms-seq`) and return the immediate
/// successor ID, used to advance the `start` argument of the next `XRANGE`
/// call without re-emitting the last entry of the previous page.
fn next_stream_id(id: &str) -> String {
    // Stream IDs are `<ms>-<seq>`. The "next" ID after `a-b` is `a-(b+1)`,
    // wrapping to `(a+1)-0` on `u64::MAX` (which we treat as terminal).
    if let Some((ms, seq)) = id.split_once('-')
        && let (Ok(ms), Ok(seq)) = (ms.parse::<u64>(), seq.parse::<u64>())
    {
        return match seq.checked_add(1) {
            Some(next_seq) => format!("{ms}-{next_seq}"),
            None => format!("{}-0", ms.saturating_add(1)),
        };
    }
    // Fall back to appending `\x00` — XRANGE treats this as "just after".
    // Reachable only if Redis ever returns a malformed ID, which it does not
    // in practice, but we degrade safely.
    format!("{id}\u{0}")
}

#[async_trait]
impl faucet_core::Source for RedisSource {
    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        self.collect(context).await
    }

    /// Stream records page-by-page so the pipeline can write to the sink as
    /// pages arrive instead of buffering the full result set. Each mode maps
    /// [`RedisSourceConfig::batch_size`] onto its native paging primitive
    /// (see the type-level doc on [`RedisSourceConfig::batch_size`]).
    ///
    /// The trait-level `batch_size` argument is ignored in favour of the
    /// config field — the config is the user-facing knob the README
    /// documents, and routing the pipeline-supplied hint through it would
    /// silently override an explicit config value.
    ///
    /// `batch_size = 0` drains the underlying primitive into a single page.
    /// The Redis source has no incremental-replication mode today, so every
    /// emitted page carries `bookmark: None`.
    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;
        let max_records = self.config.max_records;
        let decoding = Decoding::of(&self.config);
        let max_tracked_keys = self.config.max_tracked_keys;

        Box::pin(async_stream::try_stream! {
            let mut conn = self.connection().await?;
            let calls = self.calls.get();

            let mut emitted: usize = 0;

            match &self.config.source_type {
                RedisSourceType::List { key } => {
                    let resolved = if context.is_empty() {
                        key.clone()
                    } else {
                        faucet_core::util::substitute_context(key, context)
                    };
                    let pages = stream_list(&calls, &mut conn, &resolved, batch_size, max_records, decoding);
                    futures::pin_mut!(pages);
                    while let Some(page) = futures::StreamExt::next(&mut pages).await {
                        let page = page?;
                        emitted += page.records.len();
                        yield page;
                    }
                }
                RedisSourceType::Stream { key, group, consumer, .. } => {
                    // Every path uses XRANGE: reading through a consumer group
                    // would move entries into the group's pending list and
                    // withhold them from its other consumers (#789 MSG-18). A
                    // configured group is ignored — warn so the full re-read
                    // every run is not a surprise (F56).
                    if stream_ignores_consumer_group(group.as_deref(), consumer.as_deref()) {
                        tracing::warn!(
                            stream = %key,
                            "Redis Stream source has a consumer group/consumer configured; it is \
                             ignored — the source reads with XRANGE and re-reads the entire \
                             stream every run. Drop group/consumer to silence this warning."
                        );
                    }
                    let resolved = if context.is_empty() {
                        key.clone()
                    } else {
                        faucet_core::util::substitute_context(key, context)
                    };
                    let pages = stream_xrange(&calls, &mut conn, &resolved, batch_size, max_records, decoding);
                    futures::pin_mut!(pages);
                    while let Some(page) = futures::StreamExt::next(&mut pages).await {
                        let page = page?;
                        emitted += page.records.len();
                        yield page;
                    }
                }
                RedisSourceType::Keys { pattern } => {
                    let resolved = if context.is_empty() {
                        pattern.clone()
                    } else {
                        substitute_pattern(pattern, context)
                    };
                    let pages = stream_keys(&calls, &mut conn, &resolved, batch_size, max_records, decoding, max_tracked_keys);
                    futures::pin_mut!(pages);
                    while let Some(page) = futures::StreamExt::next(&mut pages).await {
                        let page = page?;
                        emitted += page.records.len();
                        yield page;
                    }
                }
            }

            tracing::info!(
                records = emitted,
                batch_size,
                "Redis source stream complete",
            );
        })
    }

    fn connector_name(&self) -> &'static str {
        "redis"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(RedisSourceConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        use crate::config::RedisSourceType;
        let base = faucet_core::redact_uri_credentials_identity(&self.config.url);
        match &self.config.source_type {
            RedisSourceType::List { key } => format!("{base}?key={key}"),
            RedisSourceType::Stream { key, .. } => format!("{base}?stream={key}"),
            RedisSourceType::Keys { pattern } => format!("{base}?key={pattern}"),
        }
    }
}

/// Stream a Redis list via `LRANGE start stop`, sliding the window by
/// `batch_size`. With `batch_size == 0`, drains the list in a single
/// `LRANGE 0 -1` round-trip.
///
/// **Consistency caveat (#78 LOW):** index-based `LRANGE` paging is only
/// stable if the list is not mutated mid-scan. A concurrent `LPUSH` / `LPOP`
/// shifts every element's index, so a writer pushing/popping while this drains
/// can make the source skip or duplicate elements across page boundaries. For
/// a queue-style workload where the list is being consumed concurrently,
/// prefer a Redis Stream (`XRANGE`/consumer groups) over a list.
fn stream_list<'a>(
    calls: &'a faucet_core::CallContext,
    conn: &'a mut ConnectionManager,
    key: &'a str,
    batch_size: usize,
    max_records: Option<usize>,
    decoding: Decoding,
) -> impl Stream<Item = Result<StreamPage, FaucetError>> + 'a {
    async_stream::try_stream! {
        if batch_size == 0 {
            let mut values = calls.call_once("lrange", lrange(conn, key, 0, -1)).await?;
            // Elements past the cap are never decoded.
            if let Some(max) = max_records {
                values.truncate(max);
            }
            let records = decode_all(&values, key, decoding)?;
            yield StreamPage { records, bookmark: None };
            return;
        }

        let mut start: isize = 0;
        let mut emitted: usize = 0;
        loop {
            let stop: isize = start + batch_size as isize - 1;
            let mut values = calls.call_once("lrange", lrange(conn, key, start, stop)).await?;
            if values.is_empty() {
                break;
            }
            let returned = values.len();
            // Respect max_records — truncate the final page (before decoding,
            // so an element past the cap cannot fail the read) and stop.
            let mut stop_after_yield = false;
            if let Some(max) = max_records
                && emitted + values.len() >= max
            {
                values.truncate(max - emitted);
                stop_after_yield = true;
            }
            let records = decode_all(&values, key, decoding)?;
            emitted += records.len();
            yield StreamPage { records, bookmark: None };
            if stop_after_yield || returned < batch_size {
                break;
            }
            start += batch_size as isize;
        }
    }
}

/// `LRANGE` as raw bytes, so one binary element cannot fail the whole reply.
async fn lrange(
    conn: &mut ConnectionManager,
    key: &str,
    start: isize,
    stop: isize,
) -> Result<Vec<Vec<u8>>, FaucetError> {
    redis::cmd("LRANGE")
        .arg(key)
        .arg(start)
        .arg(stop)
        .query_async(conn)
        .await
        .map_err(|e| FaucetError::Source(format!("LRANGE failed on '{key}': {e}")))
}

fn decode_all(
    values: &[Vec<u8>],
    key: &str,
    decoding: Decoding,
) -> Result<Vec<Value>, FaucetError> {
    values.iter().map(|v| decoding.value(v, key)).collect()
}

/// Stream a Redis stream via `XRANGE start + COUNT batch_size`, advancing the
/// start ID on each page. With `batch_size == 0`, drains via a single
/// `XRANGE - +` round-trip.
fn stream_xrange<'a>(
    calls: &'a faucet_core::CallContext,
    conn: &'a mut ConnectionManager,
    key: &'a str,
    batch_size: usize,
    max_records: Option<usize>,
    decoding: Decoding,
) -> impl Stream<Item = Result<StreamPage, FaucetError>> + 'a {
    async_stream::try_stream! {
        if batch_size == 0 {
            let reply: redis::Value = calls
                .call_once("xrange", async {
                    redis::cmd("XRANGE")
                        .arg(key)
                        .arg("-")
                        .arg("+")
                        .query_async(&mut *conn)
                        .await
                        .map_err(|e| FaucetError::Source(format!("XRANGE failed on '{key}': {e}")))
                })
                .await?;
            let mut entries = parse_stream_entries(reply, key)?;
            // Entries past the cap are never decoded.
            if let Some(max) = max_records {
                entries.truncate(max);
            }
            let records: Vec<Value> = entries
                .iter()
                .map(|entry| stream_entry_to_json(entry, decoding))
                .collect::<Result<_, _>>()?;
            yield StreamPage { records, bookmark: None };
            return;
        }

        let mut start: String = "-".to_string();
        let mut emitted: usize = 0;
        loop {
            let reply: redis::Value = calls
                .call_once("xrange", async {
                    redis::cmd("XRANGE")
                        .arg(key)
                        .arg(&start)
                        .arg("+")
                        .arg("COUNT")
                        .arg(batch_size)
                        .query_async(&mut *conn)
                        .await
                        .map_err(|e| FaucetError::Source(format!("XRANGE failed on '{key}': {e}")))
                })
                .await?;
            let mut entries = parse_stream_entries(reply, key)?;

            if entries.is_empty() {
                break;
            }

            // Capture the last returned ID before truncating so we can advance
            // the cursor (`next_stream_id`) without re-emitting it.
            let last_id = entries
                .last()
                .expect("non-empty checked above")
                .id
                .clone();
            let returned = entries.len();
            let mut stop_after_yield = false;
            if let Some(max) = max_records
                && emitted + entries.len() >= max
            {
                entries.truncate(max - emitted);
                stop_after_yield = true;
            }
            let records: Vec<Value> = entries
                .iter()
                .map(|entry| stream_entry_to_json(entry, decoding))
                .collect::<Result<_, _>>()?;
            emitted += records.len();
            yield StreamPage { records, bookmark: None };

            if stop_after_yield || returned < batch_size {
                break;
            }
            start = next_stream_id(&last_id);
        }
    }
}

/// Stream keys matching `pattern`. The `SCAN` cursor is iterated server-side
/// (with `COUNT` set to a sensible hint), keys are buffered up to
/// `batch_size`, then `MGET`'d in one round-trip per page. With
/// `batch_size == 0`, drains the entire scan and emits one page after a
/// single `MGET`.
fn stream_keys<'a>(
    calls: &'a faucet_core::CallContext,
    conn: &'a mut ConnectionManager,
    pattern: &'a str,
    batch_size: usize,
    max_records: Option<usize>,
    decoding: Decoding,
    max_tracked_keys: usize,
) -> impl Stream<Item = Result<StreamPage, FaucetError>> + 'a {
    use faucet_core::DEFAULT_BATCH_SIZE;
    async_stream::try_stream! {
        // Drive the SCAN cursor manually (one `SCAN cursor MATCH .. COUNT ..`
        // round-trip at a time) rather than via the buffering `AsyncIter`, so
        // we can MGET + yield a page as soon as `batch_size` keys accumulate
        // instead of materialising the entire matched keyset first (#78 LOW).
        // SCAN COUNT is only a per-round-trip hint; a call may return more or
        // fewer keys than the hint, so we still buffer until a full page.
        let scan_hint = if batch_size == 0 { DEFAULT_BATCH_SIZE } else { batch_size };
        // `batch_size == 0` is the "no batching" sentinel — accumulate the
        // whole scan and emit one page (still one MGET).
        let chunk_size = if batch_size == 0 { usize::MAX } else { batch_size };
        let cap = max_records.unwrap_or(usize::MAX);

        let mut cursor: u64 = 0;
        let mut buffer: Vec<Vec<u8>> = Vec::new();
        let mut emitted: usize = 0;
        // SCAN may return a key more than once; emit each once (#789 MSG-85).
        // A 16-byte fingerprint per key bounds the set however long the names,
        // and `max_tracked_keys` bounds how many it holds.
        let mut seen = SeenKeys::new(max_tracked_keys);
        let mut skipped: usize = 0;

        'scan: loop {
            let (next_cursor, keys): (u64, Vec<Vec<u8>>) = calls
                .call_once("scan", async {
                    redis::cmd("SCAN")
                        .arg(cursor)
                        .arg("MATCH")
                        .arg(pattern)
                        .arg("COUNT")
                        .arg(scan_hint)
                        .query_async(&mut *conn)
                        .await
                        .map_err(|e| {
                            FaucetError::Source(format!("SCAN failed with pattern '{pattern}': {e}"))
                        })
                })
                .await?;
            cursor = next_cursor;
            buffer.extend(keys.into_iter().filter(|k| seen.first_time(k)));

            // Flush as many full pages as the buffer now holds.
            while emitted < cap && buffer.len() >= chunk_size {
                let take = chunk_size.min(cap - emitted);
                let page_keys: Vec<Vec<u8>> = buffer.drain(..take).collect();
                let (records, other) = mget_records(calls, conn, &page_keys, decoding).await?;
                skipped += other;
                emitted += records.len();
                yield StreamPage { records, bookmark: None };
            }

            if cursor == 0 || emitted >= cap {
                break 'scan;
            }
        }

        // Trailing pages (and the single page in the batch_size==0 case). The
        // cap counts records, so a key that was deleted or is not a string
        // frees its slot for the next buffered key.
        while emitted < cap && !buffer.is_empty() {
            let take = chunk_size.min(cap - emitted).min(buffer.len());
            let page_keys: Vec<Vec<u8>> = buffer.drain(..take).collect();
            let (records, other) = mget_records(calls, conn, &page_keys, decoding).await?;
            skipped += other;
            emitted += records.len();
            if !records.is_empty() {
                yield StreamPage { records, bookmark: None };
            }
        }
        if seen.full {
            tracing::warn!(
                pattern,
                max_tracked_keys,
                "Redis Keys source matched more keys than max_tracked_keys; a key SCAN \
                 returned again after that point may have been emitted twice"
            );
        }
        if skipped > 0 {
            tracing::warn!(
                pattern,
                skipped,
                "Redis Keys source skipped matched keys that are not strings (hash, set, list, \
                 zset or stream); narrow the pattern to string keys"
            );
        }
    }
}

/// The key names a `Keys` scan has emitted, at most `limit` of them.
struct SeenKeys {
    set: HashSet<u128>,
    limit: usize,
    /// The limit was reached while new keys were still arriving.
    full: bool,
}

impl SeenKeys {
    fn new(limit: usize) -> Self {
        Self {
            set: HashSet::new(),
            limit,
            full: false,
        }
    }

    /// Whether `key` should be emitted: not one already remembered. Once
    /// `limit` keys are remembered, new ones pass without being recorded.
    fn first_time(&mut self, key: &[u8]) -> bool {
        if self.limit == 0 {
            return true;
        }
        let fp = key_fingerprint(key);
        if self.set.contains(&fp) {
            return false;
        }
        if self.set.len() < self.limit {
            self.set.insert(fp);
        } else {
            self.full = true;
        }
        true
    }
}

/// `MGET` a slice of keys (as raw bytes) and pair them with their values via
/// [`collect_kv_records`]. A key `MGET` returns nil for was either deleted
/// since the `SCAN` or is not a string; the second count is the non-strings,
/// found with one pipelined `TYPE` round trip over the nil keys only (#789
/// MSG-30).
async fn mget_records(
    calls: &faucet_core::CallContext,
    conn: &mut ConnectionManager,
    keys: &[Vec<u8>],
    decoding: Decoding,
) -> Result<(Vec<Value>, usize), FaucetError> {
    let values: Vec<Option<Vec<u8>>> = calls
        .call_once("mget", async {
            redis::cmd("MGET")
                .arg(keys)
                .query_async(&mut *conn)
                .await
                .map_err(|e| FaucetError::Source(format!("MGET failed: {e}")))
        })
        .await?;
    let missing: Vec<&Vec<u8>> = keys
        .iter()
        .zip(&values)
        .filter(|(_, v)| v.is_none())
        .map(|(k, _)| k)
        .collect();
    let mut non_strings = 0;
    if !missing.is_empty() {
        let mut pipe = redis::pipe();
        for k in &missing {
            pipe.cmd("TYPE").arg(*k);
        }
        let types: Vec<String> = calls
            .call_once("type", async {
                pipe.query_async(&mut *conn)
                    .await
                    .map_err(|e| FaucetError::Source(format!("TYPE failed: {e}")))
            })
            .await?;
        non_strings = count_non_strings(&types);
    }
    Ok((collect_kv_records(keys, values, decoding)?, non_strings))
}

/// Keys whose `TYPE` is a non-string data type (`none` = deleted meanwhile).
fn count_non_strings(types: &[String]) -> usize {
    types
        .iter()
        .filter(|t| !matches!(t.as_str(), "none" | "string"))
        .count()
}

/// Pair `keys` with their `MGET`-returned values into `{ "key", "value" }`
/// records. Missing values (deleted between `SCAN` and `MGET`, or not
/// strings) are dropped.
fn collect_kv_records(
    keys: &[Vec<u8>],
    values: Vec<Option<Vec<u8>>>,
    decoding: Decoding,
) -> Result<Vec<Value>, FaucetError> {
    let mut out = Vec::new();
    for (key, value) in keys.iter().zip(values) {
        if let Some(v) = value {
            let name = decoding.key_name(key)?;
            let label = String::from_utf8_lossy(key);
            let mut record = json!({ "key": name, "value": decoding.value(&v, &label)? });
            // A base64 rendering is marked, so it cannot be mistaken for (and
            // collide with) a literal key or value of the same text.
            if decoding.is_base64(key) {
                record["key_encoding"] = json!("base64");
            }
            if decoding.is_base64(&v) {
                record["value_encoding"] = json!("base64");
            }
            out.push(record);
        }
    }
    Ok(out)
}

/// A collision-resistant 128-bit fingerprint of a key name for the `SCAN`
/// de-duplication set.
fn key_fingerprint(key: &[u8]) -> u128 {
    use std::hash::{Hash, Hasher};
    let mut a = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut a);
    let mut b = std::collections::hash_map::DefaultHasher::new();
    0xa5u8.hash(&mut b);
    key.hash(&mut b);
    (u128::from(a.finish()) << 64) | u128::from(b.finish())
}

/// `true` when a Redis Stream source has a consumer group/consumer configured
/// but is driven through the streaming (`stream_pages`) path, which uses
/// `XRANGE` and ignores the group — re-reading the whole stream every run. Pure
/// predicate so the load-time warning's condition is unit-testable (F56).
fn stream_ignores_consumer_group(group: Option<&str>, consumer: Option<&str>) -> bool {
    group.is_some() || consumer.is_some()
}

#[cfg(test)]
mod tests {
    #[test]
    fn seen_keys_dedups_up_to_its_limit_then_passes_new_keys() {
        let mut seen = super::SeenKeys::new(2);
        assert!(seen.first_time(b"a"));
        assert!(!seen.first_time(b"a"));
        assert!(seen.first_time(b"b"));
        assert!(!seen.full);
        assert!(seen.first_time(b"c"));
        assert!(seen.full);
        // Not remembered, so a repeat passes again; remembered keys still dedup.
        assert!(seen.first_time(b"c"));
        assert!(!seen.first_time(b"b"));
        assert_eq!(seen.set.len(), 2);

        let mut off = super::SeenKeys::new(0);
        assert!(off.first_time(b"a"));
        assert!(off.first_time(b"a"));
        assert!(off.set.is_empty() && !off.full);
    }

    /// The value-fidelity corpus (#885): every record, serialized the way a
    /// producer sends it, decodes back unchanged.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes = serde_json::to_vec(record).unwrap();
            landed.push(
                Decoding {
                    parse_json: RedisJsonParsing::All,
                    binary: RedisBinary::Base64,
                }
                .value(&bytes, "k")
                .unwrap(),
            );
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn raw_text_and_field_values_cover_every_reply_shape() {
        assert_eq!(
            raw_text(&redis::Value::BulkString(b"a".to_vec())).as_deref(),
            Some("a")
        );
        assert_eq!(
            raw_text(&redis::Value::SimpleString("b".into())).as_deref(),
            Some("b")
        );
        assert_eq!(
            raw_text(&redis::Value::VerbatimString {
                format: redis::VerbatimFormat::Text,
                text: "c".into()
            })
            .as_deref(),
            Some("c")
        );
        assert_eq!(raw_text(&redis::Value::Int(1)), None);

        let dec = Decoding {
            parse_json: RedisJsonParsing::All,
            binary: RedisBinary::Base64,
        };
        let v = |r: redis::Value| field_value_to_json("f", &r, dec).unwrap();
        assert_eq!(
            v(redis::Value::BulkString(b"{\"x\":1}".to_vec())),
            json!({"x": 1})
        );
        assert_eq!(v(redis::Value::SimpleString("t".into())), json!("t"));
        assert_eq!(v(redis::Value::Int(7)), json!(7));
        assert_eq!(v(redis::Value::Double(1.5)), json!(1.5));
        assert_eq!(v(redis::Value::Boolean(true)), json!(true));
        assert_eq!(v(redis::Value::Nil), Value::Null);
        assert!(v(redis::Value::Okay).is_string());
    }

    #[test]
    fn keeps_its_auto_traits() {
        fn assert<T: Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        assert::<super::RedisSource>();
    }

    use super::*;
    use crate::config::RedisSourceConfig;

    fn cfg() -> RedisSourceConfig {
        RedisSourceConfig::new(
            "redis://localhost",
            RedisSourceType::List { key: "k".into() },
        )
    }

    #[test]
    fn values_parse_as_json_only_as_configured() {
        let mut c = cfg();
        assert_eq!(c.parse_json, RedisJsonParsing::All);
        assert_eq!(Decoding::of(&c).value(b"42", "k").unwrap(), json!(42));
        c.parse_json = RedisJsonParsing::Containers;
        let d = Decoding::of(&c);
        assert_eq!(d.value(b"1.10", "k").unwrap(), json!("1.10"));
        assert_eq!(d.value(b"true", "k").unwrap(), json!("true"));
        assert_eq!(
            d.value(b"123456789012345678901234", "k").unwrap(),
            json!("123456789012345678901234")
        );
        assert_eq!(d.value(b" {\"a\":1}", "k").unwrap(), json!({"a": 1}));
        assert_eq!(d.value(b"[1,2]", "k").unwrap(), json!([1, 2]));
        assert_eq!(d.value(b"{oops", "k").unwrap(), json!("{oops"));
        c.parse_json = RedisJsonParsing::All;
        assert_eq!(Decoding::of(&c).value(b"true", "k").unwrap(), json!(true));
        c.parse_json = RedisJsonParsing::None;
        assert_eq!(Decoding::of(&c).value(b"[1]", "k").unwrap(), json!("[1]"));
    }

    #[test]
    fn binary_values_follow_the_binary_policy() {
        let bytes = [0xff_u8, 0x00, b'a'];
        let mut c = cfg();
        assert_eq!(Decoding::of(&c).value(&bytes, "k").unwrap(), json!("/wBh"));
        c.binary = RedisBinary::Lossy;
        assert_eq!(
            Decoding::of(&c).value(&bytes, "k").unwrap(),
            json!("\u{fffd}\u{0}a")
        );
        c.binary = RedisBinary::Error;
        let err = Decoding::of(&c).value(&bytes, "bin:1").unwrap_err();
        assert!(err.to_string().contains("bin:1"), "{err}");
        assert_eq!(Decoding::of(&c).value(b"ok", "k").unwrap(), json!("ok"));
    }

    #[test]
    fn keys_pattern_substitution_escapes_glob_metacharacters() {
        let ctx: std::collections::HashMap<String, Value> = [
            ("p.id".to_string(), json!("a*b?[c]\\^")),
            ("n".to_string(), json!(7)),
        ]
        .into();
        assert_eq!(
            substitute_pattern("user:{p.id}:{n}:*", &ctx),
            "user:a\\*b\\?\\[c\\]\\\\\\^:7:*"
        );
    }

    #[test]
    fn only_non_string_types_count_as_skipped() {
        let types: Vec<String> = ["string", "none", "hash", "zset"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(count_non_strings(&types), 2);
    }

    #[test]
    fn binary_key_names_follow_the_binary_policy() {
        let key = vec![0xff_u8, b'k'];
        let mut config = cfg();
        let out = collect_kv_records(
            std::slice::from_ref(&key),
            vec![Some(b"1".to_vec())],
            Decoding::of(&config),
        )
        .unwrap();
        assert_eq!(
            out,
            vec![json!({"key": "/2s=", "value": 1, "key_encoding": "base64"})]
        );
        config.binary = RedisBinary::Lossy;
        let out = collect_kv_records(
            std::slice::from_ref(&key),
            vec![Some(b"1".to_vec())],
            Decoding::of(&config),
        )
        .unwrap();
        assert_eq!(out[0]["key"], json!("\u{fffd}k"));
        config.binary = RedisBinary::Error;
        let err = collect_kv_records(&[key], vec![Some(b"1".to_vec())], Decoding::of(&config))
            .unwrap_err();
        assert!(err.to_string().contains("not valid UTF-8"), "{err}");
        assert_ne!(key_fingerprint(b"a"), key_fingerprint(b"b"));
        assert_eq!(key_fingerprint(b"a"), key_fingerprint(b"a"));
    }

    #[test]
    fn kv_records_drop_missing_values() {
        let keys = vec![b"a".to_vec(), b"b".to_vec()];
        let out = collect_kv_records(
            &keys,
            vec![Some(b"{\"x\":1}".to_vec()), None],
            Decoding::of(&cfg()),
        )
        .unwrap();
        assert_eq!(out, vec![json!({"key": "a", "value": {"x": 1}})]);
    }

    #[test]
    fn stream_ignores_consumer_group_flags_configured_group() {
        // F56: a configured group/consumer on the streaming path is ignored.
        assert!(stream_ignores_consumer_group(Some("g"), Some("c")));
        assert!(stream_ignores_consumer_group(Some("g"), None));
        assert!(stream_ignores_consumer_group(None, Some("c")));
        // No group/consumer → plain XRANGE drain, no warning.
        assert!(!stream_ignores_consumer_group(None, None));
    }

    #[test]
    fn creates_source() {
        let config = RedisSourceConfig::new(
            "redis://localhost",
            RedisSourceType::List { key: "test".into() },
        );
        let _source = RedisSource::new(config).unwrap();
    }

    #[test]
    fn dataset_uri_list_source() {
        use faucet_core::Source;
        let source = RedisSource::new(RedisSourceConfig::new(
            "redis://u:p@localhost:6379/0",
            RedisSourceType::List {
                key: "my-list".into(),
            },
        ))
        .unwrap();
        assert_eq!(source.dataset_uri(), "redis://localhost:6379/0?key=my-list");
    }

    #[test]
    fn dataset_uri_stream_source() {
        use faucet_core::Source;
        let config = RedisSourceConfig::new(
            "redis://localhost",
            RedisSourceType::Stream {
                key: "events".into(),
                group: None,
                consumer: None,
                count: None,
            },
        );
        let source = RedisSource::new(config).unwrap();
        assert_eq!(source.dataset_uri(), "redis://localhost?stream=events");
    }

    #[test]
    fn dataset_uri_keys_source() {
        use faucet_core::Source;
        let source = RedisSource::new(RedisSourceConfig::new(
            "redis://u:p@localhost:6379/0",
            RedisSourceType::Keys {
                pattern: "user:*".into(),
            },
        ))
        .unwrap();
        assert_eq!(
            source.dataset_uri(),
            "redis://localhost:6379/0?key=user:*",
            "keys variant renders the glob pattern as the key, with credentials redacted"
        );
    }

    #[test]
    fn config_schema_describes_redis_source_config() {
        use faucet_core::Source;
        let source = RedisSource::new(RedisSourceConfig::new(
            "redis://localhost",
            RedisSourceType::List { key: "k".into() },
        ))
        .unwrap();
        let schema = source.config_schema();
        // The schema must expose the user-facing config fields.
        let props = &schema["properties"];
        assert!(props.get("url").is_some(), "schema exposes 'url'");
        assert!(
            props.get("source_type").is_some(),
            "schema exposes 'source_type'"
        );
        assert!(
            props.get("batch_size").is_some(),
            "schema exposes 'batch_size'"
        );
    }

    #[test]
    fn new_rejects_out_of_range_batch_size() {
        let mut config = RedisSourceConfig::new(
            "redis://localhost",
            RedisSourceType::List { key: "test".into() },
        );
        config.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        match RedisSource::new(config) {
            Err(FaucetError::Config(m)) => assert!(m.contains("batch_size"), "got: {m}"),
            other => panic!(
                "expected a batch_size Config error, got {:?}",
                other.is_ok()
            ),
        }
    }

    #[test]
    fn next_stream_id_increments_sequence() {
        assert_eq!(next_stream_id("1234-0"), "1234-1");
        assert_eq!(next_stream_id("1234-99"), "1234-100");
    }

    #[test]
    fn next_stream_id_wraps_seq_overflow() {
        let id = format!("5-{}", u64::MAX);
        assert_eq!(next_stream_id(&id), "6-0");
    }

    #[test]
    fn next_stream_id_falls_back_on_malformed_id() {
        // Not a real Redis ID — fallback path appends NUL.
        let next = next_stream_id("not-a-real-id");
        assert!(next.starts_with("not-a-real-id"));
        assert!(next.ends_with('\u{0}'));
    }

    #[test]
    fn field_pairs_reject_malformed_replies_and_accept_both_shapes() {
        use redis::Value as V;
        let b = |s: &str| V::BulkString(s.as_bytes().to_vec());
        assert!(field_pairs(&V::Nil, "k").unwrap().is_empty());
        let odd = field_pairs(&V::Array(vec![b("a")]), "k").unwrap_err();
        assert!(
            odd.to_string().contains("odd number of field items"),
            "{odd}"
        );
        let bad_name = field_pairs(&V::Array(vec![V::Int(1), b("v")]), "k").unwrap_err();
        assert!(
            bad_name.to_string().contains("field name is not a string"),
            "{bad_name}"
        );
        let pairs = field_pairs(&V::Map(vec![(b("a"), b("1"))]), "k").unwrap();
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "a");
        assert!(field_pairs(&V::Map(vec![(V::Int(1), b("1"))]), "k").is_err());
        let not_list = field_pairs(&V::Int(1), "k").unwrap_err();
        assert!(
            not_list.to_string().contains("fields are not a list"),
            "{not_list}"
        );
    }

    #[test]
    fn stream_entry_to_json_extracts_id_and_fields() {
        let entry = RawEntry {
            id: "100-0".into(),
            fields: vec![
                (
                    "field1".into(),
                    redis::Value::BulkString(b"value1".to_vec()),
                ),
                ("field2".into(), redis::Value::Int(42)),
            ],
        };
        let json = stream_entry_to_json(&entry, Decoding::of(&cfg())).unwrap();
        assert_eq!(json["id"], "100-0");
        assert_eq!(json["fields"]["field1"], "value1");
        assert_eq!(json["fields"]["field2"], 42);
    }

    fn bulk(s: &str) -> redis::Value {
        redis::Value::BulkString(s.as_bytes().to_vec())
    }

    /// R339: a repeated field name keeps every value, in arrival order; a
    /// field holding a JSON array is still one value.
    #[test]
    fn a_repeated_stream_field_becomes_an_array_of_its_values() {
        let mut config = cfg();
        config.parse_json = RedisJsonParsing::Containers;
        let entry = RawEntry {
            id: "1-0".into(),
            fields: vec![
                ("a".into(), bulk("1")),
                ("b".into(), bulk("[1,2]")),
                ("a".into(), bulk("2")),
                ("a".into(), bulk("3")),
            ],
        };
        let json = stream_entry_to_json(&entry, Decoding::of(&config)).unwrap();
        assert_eq!(json["fields"]["a"], json!(["1", "2", "3"]));
        assert_eq!(json["fields"]["b"], json!([1, 2]));
    }

    #[test]
    fn the_raw_reply_parses_in_resp2_and_resp3_shapes() {
        let resp2 = redis::Value::Array(vec![redis::Value::Array(vec![
            bulk("1-0"),
            redis::Value::Array(vec![bulk("a"), bulk("1"), bulk("a"), bulk("2")]),
        ])]);
        let e = parse_stream_entries(resp2, "s").unwrap();
        assert_eq!(e.len(), 1);
        assert_eq!(e[0].id, "1-0");
        assert_eq!(e[0].fields.len(), 2);
        // RESP3 map for the field list (pairs keep duplicates)...
        let fields_map = redis::Value::Map(vec![(bulk("a"), bulk("1")), (bulk("a"), bulk("2"))]);
        let resp3 = redis::Value::Array(vec![redis::Value::Array(vec![bulk("2-0"), fields_map])]);
        assert_eq!(parse_stream_entries(resp3, "s").unwrap()[0].fields.len(), 2);
        // ...and for the whole reply.
        let whole = redis::Value::Map(vec![(
            bulk("3-0"),
            redis::Value::Array(vec![bulk("x"), bulk("y")]),
        )]);
        assert_eq!(parse_stream_entries(whole, "s").unwrap()[0].id, "3-0");
        assert!(
            parse_stream_entries(redis::Value::Nil, "s")
                .unwrap()
                .is_empty()
        );
        for bad in [
            redis::Value::Int(1),
            redis::Value::Array(vec![redis::Value::Int(1)]),
            redis::Value::Array(vec![redis::Value::Array(vec![
                bulk("1-0"),
                redis::Value::Array(vec![bulk("odd")]),
            ])]),
        ] {
            let e = parse_stream_entries(bad, "s").unwrap_err().to_string();
            assert!(e.contains("malformed reply"), "{e}");
        }
    }

    /// R340: a base64 key or value is marked; a literal one of the same text
    /// is not.
    #[test]
    fn base64_keys_and_values_are_marked() {
        let cfg = cfg();
        let out = collect_kv_records(
            &[vec![0xff_u8, b'k'], b"/2s=".to_vec()],
            vec![Some(vec![0xfe_u8]), Some(b"v".to_vec())],
            Decoding::of(&cfg),
        )
        .unwrap();
        assert_eq!(out[0]["key"], out[1]["key"], "the texts collide");
        assert_eq!(out[0]["key_encoding"], "base64");
        assert_eq!(out[0]["value_encoding"], "base64");
        assert!(out[1].get("key_encoding").is_none());
        assert!(out[1].get("value_encoding").is_none());
    }
}
