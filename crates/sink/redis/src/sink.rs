//! Redis sink executor.
//!
//! Built on the core sink driver (RFC 0014): `RedisDriver` implements
//! `SinkDriver` (one write primitive for the plain, reported and per-row
//! paths) and `CommitTokenDriver` (the exactly-once script and the watermark
//! read); `DriverSink` derives the capabilities from them.

use crate::config::{RedisSinkConfig, RedisSinkType};
use async_trait::async_trait;
use faucet_core::driver::{CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::{CallSlot, FaucetError, WriteReport};
use redis::aio::ConnectionManager;
use serde_json::Value;

/// A configured Redis sink that writes records to Redis data structures.
///
/// The connection is established once during construction and reused across
/// all `write_batch()` calls.
pub struct RedisSink {
    inner: std::panic::AssertUnwindSafe<DriverSink<RedisDriver>>,
}

/// The Redis I/O primitives the sink runs on.
pub(crate) struct RedisDriver {
    config: RedisSinkConfig,
    /// Reconnects after the server connection drops (a failover), where a
    /// bare multiplexed connection failed every later command (#789 MSG-78).
    conn: ConnectionManager,
}

/// The exactly-once write: every data command and the watermark in one Lua
/// script, which refuses before writing anything when a target key holds
/// another Redis type. `MULTI`/`EXEC` applied the watermark even when a data
/// command failed at `EXEC` time (`WRONGTYPE`), so the next run skipped the
/// page and its records were lost (#789 MSG-19).
///
/// `KEYS[1]` is the watermark key, `KEYS[2..]` the data keys; `ARGV[1]` the
/// type every data key must have (`""` to skip the check), `ARGV[2]` the
/// token, then each command as its argument count followed by its arguments.
const IDEMPOTENT_SCRIPT: &str = r#"
local want = ARGV[1]
if want ~= '' then
  for i = 2, #KEYS do
    local t = redis.call('TYPE', KEYS[i])['ok']
    if t ~= 'none' and t ~= want then
      return redis.error_reply('WRONGTYPE ' .. KEYS[i] .. ' holds a ' .. t .. ', not a ' .. want)
    end
  end
end
local i = 3
while i <= #ARGV do
  local n = tonumber(ARGV[i])
  redis.call(unpack(ARGV, i + 1, i + n))
  i = i + n + 1
end
redis.call('SET', KEYS[1], ARGV[2])
return 1
"#;

/// The most records one exactly-once page may carry: the page runs as one
/// script, which blocks the server for its whole duration.
pub(crate) const MAX_IDEMPOTENT_RECORDS: usize = 10_000;

/// The most arguments one command may have inside the exactly-once script
/// (Lua's `unpack` is bounded by its stack, about 8000 values).
const MAX_SCRIPT_COMMAND_ARGS: usize = 7_000;

/// Refuse an exactly-once page the script could not apply as one unit,
/// before anything is sent.
fn check_idempotent_page(commands: &[Vec<String>]) -> Result<(), FaucetError> {
    if commands.len() > MAX_IDEMPOTENT_RECORDS {
        return Err(FaucetError::Sink(format!(
            "Redis exactly-once page of {} records exceeds {MAX_IDEMPOTENT_RECORDS}: the page \
             runs as one script that blocks the server; lower the source's batch_size",
            commands.len()
        )));
    }
    if let Some(c) = commands.iter().find(|c| c.len() > MAX_SCRIPT_COMMAND_ARGS) {
        return Err(FaucetError::Sink(format!(
            "Redis exactly-once write: a record expands to a command of {} arguments, more \
             than the {MAX_SCRIPT_COMMAND_ARGS} the script can apply atomically",
            c.len()
        )));
    }
    Ok(())
}

impl RedisSink {
    /// Create a new Redis sink from the given configuration.
    ///
    /// This opens the connection to Redis immediately.
    pub async fn new(config: RedisSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_redis::build_client(&config.url, &config.tls)?;
        let manager = faucet_common_redis::manager_config(config.request_timeout_secs);
        let conn = ConnectionManager::new_with_config(client, manager)
            .await
            .map_err(|e| FaucetError::Sink(format!("Redis connection failed: {e}")))?;

        Ok(Self {
            inner: std::panic::AssertUnwindSafe(DriverSink::new(RedisDriver { config, conn })),
        })
    }
}

#[async_trait]
impl faucet_core::Sink for RedisSink {
    faucet_core::forward_sink!(inner);
}

impl RedisDriver {
    fn command(&self, record: &Value) -> Result<Vec<String>, FaucetError> {
        record_command_args_with(&self.config, record)
    }

    /// Pipeline `commands` in `batch_size` chunks.
    async fn run_commands(
        &self,
        calls: &CallSlot,
        commands: &[Vec<String>],
    ) -> Result<(), FaucetError> {
        let mut conn = self.conn.clone();
        let chunk = if self.config.batch_size == 0 {
            commands.len().max(1)
        } else {
            self.config.batch_size
        };
        for group in commands.chunks(chunk) {
            let mut pipe = redis::pipe();
            for args in group {
                let mut cmd = redis::Cmd::new();
                for a in args {
                    cmd.arg(a);
                }
                pipe.add_command(cmd);
            }
            calls
                .call_once("pipeline", async {
                    pipe.query_async::<()>(&mut conn)
                        .await
                        .map_err(|e| write_failure("Redis pipeline execution failed", e))
                })
                .await?;
        }
        Ok(())
    }

    /// Pipeline `commands` in `batch_size` chunks, reporting each command's
    /// error. A chunk whose call fails leaves its outcome unknown, so it and
    /// every later command fail; when that is the first chunk nothing was
    /// applied and the call's error is returned.
    async fn run_commands_partial(
        &self,
        calls: &CallSlot,
        commands: &[Vec<String>],
    ) -> Result<Vec<Option<FaucetError>>, FaucetError> {
        let mut conn = self.conn.clone();
        let chunk = if self.config.batch_size == 0 {
            commands.len().max(1)
        } else {
            self.config.batch_size
        };
        let mut out: Vec<Option<FaucetError>> = Vec::with_capacity(commands.len());
        for (n, group) in commands.chunks(chunk).enumerate() {
            let mut pipe = redis::pipe();
            pipe.ignore_errors();
            for args in group {
                let mut cmd = redis::Cmd::new();
                for a in args {
                    cmd.arg(a);
                }
                pipe.add_command(cmd);
            }
            let results = calls
                .call_once("pipeline", async {
                    pipe.query_async::<Vec<redis::RedisResult<redis::Value>>>(&mut conn)
                        .await
                        .map_err(|e| write_failure("Redis pipeline execution failed", e))
                })
                .await;
            match results {
                Ok(results) => out.extend(results.into_iter().map(|r| {
                    r.err()
                        .map(|e| FaucetError::Sink(format!("Redis command failed: {e}")))
                })),
                Err(e) if n == 0 => return Err(e),
                // A lost answer after the commands were sent: the page fails
                // whole and typed, so nothing is dead-lettered or resent here.
                // Earlier chunks' confirmed commands are not kept as per-row
                // outcomes: the pipeline dead-letters per-row errors of any
                // type, which would put commands of unknown fate in the DLQ.
                Err(e @ FaucetError::OutcomeUnknown { .. }) => return Err(e),
                Err(e) => {
                    fail_from_chunk(&mut out, n, chunk, commands.len(), &e.to_string());
                    return Ok(out);
                }
            }
        }
        Ok(out)
    }
}

/// A failed write: a response timeout or a lost connection after the commands
/// were sent may have been applied, so it is an unknown outcome (never
/// dead-lettered, never resent by this layer); any other error is a refusal.
fn write_failure(what: &str, e: redis::RedisError) -> FaucetError {
    if e.is_timeout() || e.is_connection_dropped() {
        FaucetError::OutcomeUnknown {
            operation: "redis write".into(),
            message: format!("{what}: {e}"),
        }
    } else {
        FaucetError::Sink(format!("{what}: {e}"))
    }
}

/// Outcomes for a pipeline that failed at chunk `n`: the failed chunk's commands
/// may have been applied (the answer was lost), the later chunks were never
/// sent. `out` already holds the earlier chunks' per-command results. Pure.
fn fail_from_chunk(
    out: &mut Vec<Option<FaucetError>>,
    n: usize,
    chunk: usize,
    total: usize,
    msg: &str,
) {
    let failed_chunk_end = ((n + 1) * chunk).min(total);
    out.resize_with(failed_chunk_end, || {
        Some(FaucetError::Sink(format!(
            "{msg} (the command may have been applied)"
        )))
    });
    out.resize_with(total, || {
        Some(FaucetError::Sink(
            "not sent: an earlier pipeline chunk failed".to_string(),
        ))
    });
}

#[async_trait]
impl SinkDriver for RedisDriver {
    fn connector_name(&self) -> &'static str {
        "redis"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(RedisSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        use crate::config::RedisSinkType;
        let key = match &self.config.sink_type {
            RedisSinkType::List { key } | RedisSinkType::Stream { key } => format!("?key={key}"),
            RedisSinkType::KeyValue { key_field } => format!("?key_field={key_field}"),
        };
        format!(
            "{}{}",
            faucet_core::redact_uri_credentials(&self.config.url),
            key
        )
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// Non-mutating preflight probe: issue a Redis `PING` over the shared
    /// reconnecting connection (probe name `"ping"`).
    async fn check(
        &self,
        _calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        // The connection manager is cheaply cloneable; clone to satisfy &self.
        let mut conn = self.conn.clone();
        let started = std::time::Instant::now();
        let hint = "check the Redis url / that the server is reachable and accepting connections";

        let probe = match tokio::time::timeout(
            ctx.timeout,
            redis::cmd("PING").query_async::<String>(&mut conn),
        )
        .await
        {
            Ok(Ok(_)) => Probe::pass("ping", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint("ping", started.elapsed(), e.to_string(), hint),
            Err(_) => Probe::fail_hint("ping", started.elapsed(), "timed out", hint),
        };
        Ok(CheckReport::single(probe))
    }

    /// The whole-page paths build every command before sending any, so a bad
    /// record fails the batch without having written the rows before it. The
    /// per-row path fails only the rows whose command cannot be built (a
    /// `KeyValue` record with a missing, null, object or array key) and
    /// writes the rest (#789 MSG-20).
    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        if records.is_empty() {
            return Ok(PageWrite::accepted(0));
        }
        if policy == RowPolicy::WholePage {
            let commands = records
                .iter()
                .map(|r| self.command(r))
                .collect::<Result<Vec<_>, _>>()?;
            self.run_commands(calls, &commands).await?;
            tracing::debug!(records = records.len(), "Redis batch written");
            return Ok(PageWrite::accepted(records.len()));
        }
        let mut failed = Vec::new();
        let mut positions = Vec::with_capacity(records.len());
        let mut commands = Vec::with_capacity(records.len());
        for (i, r) in records.iter().enumerate() {
            match self.command(r) {
                Ok(c) => {
                    positions.push(i);
                    commands.push(c);
                }
                Err(e) => failed.push((i, e)),
            }
        }
        let mut written = 0;
        if !commands.is_empty() {
            let errors = self.run_commands_partial(calls, &commands).await?;
            for (pos, e) in positions.into_iter().zip(errors) {
                match e {
                    None => written += 1,
                    Some(e) => failed.push((pos, e)),
                }
            }
        }
        failed.sort_by_key(|(i, _)| *i);
        Ok(PageWrite::accepted(written).with_failures(failed))
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }
}

#[async_trait]
impl CommitTokenDriver for RedisDriver {
    /// Write `records` AND durably record `token` for `scope` in one atomic
    /// Lua script.
    ///
    /// Every record's command for the configured [`RedisSinkType`] plus a
    /// final `SET _faucet_commit_token:{scope} {token}`, after a type check
    /// that refuses before anything is written. A crash between "sink wrote"
    /// and "state persisted" is resolved on resume by `last_committed_token`.
    ///
    /// **`batch_size` re-chunking does NOT apply on this path.** Splitting the
    /// page across several scripts would break atomicity, so the entire page
    /// is one script regardless of `batch_size`.
    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<WriteReport, FaucetError> {
        let mut conn = self.conn.clone();
        let commands = records
            .iter()
            .map(|r| self.command(r))
            .collect::<Result<Vec<_>, _>>()?;
        check_idempotent_page(&commands)?;
        let lua = redis::Script::new(IDEMPOTENT_SCRIPT);
        let mut script = lua.prepare_invoke();
        script.key(commit_token_key(&self.token_key(scope)));
        for key in data_keys(&commands) {
            script.key(key);
        }
        script.arg(expected_type(&self.config.sink_type)).arg(token);
        for args in &commands {
            script.arg(args.len());
            for a in args {
                script.arg(a);
            }
        }
        calls
            .call_once("script", async {
                script.invoke_async::<i64>(&mut conn).await.map_err(|e| {
                    write_failure(
                        "Redis exactly-once write failed (the watermark was not advanced; \
                         commands before the failure may have been applied and are re-sent \
                         on retry)",
                        e,
                    )
                })
            })
            .await?;

        tracing::debug!(
            records = records.len(),
            scope,
            "Redis atomic batch + commit token written"
        );
        Ok(WriteReport::accepted(records.len()))
    }

    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token(calls, &commit_token_key(&self.token_key(scope)))
            .await
    }

    /// The destination qualifies the watermark key (R321).
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token(calls, &commit_token_key(scope)).await
    }

    /// Advance-only: one short script that sets the key when it is absent or
    /// holds a lower token (tokens are fixed width, so text order is sequence
    /// order).
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        const ADOPT: &str = "local c = redis.call('GET', KEYS[1]) \
             if (not c) or c < ARGV[1] then redis.call('SET', KEYS[1], ARGV[1]) end \
             return 1";
        let mut conn = self.conn.clone();
        let key = commit_token_key(&self.token_key(scope));
        calls
            .call_once("script", async {
                redis::Script::new(ADOPT)
                    .key(key)
                    .arg(legacy_token)
                    .invoke_async::<i64>(&mut conn)
                    .await
                    .map(|_| ())
                    .map_err(|e| FaucetError::Sink(format!("Redis commit-token adopt failed: {e}")))
            })
            .await
    }
}

impl RedisDriver {
    /// The watermark key suffix for `scope` on this destination (R321).
    fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    /// Read the opaque token stored at the Redis key `key`. The token may carry
    /// an embedded resume bookmark after a '#'; it is never parsed here.
    async fn read_token(&self, calls: &CallSlot, key: &str) -> Result<Option<String>, FaucetError> {
        let mut conn = self.conn.clone();
        calls
            .call_once("get", async {
                redis::cmd("GET")
                    .arg(key)
                    .query_async::<Option<String>>(&mut conn)
                    .await
                    .map_err(|e| FaucetError::Sink(format!("Redis commit-token read failed: {e}")))
            })
            .await
    }
}

/// The Redis key holding the last committed watermark for a pipeline `scope`
/// (the per-row state key, e.g. `"{name}::{row_id}"`).
///
/// Mirrors the SQL sinks' `_faucet_commit_token` watermark table: one plain
/// string key per scope, namespaced under the same `_faucet_commit_token`
/// prefix.
fn commit_token_key(scope: &str) -> String {
    format!("{}:{scope}", faucet_core::idempotency::COMMIT_TOKEN_TABLE)
}

/// The Redis type every data key of a page must hold for the exactly-once
/// script (`""` = no check: `SET` replaces a key of any type).
fn expected_type(sink_type: &RedisSinkType) -> &'static str {
    match sink_type {
        RedisSinkType::List { .. } => "list",
        RedisSinkType::Stream { .. } => "stream",
        RedisSinkType::KeyValue { .. } => "",
    }
}

/// The distinct keys a set of commands writes (argument 1 of each).
fn data_keys(commands: &[Vec<String>]) -> Vec<&str> {
    let mut seen = std::collections::HashSet::new();
    commands
        .iter()
        .filter_map(|c| c.get(1).map(String::as_str))
        .filter(|k| seen.insert(*k))
        .collect()
}

/// [`record_command_args`] plus the config's write options (`SET … EX`,
/// `XADD … MAXLEN ~`).
fn record_command_args_with(
    config: &RedisSinkConfig,
    record: &Value,
) -> Result<Vec<String>, FaucetError> {
    let mut args = record_command_args(&config.sink_type, record)?;
    if let (RedisSinkType::KeyValue { .. }, Some(ttl)) = (&config.sink_type, config.ttl_secs) {
        args.push("EX".into());
        args.push(ttl.to_string());
    }
    if let (RedisSinkType::Stream { .. }, Some(max)) = (&config.sink_type, config.stream_max_len) {
        args.splice(
            2..2,
            ["MAXLEN".to_string(), "~".to_string(), max.to_string()],
        );
    }
    Ok(args)
}

/// Render the full Redis command (name first, then arguments) that writes one
/// record under the given sink mode. Pure — shared by every write path so
/// `write_batch` and `write_batch_idempotent` build identical commands.
fn record_command_args(
    sink_type: &RedisSinkType,
    record: &Value,
) -> Result<Vec<String>, FaucetError> {
    match sink_type {
        RedisSinkType::List { key } => {
            let serialized = serde_json::to_string(record)
                .map_err(|e| FaucetError::Sink(format!("JSON serialization failed: {e}")))?;
            Ok(vec!["RPUSH".into(), key.clone(), serialized])
        }
        RedisSinkType::Stream { key } => {
            let fields = flatten_record_to_fields(record);
            let mut args = vec!["XADD".into(), key.clone(), "*".into()];
            if fields.is_empty() {
                // XADD requires at least one field.
                let serialized = serde_json::to_string(record)
                    .map_err(|e| FaucetError::Sink(format!("JSON serialization failed: {e}")))?;
                args.push("_data".into());
                args.push(serialized);
            } else {
                for (field_name, field_value) in fields {
                    args.push(field_name);
                    args.push(field_value);
                }
            }
            Ok(args)
        }
        RedisSinkType::KeyValue { key_field } => {
            // A null, object or array key would collapse onto one rendered key
            // (`"null"`), silently overwriting records (#789 MSG-20).
            let key = match record.get(key_field) {
                None => {
                    return Err(FaucetError::Sink(format!(
                        "record missing key field '{key_field}'"
                    )));
                }
                Some(Value::String(s)) => s.clone(),
                Some(v @ (Value::Number(_) | Value::Bool(_))) => v.to_string(),
                Some(other) => {
                    return Err(FaucetError::Sink(format!(
                        "key field '{key_field}' is {}, not a string, number or boolean",
                        match other {
                            Value::Null => "null",
                            Value::Array(_) => "an array",
                            _ => "an object",
                        }
                    )));
                }
            };
            if key.starts_with(&commit_token_key("")) {
                return Err(FaucetError::Sink(format!(
                    "key field '{key_field}' names a key under the reserved \
                     `{}` prefix, where exactly-once watermarks live",
                    commit_token_key("")
                )));
            }
            let serialized = serde_json::to_string(record)
                .map_err(|e| FaucetError::Sink(format!("JSON serialization failed: {e}")))?;
            Ok(vec!["SET".into(), key, serialized])
        }
    }
}

/// Flatten a JSON record's top-level fields into string key-value pairs
/// suitable for Redis stream entries.
fn flatten_record_to_fields(record: &Value) -> Vec<(String, String)> {
    match record.as_object() {
        Some(map) => map
            .iter()
            .map(|(k, v)| {
                let val = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                (k.clone(), val)
            })
            .collect(),
        None => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    /// The value-fidelity corpus (#885): every record this sink encodes reads
    /// back unchanged.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes: Vec<u8> =
                record_command_args(&RedisSinkType::List { key: "k".into() }, record).unwrap()[2]
                    .clone()
                    .into_bytes();
            landed.push(faucet_core::fidelity::from_slice(&bytes).unwrap());
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn keeps_its_auto_traits() {
        fn assert<T: Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        assert::<super::RedisSink>();
    }

    use super::*;
    use crate::config::RedisSinkConfig;
    use serde_json::json;

    // dataset_uri test is skipped: RedisSink::new() requires a live Redis
    // connection (opens a multiplexed connection in new()), and no offline
    // constructor exists.

    #[test]
    fn config_fields_accessible() {
        let config = RedisSinkConfig::new(
            "redis://localhost",
            RedisSinkType::List { key: "test".into() },
        );
        // RedisSink::new() is async and requires a live Redis connection,
        // so we only verify the config here.
        assert_eq!(config.batch_size, faucet_core::DEFAULT_BATCH_SIZE);
    }

    #[test]
    fn flatten_object_record() {
        let record = json!({"name": "Alice", "age": 30});
        let fields = flatten_record_to_fields(&record);
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().any(|(k, v)| k == "name" && v == "Alice"));
        assert!(fields.iter().any(|(k, v)| k == "age" && v == "30"));
    }

    #[test]
    fn flatten_non_object_returns_empty() {
        let record = json!("just a string");
        let fields = flatten_record_to_fields(&record);
        assert!(fields.is_empty());
    }

    #[test]
    fn flatten_nested_value_serializes_as_json() {
        let record = json!({"data": {"nested": true}});
        let fields = flatten_record_to_fields(&record);
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, "data");
        assert_eq!(fields[0].1, r#"{"nested":true}"#);
    }

    #[test]
    fn commit_token_key_namespaces_scope_under_watermark_prefix() {
        assert_eq!(
            commit_token_key("orders::row1"),
            "_faucet_commit_token:orders::row1"
        );
        assert_eq!(commit_token_key(""), "_faucet_commit_token:");
    }

    #[test]
    fn list_record_command_is_rpush_key_json() {
        let args = record_command_args(&RedisSinkType::List { key: "q".into() }, &json!({"id": 1}))
            .unwrap();
        assert_eq!(args, vec!["RPUSH", "q", r#"{"id":1}"#]);
    }

    #[test]
    fn stream_record_command_is_xadd_with_flattened_fields() {
        let args = record_command_args(
            &RedisSinkType::Stream { key: "ev".into() },
            &json!({"name": "Alice", "age": 30}),
        )
        .unwrap();
        assert_eq!(&args[..3], ["XADD", "ev", "*"]);
        // Field order depends on serde_json's map backing (preserve_order can
        // flip it under --all-features), so assert the pair set, not sequence.
        let pairs: Vec<(&str, &str)> = args[3..]
            .chunks(2)
            .map(|p| (p[0].as_str(), p[1].as_str()))
            .collect();
        assert_eq!(pairs.len(), 2);
        assert!(pairs.contains(&("name", "Alice")));
        assert!(pairs.contains(&("age", "30")));
    }

    #[test]
    fn stream_record_command_empty_object_falls_back_to_data_field() {
        let args =
            record_command_args(&RedisSinkType::Stream { key: "ev".into() }, &json!({})).unwrap();
        assert_eq!(args, vec!["XADD", "ev", "*", "_data", "{}"]);
    }

    #[test]
    fn stream_record_command_non_object_falls_back_to_data_field() {
        let args = record_command_args(&RedisSinkType::Stream { key: "ev".into() }, &json!("bare"))
            .unwrap();
        assert_eq!(args, vec!["XADD", "ev", "*", "_data", r#""bare""#]);
    }

    #[test]
    fn key_value_record_command_is_set_key_json() {
        let args = record_command_args(
            &RedisSinkType::KeyValue {
                key_field: "id".into(),
            },
            &json!({"id": "u1", "plan": "pro"}),
        )
        .unwrap();
        assert_eq!(args[0], "SET");
        assert_eq!(args[1], "u1");
        let parsed: Value = serde_json::from_str(&args[2]).unwrap();
        assert_eq!(parsed, json!({"id": "u1", "plan": "pro"}));
    }

    #[test]
    fn key_value_record_command_stringifies_non_string_key() {
        let args = record_command_args(
            &RedisSinkType::KeyValue {
                key_field: "id".into(),
            },
            &json!({"id": 42}),
        )
        .unwrap();
        assert_eq!(args[1], "42");
    }

    #[test]
    fn key_value_record_command_missing_key_field_is_typed_sink_error() {
        let err = record_command_args(
            &RedisSinkType::KeyValue {
                key_field: "id".into(),
            },
            &json!({"other": 1}),
        )
        .unwrap_err();
        match err {
            FaucetError::Sink(m) => assert!(m.contains("missing key field 'id'"), "got: {m}"),
            other => panic!("expected Sink error, got: {other:?}"),
        }
    }

    #[test]
    fn a_record_key_under_the_commit_token_prefix_fails_its_row() {
        let t = RedisSinkType::KeyValue {
            key_field: "id".into(),
        };
        let err = record_command_args(&t, &json!({"id": "_faucet_commit_token:orders::row1"}))
            .unwrap_err()
            .to_string();
        assert!(err.contains("reserved"), "{err}");
        assert!(record_command_args(&t, &json!({"id": "_faucet_commit_tokens"})).is_ok());
    }

    #[test]
    fn null_object_and_array_keys_fail_per_row() {
        let t = RedisSinkType::KeyValue {
            key_field: "id".into(),
        };
        for bad in [
            json!({"id": null}),
            json!({"id": [1]}),
            json!({"id": {"a": 1}}),
        ] {
            let err = record_command_args(&t, &bad).unwrap_err();
            assert!(err.to_string().contains("not a string"), "{err}");
        }
        assert_eq!(
            record_command_args(&t, &json!({"id": true})).unwrap()[1],
            "true"
        );
    }

    #[test]
    fn write_options_extend_the_commands() {
        let mut c = RedisSinkConfig::new(
            "redis://localhost",
            RedisSinkType::KeyValue {
                key_field: "id".into(),
            },
        );
        c.ttl_secs = Some(30);
        let args = record_command_args_with(&c, &json!({"id": "a"})).unwrap();
        assert_eq!(&args[args.len() - 2..], ["EX", "30"]);
        let mut c = RedisSinkConfig::new(
            "redis://localhost",
            RedisSinkType::Stream { key: "s".into() },
        );
        c.stream_max_len = Some(100);
        let args = record_command_args_with(&c, &json!({"f": 1})).unwrap();
        assert_eq!(&args[..6], ["XADD", "s", "MAXLEN", "~", "100", "*"]);
    }

    #[test]
    fn data_keys_are_distinct_and_typed_per_sink_type() {
        let cmds = vec![
            vec!["RPUSH".to_string(), "a".into(), "1".into()],
            vec!["RPUSH".to_string(), "a".into(), "2".into()],
            vec!["RPUSH".to_string(), "b".into(), "3".into()],
        ];
        assert_eq!(data_keys(&cmds), vec!["a", "b"]);
        assert_eq!(
            expected_type(&RedisSinkType::List { key: "a".into() }),
            "list"
        );
        assert_eq!(
            expected_type(&RedisSinkType::Stream { key: "a".into() }),
            "stream"
        );
        assert_eq!(
            expected_type(&RedisSinkType::KeyValue {
                key_field: "a".into()
            }),
            ""
        );
    }

    #[tokio::test]
    async fn new_rejects_out_of_range_batch_size() {
        let mut config =
            RedisSinkConfig::new("redis://localhost", RedisSinkType::List { key: "k".into() });
        config.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        match RedisSink::new(config).await {
            Err(faucet_core::FaucetError::Config(m)) => {
                assert!(m.contains("batch_size"), "got: {m}")
            }
            _ => panic!("expected a batch_size Config error"),
        }
    }

    /// R342: only the failed chunk may have been applied; later chunks were
    /// never sent.
    #[test]
    fn a_pipeline_failure_marks_later_chunks_not_sent() {
        let ok_first_chunk = || -> Vec<Option<FaucetError>> { vec![None, None] };
        let mut out = ok_first_chunk();
        fail_from_chunk(&mut out, 1, 2, 7, "boom");
        assert_eq!(out.len(), 7);
        assert!(
            out[..2].iter().all(Option::is_none),
            "earlier chunk keeps its results"
        );
        for e in &out[2..4] {
            assert!(
                e.as_ref()
                    .unwrap()
                    .to_string()
                    .contains("may have been applied")
            );
        }
        for e in &out[4..] {
            let t = e.as_ref().unwrap().to_string();
            assert!(t.contains("not sent") && !t.contains("applied"), "{t}");
        }
        // The failed chunk is the last one, and short.
        let mut out = vec![None, None];
        fail_from_chunk(&mut out, 1, 2, 3, "boom");
        assert_eq!(out.len(), 3);
        assert!(out[2].as_ref().unwrap().to_string().contains("applied"));
    }
}
