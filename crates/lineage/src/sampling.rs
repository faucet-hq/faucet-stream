//! Sink/source wrappers that sample records for schema inference and count
//! throughput for RUNNING heartbeats. Installed only when the corresponding
//! lineage facets/events are enabled, so they add zero overhead otherwise.

use async_trait::async_trait;
use faucet_core::{FaucetError, RowOutcome, Sink, Source, StreamPage};
use futures::{Stream, StreamExt};
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::lifecycle::InferredSchema;

/// The most records a sample ever holds, whatever was configured.
pub const MAX_SAMPLE_RECORDS: usize = 10_000;
/// The most estimated bytes a sample holds: a few very large rows cannot use the
/// record cap to pin gigabytes.
pub const MAX_SAMPLE_BYTES: u64 = 64 * 1024 * 1024;
/// The longest unfinished line the native tap buffers before it stops sampling.
const MAX_SAMPLE_LINE_BYTES: usize = 1 << 20;

/// Shared sampling/counter state for one dataset side.
pub struct SampleState {
    cap: usize,
    count: AtomicU64,
    /// Estimated bytes held by the sample.
    bytes: AtomicU64,
    sample: Mutex<Vec<Value>>,
}

impl SampleState {
    pub fn new(cap: usize) -> Self {
        static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if cap > MAX_SAMPLE_RECORDS && !WARNED.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                requested = cap,
                limit = MAX_SAMPLE_RECORDS,
                "sample_records is clamped to the ceiling"
            );
        }
        Self {
            cap: cap.min(MAX_SAMPLE_RECORDS),
            count: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            sample: Mutex::new(Vec::new()),
        }
    }

    /// Whether `v` still fits the byte budget; charges it when it does. A record
    /// that alone exceeds what is left is skipped (never cloned).
    fn take_budget(&self, v: &Value) -> bool {
        let size = faucet_core::usage::estimate_json_bytes(v);
        let used = self.bytes.load(Ordering::Relaxed);
        if used.saturating_add(size) > MAX_SAMPLE_BYTES {
            return false;
        }
        self.bytes.fetch_add(size, Ordering::Relaxed);
        true
    }

    /// Observe what a write accepted: count and sample exactly the rows that
    /// landed; when the sink did not say which, count what it reported and
    /// sample nothing from the page.
    fn observe_accepted(&self, accepted: faucet_core::accounting::AcceptedRows<'_>) {
        use faucet_core::accounting::AcceptedRows;
        match accepted {
            AcceptedRows::All(rows) | AcceptedRows::Leading(rows) => self.observe(rows),
            AcceptedRows::Partial { accepted, .. } => self.add_count(accepted as u64),
            _ => {}
        }
    }
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
    fn observe(&self, records: &[Value]) {
        self.observe_iter(records.len(), records.iter());
    }
    /// Count `n` records and sample from `records` (the same `n`) while the
    /// sample has room, cloning only what it keeps.
    fn observe_iter<'a>(&self, n: usize, records: impl Iterator<Item = &'a Value>) {
        self.count.fetch_add(n as u64, Ordering::Relaxed);
        if self.cap == 0 {
            return;
        }
        let mut s = self.sample.lock().unwrap();
        for r in records {
            if s.len() >= self.cap {
                break;
            }
            if self.take_budget(r) {
                s.push(r.clone());
            }
        }
    }
    /// Bump only the throughput counter (no sampling) — used by the native
    /// byte-passthrough tap (#639), which counts records by newline across the
    /// whole stream but samples only a bounded prefix.
    fn add_count(&self, n: u64) {
        self.count.fetch_add(n, Ordering::Relaxed);
    }
    /// Push one already-parsed record into the sample if there is room (no count
    /// bump). Companion to [`add_count`](Self::add_count) for the native tap.
    fn sample_record(&self, v: Value) {
        if self.cap == 0 {
            return;
        }
        let mut s = self.sample.lock().unwrap();
        if s.len() < self.cap && self.take_budget(&v) {
            s.push(v);
        }
    }
    /// [`sample_record`](Self::sample_record), answering whether the sample
    /// is full afterwards (one lock for both).
    fn sample_record_then_full(&self, v: Value) -> bool {
        if self.cap == 0 {
            return true;
        }
        let mut s = self.sample.lock().unwrap();
        if s.len() < self.cap && self.take_budget(&v) {
            s.push(v);
        }
        s.len() >= self.cap || self.bytes.load(Ordering::Relaxed) >= MAX_SAMPLE_BYTES
    }
    /// Whether the sample is full — lets the native tap stop parsing early.
    fn sample_full(&self) -> bool {
        self.cap == 0
            || self.sample.lock().unwrap().len() >= self.cap
            || self.bytes.load(Ordering::Relaxed) >= MAX_SAMPLE_BYTES
    }
    /// How many more records the sample can still take (0 once full).
    #[cfg_attr(not(feature = "arrow"), allow(dead_code))]
    fn sample_remaining(&self) -> usize {
        self.cap.saturating_sub(self.sample.lock().unwrap().len())
    }
    /// A copy of the sampled records (bounded by the construction-time cap).
    /// Used by consumers that run their own schema inference over the sample —
    /// e.g. the CLI's Data Movement Catalog (#279), which feeds them to
    /// `faucet_core::schema::infer_schema` for a drift-comparable shape.
    pub fn samples(&self) -> Vec<Value> {
        self.sample.lock().unwrap().clone()
    }

    /// Infer an ordered (name, OL-type) schema from the sampled records.
    pub fn inferred_schema(&self) -> InferredSchema {
        let sample = self.sample.lock().unwrap();
        if sample.is_empty() {
            return InferredSchema::default();
        }
        // Preserve first-seen field order across the sample.
        let mut order: Vec<String> = Vec::new();
        let mut types: HashMap<String, &'static str> = HashMap::new();
        for rec in sample.iter() {
            if let Value::Object(map) = rec {
                for (k, v) in map {
                    match types.get_mut(k) {
                        Some(t) => *t = merge_ol_type(t, ol_type_of(v)),
                        None => {
                            order.push(k.clone());
                            types.insert(k.clone(), ol_type_of(v));
                        }
                    }
                }
            }
        }
        InferredSchema {
            fields: order
                .into_iter()
                .map(|k| {
                    let t = types.remove(&k).unwrap_or("string").to_string();
                    (k, t)
                })
                .collect(),
        }
    }
}

/// The type a field has across the sample: a null says nothing (a field is
/// `null` only when every sampled value is), integers widen to `number`, and
/// any other disagreement is reported as `string`.
fn merge_ol_type(seen: &'static str, next: &'static str) -> &'static str {
    match (seen, next) {
        (s, "null") => s,
        ("null", n) => n,
        (s, n) if s == n => s,
        ("integer", "number") | ("number", "integer") => "number",
        _ => "string",
    }
}

fn ol_type_of(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Non-empty lines that end inside `chunk`. `open` says whether a line was
/// left unfinished before the chunk, and is updated for the next one.
fn count_lines(chunk: &[u8], open: &mut bool) -> u64 {
    let Some(last) = chunk.iter().rposition(|&b| b == b'\n') else {
        *open |= !chunk.is_empty();
        return 0;
    };
    let newlines = chunk.iter().filter(|&&b| b == b'\n').count();
    let doubled = chunk
        .windows(2)
        .filter(|pair| pair[0] == b'\n' && pair[1] == b'\n')
        .count();
    let leading_empty = usize::from(chunk[0] == b'\n' && !*open);
    *open = last + 1 < chunk.len();
    (newlines - doubled - leading_empty) as u64
}

/// Tap a native NDJSON byte payload (#639): pass every chunk through **unchanged**
/// (streaming preserved) while counting records by newline and sampling a bounded
/// prefix into `state`. This lets lineage/catalog sampling coexist with the native
/// byte-passthrough fast path (#633) instead of forcing the `Value` path (which
/// ballooned memory ~35×). Non-NDJSON payloads pass through untapped (no schema
/// sample), but the batch's declared row count — when the source knows it — still
/// feeds the volume counters so catalog/lineage never report zero for a
/// successful CSV/Parquet native run.
fn tap_native_payload(
    payload: faucet_core::NativePayload,
    format: faucet_core::NativeFormat,
    records: Option<u64>,
    state: std::sync::Arc<SampleState>,
) -> faucet_core::NativePayload {
    use faucet_core::{NativeFormat, NativePayload};
    if format != NativeFormat::NdJson {
        if let Some(n) = records {
            state.add_count(n);
        }
        return payload;
    }
    match payload {
        NativePayload::Bytes(b) => {
            let mut open = false;
            let n = count_lines(&b, &mut open) + u64::from(open);
            if !state.sample_full() {
                for line in b.split(|&x| x == b'\n').filter(|line| !line.is_empty()) {
                    if let Ok(v) = serde_json::from_slice::<Value>(line)
                        && state.sample_record_then_full(v)
                    {
                        break;
                    }
                }
            }
            state.add_count(n);
            NativePayload::Bytes(b)
        }
        NativePayload::Stream(inner) => {
            let tapped = faucet_core::async_stream::try_stream! {
                let mut inner = inner;
                let mut buf: Vec<u8> = Vec::new();
                let mut sampling = !state.sample_full();
                // Counts non-empty lines exactly like the `Bytes` arm, including a final line without `\n`.
                let mut line_open = false;
                while let Some(chunk) = inner.next().await {
                    let chunk = chunk?;
                    state.add_count(count_lines(&chunk, &mut line_open));
                    if sampling {
                        buf.extend_from_slice(&chunk);
                        // Walk the complete lines by offset (no copy per line),
                        // and drop what was consumed once.
                        let mut start = 0usize;
                        while let Some(rel) = buf[start..].iter().position(|&b| b == b'\n') {
                            let trimmed = &buf[start..start + rel];
                            start += rel + 1;
                            let full = if !trimmed.is_empty()
                                && let Ok(v) = serde_json::from_slice::<Value>(trimmed)
                            {
                                state.sample_record_then_full(v)
                            } else {
                                state.sample_full()
                            };
                            if full {
                                sampling = false;
                                break;
                            }
                        }
                        if sampling {
                            buf.drain(..start);
                            // One line longer than the cap stops sampling (the
                            // rows are still counted by `count_lines`).
                            if buf.len() > MAX_SAMPLE_LINE_BYTES {
                                sampling = false;
                            }
                        }
                        if !sampling {
                            buf.clear();
                        }
                    }
                    yield chunk;
                }
                if line_open {
                    state.add_count(1);
                    if sampling
                        && !buf.is_empty()
                        && let Ok(v) = serde_json::from_slice::<Value>(&buf)
                    {
                        state.sample_record(v);
                    }
                }
            };
            NativePayload::Stream(Box::pin(tapped))
        }
    }
}

/// Wraps a sink, sampling written records and counting throughput.
pub struct SamplingSink {
    inner: Box<dyn Sink>,
    state: std::sync::Arc<SampleState>,
}

impl SamplingSink {
    pub fn new(inner: Box<dyn Sink>, state: std::sync::Arc<SampleState>) -> Self {
        Self { inner, state }
    }
}

#[async_trait]
impl Sink for SamplingSink {
    // Every hook not sampled below reaches the wrapped sink. Without the
    // columnar build the fast path stays at the trait default (off).
    faucet_core::forward_sink!(inner; except
        write_batch, write_batch_reported, write_batch_partial, write_batch_idempotent,
        write_batch_idempotent_reported, write_governed, load_native, write_batch_columnar,
        supports_columnar);

    async fn write_batch_reported(
        &self,
        records: &[Value],
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let r = self.inner.write_batch_reported(records).await?;
        self.state
            .observe_accepted(faucet_core::accounting::AcceptedRows::from_report(
                records, &r,
            ));
        Ok(r)
    }

    async fn write_governed(
        &self,
        page: &faucet_core::governance::GovernedPage<'_>,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let r = self.inner.write_governed(page).await?;
        self.state
            .observe_accepted(faucet_core::accounting::AcceptedRows::from_report(
                page.records(),
                &r,
            ));
        Ok(r)
    }

    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        self.inner.supports_columnar()
    }

    async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let n = self.inner.write_batch(records).await?;
        self.state
            .observe_accepted(faucet_core::accounting::AcceptedRows::from_count_for(
                records,
                n,
                self.inner.dedups_by_key(),
            ));
        Ok(n)
    }
    async fn write_batch_partial(&self, records: &[Value]) -> Result<Vec<RowOutcome>, FaucetError> {
        let outcomes = self.inner.write_batch_partial(records).await?;
        let accepted = outcomes.iter().filter(|o| o.is_ok()).count();
        self.state.observe_iter(
            accepted,
            records
                .iter()
                .zip(&outcomes)
                .filter(|(_, o)| o.is_ok())
                .map(|(r, _)| r),
        );
        Ok(outcomes)
    }
    #[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
    async fn write_batch_idempotent(
        &self,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        let n = self
            .inner
            .write_batch_idempotent(records, scope, token)
            .await?;
        self.state
            .observe_accepted(faucet_core::accounting::AcceptedRows::from_count_for(
                records,
                n,
                self.inner.dedups_by_key(),
            ));
        Ok(n)
    }
    #[allow(deprecated)] // drives the 1.x lifecycle hook until faucet-core 2.0 (RFC 0014)
    async fn write_batch_idempotent_reported(
        &self,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let r = self
            .inner
            .write_batch_idempotent_reported(records, scope, token)
            .await?;
        self.state
            .observe_accepted(faucet_core::accounting::AcceptedRows::from_report(
                records, &r,
            ));
        Ok(r)
    }
    async fn load_native(
        &self,
        batch: faucet_core::NativeBatch,
        scope: &str,
        ctx: faucet_core::NativeLoadContext,
    ) -> Result<usize, FaucetError> {
        let faucet_core::NativeBatch {
            format,
            payload,
            csv,
            records,
            bookmark,
        } = batch;
        let tapped = faucet_core::NativeBatch {
            format,
            payload: tap_native_payload(
                payload,
                format,
                records,
                std::sync::Arc::clone(&self.state),
            ),
            csv,
            records,
            bookmark,
        };
        self.inner.load_native(tapped, scope, ctx).await
    }
    #[cfg(feature = "arrow")]
    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        let n = self.inner.write_batch_columnar(batch).await?;
        sample_record_batch(batch, &self.state);
        Ok(n)
    }
}

/// Sample a bounded row prefix of an Arrow `RecordBatch` into `state` (#639).
/// Converts only as many leading rows as the sample still needs (never the whole
/// batch), and counts every row for volume regardless.
#[cfg(feature = "arrow")]
fn sample_record_batch(batch: &arrow::array::RecordBatch, state: &SampleState) {
    let rows = batch.num_rows();
    state.add_count(rows as u64);
    if state.sample_full() || rows == 0 {
        return;
    }
    let want = state.sample_remaining().min(rows);
    let slice = batch.slice(0, want);
    if let Ok(values) = faucet_core::columnar::record_batch_to_values(&slice) {
        for v in values {
            state.sample_record(v);
        }
    }
}

/// Wraps a source, sampling the records it yields (pre-transform input schema).
pub struct SamplingSource {
    inner: Box<dyn Source>,
    state: std::sync::Arc<SampleState>,
}

impl SamplingSource {
    pub fn new(inner: Box<dyn Source>, state: std::sync::Arc<SampleState>) -> Self {
        Self { inner, state }
    }
}

#[async_trait]
impl Source for SamplingSource {
    // Every hook not sampled below reaches the wrapped source. Without the
    // columnar build the fast path stays at the trait default (off).
    faucet_core::forward_source!(inner; except
        stream_pages, stream_native, stream_batches, supports_columnar);

    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        self.inner.supports_columnar()
    }

    /// Override `stream_pages` (NOT `fetch_*`) so native-streaming sources keep
    /// their bounded-memory page stream — we tap the pages as they flow rather
    /// than forcing the buffering default path.
    fn stream_pages<'a>(
        &'a self,
        ctx: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let state = std::sync::Arc::clone(&self.state);
        let inner = self.inner.stream_pages(ctx, batch_size);
        Box::pin(faucet_core::async_stream::try_stream! {
            let mut inner = inner;
            while let Some(page) = inner.next().await {
                let page = page?;
                state.observe(&page.records);
                yield page;
            }
        })
    }

    fn stream_native<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        format: faucet_core::NativeFormat,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::NativeBatch, FaucetError>> + Send + 'a>>
    {
        let state = std::sync::Arc::clone(&self.state);
        let inner = self.inner.stream_native(context, format, batch_size);
        Box::pin(faucet_core::async_stream::try_stream! {
            let mut inner = inner;
            while let Some(batch) = inner.next().await {
                let faucet_core::NativeBatch { format, payload, csv, records, bookmark } = batch?;
                yield faucet_core::NativeBatch {
                    format,
                    payload: tap_native_payload(payload, format, records, std::sync::Arc::clone(&state)),
                    csv,
                    records,
                    bookmark,
                };
            }
        })
    }
    #[cfg(feature = "arrow")]
    fn stream_batches<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<
        Box<
            dyn Stream<Item = Result<faucet_core::columnar::ColumnarPage, FaucetError>> + Send + 'a,
        >,
    > {
        let state = std::sync::Arc::clone(&self.state);
        let inner = self.inner.stream_batches(context, batch_size);
        Box::pin(faucet_core::async_stream::try_stream! {
            let mut inner = inner;
            while let Some(page) = inner.next().await {
                let page = page?;
                sample_record_batch(&page.batch, &state);
                yield page;
            }
        })
    }
}

#[allow(deprecated)] // the tests drive the 1.x lifecycle hooks directly (RFC 0014)
#[cfg(test)]
mod tests {
    use super::*;

    /// PLATFORM-L9, L15: the sample is bounded, and only accepted rows count.
    #[test]
    fn the_sample_is_clamped_and_follows_what_the_sink_accepted() {
        use faucet_core::accounting::AcceptedRows;
        let state = SampleState::new(usize::MAX);
        assert_eq!(state.cap, MAX_SAMPLE_RECORDS);
        let rows: Vec<Value> = (0..3).map(|i| serde_json::json!({ "n": i })).collect();
        let state = SampleState::new(100);
        state.observe_accepted(AcceptedRows::from_count(&rows, 3));
        assert_eq!((state.count(), state.samples().len()), (3, 3));
        // The sink took 2 of 3 and cannot say which: counted, not sampled.
        let state = SampleState::new(100);
        state.observe_accepted(AcceptedRows::from_count(&rows, 2));
        assert_eq!((state.count(), state.samples().len()), (2, 0));
        // A row larger than the byte budget is skipped, never cloned.
        let state = SampleState::new(100);
        let huge = serde_json::json!({ "blob": "x".repeat(MAX_SAMPLE_BYTES as usize + 1) });
        state.observe(&[huge, serde_json::json!({"n": 1})]);
        assert_eq!((state.count(), state.samples().len()), (2, 1));
    }

    #[test]
    fn sampling_wrappers_keep_their_auto_traits() {
        fn assert_auto<T: Send + Sync + Unpin>() {}
        assert_auto::<SamplingSink>();
        assert_auto::<SamplingSource>();
    }

    #[test]
    fn schema_types_merge_across_the_sample() {
        let state = SampleState::new(10);
        state.observe(&[
            serde_json::json!({"id": 1, "deleted_at": null, "price": 10, "mixed": 1}),
            serde_json::json!({"id": 2, "deleted_at": "2026-01-01", "price": 10.5, "mixed": "x"}),
            serde_json::json!({"id": 3, "gone": null}),
        ]);
        let fields = state.inferred_schema().fields;
        let ty = |n: &str| fields.iter().find(|(k, _)| k == n).unwrap().1.clone();
        assert_eq!(ty("id"), "integer");
        assert_eq!(
            ty("deleted_at"),
            "string",
            "a leading null does not pin the type"
        );
        assert_eq!(ty("price"), "number", "integer then float widens to number");
        assert_eq!(ty("mixed"), "string");
        assert_eq!(ty("gone"), "null", "null only when every sample is null");
    }

    #[test]
    fn observing_accepted_rows_counts_them_and_samples_only_what_fits() {
        let state = SampleState::new(1);
        let records = [
            serde_json::json!({"a": 1}),
            serde_json::json!({"a": 2}),
            serde_json::json!({"a": 3}),
        ];
        state.observe_iter(2, records.iter().skip(1));
        assert_eq!(state.count(), 2);
        assert_eq!(
            *state.sample.lock().unwrap(),
            vec![serde_json::json!({"a": 2})]
        );
    }

    /// A change-stream double with its own multi-table hooks (#731).
    #[tokio::test]
    async fn routed_double_fetches_nothing() {
        use faucet_core::Source as _;
        assert!(
            RoutedSource
                .fetch_with_context(&Default::default())
                .await
                .unwrap()
                .is_empty()
        );
    }

    struct RoutedSource;

    #[async_trait::async_trait]
    impl faucet_core::Source for RoutedSource {
        async fn fetch_with_context(
            &self,
            _ctx: &std::collections::HashMap<String, serde_json::Value>,
        ) -> Result<Vec<serde_json::Value>, faucet_core::FaucetError> {
            Ok(Vec::new())
        }

        fn record_table(&self, record: &serde_json::Value) -> Option<String> {
            record.get("t")?.as_str().map(str::to_string)
        }

        fn position_le(&self, a: &serde_json::Value, b: &serde_json::Value) -> Option<bool> {
            Some(a.as_u64()? <= b.as_u64()?)
        }

        fn position_min(&self, _positions: &[serde_json::Value]) -> Option<serde_json::Value> {
            Some(serde_json::json!("inner-min"))
        }

        fn record_covered(
            &self,
            record: &serde_json::Value,
            position: &serde_json::Value,
        ) -> Option<bool> {
            Some(record.get("p")?.as_u64()? < position.as_u64()?)
        }
    }

    /// The columnar hooks are sampled only in the `arrow` build; without it
    /// they stay at the trait default.
    const UNSAMPLED_COLUMNAR: &[&str] = if cfg!(feature = "arrow") {
        &[]
    } else {
        &[
            "supports_columnar",
            "stream_batches",
            "write_batch_columnar",
        ]
    };

    fn skips(kind: &[&str]) -> Vec<&'static str> {
        UNSAMPLED_COLUMNAR
            .iter()
            .copied()
            .filter(|h| kind.contains(h))
            .collect()
    }

    #[tokio::test]
    async fn sampling_sink_forwards_every_hook() {
        use faucet_conformance::forwarding::{
            HookSink, SINK_HOOKS, assert_sink_forwards_every_hook,
        };
        let probe = HookSink::default();
        let sink = SamplingSink::new(
            Box::new(probe.clone()),
            std::sync::Arc::new(SampleState::new(5)),
        );
        let mut skip = skips(SINK_HOOKS);
        skip.push("accepts_scalar_batches");
        assert_sink_forwards_every_hook(&sink, &probe, &skip).await;
        faucet_core::__faucet_if_arrow! {
            assert!(!sink.accepts_scalar_batches());
        }
    }

    #[tokio::test]
    async fn sampling_source_forwards_every_hook() {
        use faucet_conformance::forwarding::{
            HookSource, SOURCE_HOOKS, assert_source_forwards_every_hook,
        };
        let probe = HookSource::default();
        let source = SamplingSource::new(
            Box::new(probe.clone()),
            std::sync::Arc::new(SampleState::new(5)),
        );
        let mut skip = skips(SOURCE_HOOKS);
        skip.push("stream_scalar_pages");
        assert_source_forwards_every_hook(&source, &probe, &skip).await;
        faucet_core::__faucet_if_arrow! {
            use faucet_core::Source;
            assert!(source.stream_scalar_pages(&Default::default(), 1).is_none());
        }
    }

    fn assert_forwards_multi_table_hooks(s: &dyn faucet_core::Source) {
        assert_eq!(
            s.record_table(&serde_json::json!({"t": "public.a"}))
                .as_deref(),
            Some("public.a")
        );
        assert_eq!(
            s.position_le(&serde_json::json!(1), &serde_json::json!(2)),
            Some(true)
        );
        assert_eq!(
            s.position_le(&serde_json::json!(3), &serde_json::json!(2)),
            Some(false)
        );
        assert_eq!(
            s.record_covered(&serde_json::json!({"p": 1}), &serde_json::json!(2)),
            Some(true)
        );
        assert_eq!(
            s.record_covered(&serde_json::json!({"p": 2}), &serde_json::json!(2)),
            Some(false)
        );
        assert_eq!(
            s.position_min(&[serde_json::json!(1), serde_json::json!(2)]),
            Some(serde_json::json!("inner-min"))
        );
    }

    #[test]
    fn multi_table_hooks_are_forwarded_to_the_inner_source() {
        let wrapped = SamplingSource::new(Box::new(RoutedSource), Arc::new(SampleState::new(1)));
        assert_forwards_multi_table_hooks(&wrapped);
    }
    use async_trait::async_trait;
    use faucet_core::{FaucetError, Sink};
    use serde_json::{Value, json};
    use std::sync::Arc;

    struct CollectSink(std::sync::Mutex<Vec<Value>>);
    #[async_trait]
    impl Sink for CollectSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            self.0.lock().unwrap().extend(records.iter().cloned());
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "collect"
        }
    }

    #[tokio::test]
    async fn sink_counts_and_samples_first_n() {
        let shared = Arc::new(SampleState::new(2));
        let inner: Box<dyn Sink> = Box::new(CollectSink(Default::default()));
        let s = SamplingSink::new(inner, Arc::clone(&shared));
        s.write_batch(&[json!({"id":1,"name":"a"})]).await.unwrap();
        s.write_batch(&[json!({"id":2}), json!({"id":3})])
            .await
            .unwrap();
        assert_eq!(shared.count(), 3);
        // only the first 2 records were retained for schema inference
        let schema = shared.inferred_schema();
        let names: Vec<&str> = schema.fields.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"id"));
        assert!(names.contains(&"name"));
    }

    #[test]
    fn sampling_source_forwards_state_migration() {
        struct Versioned;
        #[async_trait]
        impl faucet_core::Source for Versioned {
            async fn fetch_with_context(
                &self,
                _: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(Vec::new())
            }
            fn state_schema(&self) -> u32 {
                1
            }
            fn migrate_state(&self, from: u32, data: Value) -> Result<Value, FaucetError> {
                Ok(json!({"from": from, "data": data}))
            }
        }
        use faucet_core::Source;
        let s = SamplingSource::new(Box::new(Versioned), Arc::new(SampleState::new(1)));
        assert_eq!(s.state_schema(), 1);
        assert_eq!(
            s.migrate_state(0, json!(7)).unwrap(),
            json!({"from": 0, "data": 7})
        );
    }

    #[test]
    fn sample_record_is_a_noop_when_cap_is_zero() {
        // cap 0 = counting only: the native tap must never retain a record.
        let state = SampleState::new(0);
        state.sample_record(json!({"id": 1}));
        assert!(state.samples().is_empty());
        assert!(
            state.sample_full(),
            "cap 0 reports full so the tap skips line parsing entirely"
        );
    }

    #[tokio::test]
    async fn sampling_sink_forwards_overwrite_lifecycle() {
        // The sampling wrapper must forward the overwrite lifecycle so an
        // overwrite run still stages/swaps when lineage/catalog sampling is on.
        struct OvwSink(Arc<std::sync::Mutex<Vec<&'static str>>>);
        #[async_trait]
        impl Sink for OvwSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            fn is_overwrite(&self) -> bool {
                true
            }
            async fn begin_overwrite(&self) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("begin");
                Ok(())
            }
            async fn commit_overwrite(&self) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("commit");
                Ok(())
            }
            async fn abort_overwrite(&self) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("abort");
                Ok(())
            }
        }
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let inner: Box<dyn Sink> = Box::new(OvwSink(Arc::clone(&log)));
        let s = SamplingSink::new(inner, Arc::new(SampleState::new(2)));
        assert!(s.is_overwrite());
        // A write through the wrapper must forward to the inner sink too.
        assert_eq!(s.write_batch(&[json!({"id": 1})]).await.unwrap(), 1);
        s.begin_overwrite().await.unwrap();
        s.commit_overwrite().await.unwrap();
        s.abort_overwrite().await.unwrap();
        s.complete_run().await.unwrap();
        assert_eq!(*log.lock().unwrap(), vec!["begin", "commit", "abort"]);
    }

    #[tokio::test]
    async fn sampling_sink_forwards_cleanup_rollback_recorder_and_check() {
        struct CapSink(Arc<std::sync::Mutex<Vec<&'static str>>>);
        #[async_trait]
        impl Sink for CapSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn overwrite_staging_exists(&self) -> Result<Option<bool>, FaucetError> {
                Ok(Some(true))
            }
            fn write_batch_is_replay_safe(&self) -> bool {
                true
            }
            fn supports_cleanup(&self) -> bool {
                true
            }
            fn supports_staged_load(&self) -> bool {
                true
            }
            async fn cleanup_scope(
                &self,
                _scope: &std::collections::BTreeMap<String, Value>,
                _seen: &faucet_core::SeenKeys,
            ) -> Result<u64, FaucetError> {
                Ok(7)
            }
            fn supports_rollback(&self) -> bool {
                true
            }
            async fn rollback_run(
                &self,
                _run_id: &str,
                _opts: &faucet_core::rollback::RollbackOptions,
            ) -> Result<faucet_core::rollback::RollbackOutcome, FaucetError> {
                self.0.lock().unwrap().push("rollback");
                Ok(faucet_core::rollback::RollbackOutcome {
                    deleted: 3,
                    ..Default::default()
                })
            }
            async fn forget_run(&self, _run_id: &str) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("forget");
                Ok(())
            }
            async fn rewind_commit_token(
                &self,
                _scope: &str,
                _token: Option<&str>,
            ) -> Result<(), FaucetError> {
                self.0.lock().unwrap().push("rewind");
                Ok(())
            }
            fn readback_source(&self) -> Option<(String, Value)> {
                Some(("sqlite".into(), json!({"path": "x.db"})))
            }
            fn config_schema(&self) -> Value {
                json!({"title": "cap"})
            }
            fn set_roundtrip_recorder(
                &self,
                _recorder: Arc<faucet_core::observability::RoundtripRecorder>,
            ) {
                self.0.lock().unwrap().push("recorder");
            }
            async fn check(
                &self,
                _ctx: &faucet_core::CheckContext,
            ) -> Result<faucet_core::CheckReport, FaucetError> {
                self.0.lock().unwrap().push("check");
                Ok(faucet_core::CheckReport::default())
            }
        }
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let s = SamplingSink::new(
            Box::new(CapSink(Arc::clone(&log))),
            Arc::new(SampleState::new(2)),
        );
        assert_eq!(s.overwrite_staging_exists().await.unwrap(), Some(true));
        assert!(s.write_batch_is_replay_safe());
        assert!(s.supports_cleanup());
        assert!(s.supports_staged_load());
        assert_eq!(s.write_batch(&[json!({"id": 1})]).await.unwrap(), 1);
        let seen = faucet_core::SeenKeys::new();
        assert_eq!(
            s.cleanup_scope(&Default::default(), &seen).await.unwrap(),
            7
        );
        assert!(s.supports_rollback());
        let opts = faucet_core::rollback::RollbackOptions {
            run_id_column: "_faucet_run_id".into(),
            mode: faucet_core::rollback::RollbackMode::Append,
            force: false,
            dry_run: true,
            later_runs: false,
        };
        assert_eq!(s.rollback_run("r1", &opts).await.unwrap().deleted, 3);
        s.forget_run("r1").await.unwrap();
        s.rewind_commit_token("p::row", None).await.unwrap();
        assert_eq!(s.readback_source().unwrap().0, "sqlite");
        assert_eq!(s.config_schema()["title"], "cap");
        s.set_roundtrip_recorder(Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Sink,
                "p",
                "",
                "cap",
            ),
        ));
        s.check(&faucet_core::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(
            *log.lock().unwrap(),
            vec!["rollback", "forget", "rewind", "recorder", "check"]
        );
    }

    struct TwoRowSource;
    #[async_trait]
    impl faucet_core::Source for TwoRowSource {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1}), json!({"id": 2})])
        }
        fn connector_name(&self) -> &'static str {
            "tworow"
        }
    }

    #[tokio::test]
    async fn source_samples_streamed_pages_without_buffering_override() {
        use faucet_core::Source as _;
        use futures::StreamExt as _;
        let shared = Arc::new(SampleState::new(10));
        let s = SamplingSource::new(Box::new(TwoRowSource), Arc::clone(&shared));
        let ctx = std::collections::HashMap::new();
        let mut pages = s.stream_pages(&ctx, 1000);
        while let Some(p) = pages.next().await {
            let _ = p.unwrap();
        }
        assert_eq!(shared.count(), 2);
        let schema = shared.inferred_schema();
        let names: Vec<&str> = schema.fields.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"id"));
    }

    struct RecorderProbe(Arc<std::sync::atomic::AtomicBool>);
    #[async_trait]
    impl faucet_core::Source for RecorderProbe {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
        fn set_roundtrip_recorder(
            &self,
            _recorder: Arc<faucet_core::observability::RoundtripRecorder>,
        ) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[test]
    fn source_forwards_the_roundtrip_recorder() {
        use faucet_core::Source as _;
        let got = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let s = SamplingSource::new(
            Box::new(RecorderProbe(Arc::clone(&got))),
            Arc::new(SampleState::new(1)),
        );
        s.set_roundtrip_recorder(Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Source,
                "p",
                "r",
                "probe",
            ),
        ));
        assert!(got.load(std::sync::atomic::Ordering::Relaxed));
        s.set_run_clock(chrono::Utc::now());
        assert!(!s.set_cancel(faucet_core::CancellationToken::new()));
    }

    /// An idempotent, upsert-capable sink: the sampler must forward every
    /// capability + exactly-once method instead of masking them with the trait
    /// defaults (which would make an exactly-once run fail as "sink is not
    /// idempotent" whenever lineage/catalog sampling is active).
    struct IdemSink;
    #[async_trait]
    impl Sink for IdemSink {
        async fn write_batch(&self, records: &[Value]) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        fn connector_name(&self) -> &'static str {
            "idem"
        }
        fn supports_idempotent_writes(&self) -> bool {
            true
        }
        fn dedups_by_key(&self) -> bool {
            true
        }
        fn supported_write_modes(&self) -> &'static [faucet_core::WriteMode] {
            &[
                faucet_core::WriteMode::Append,
                faucet_core::WriteMode::Upsert,
            ]
        }
        async fn write_batch_idempotent(
            &self,
            records: &[Value],
            _scope: &str,
            _token: &str,
        ) -> Result<usize, FaucetError> {
            Ok(records.len())
        }
        async fn last_committed_token(&self, _scope: &str) -> Result<Option<String>, FaucetError> {
            Ok(Some("tok".into()))
        }
        fn supports_schema_evolution(&self) -> bool {
            true
        }
        async fn current_schema(&self) -> Result<Option<Value>, FaucetError> {
            Ok(Some(json!({"type": "object", "properties": {}})))
        }
    }

    #[tokio::test]
    async fn sink_forwards_capabilities_and_samples_idempotent_writes() {
        let shared = Arc::new(SampleState::new(10));
        let s = SamplingSink::new(Box::new(IdemSink), Arc::clone(&shared));
        assert!(s.supports_idempotent_writes());
        assert!(s.dedups_by_key());
        assert_eq!(s.batch_atomicity(), faucet_core::BatchAtomicity::BestEffort);
        assert_eq!(
            s.sink_guarantee(),
            faucet_core::SinkGuarantee::AtomicWatermark
        );
        assert!(
            s.supported_write_modes()
                .contains(&faucet_core::WriteMode::Upsert)
        );
        assert!(s.supports_schema_evolution());
        assert!(s.current_schema().await.unwrap().is_some());
        assert_eq!(
            s.last_committed_token("k").await.unwrap(),
            Some("tok".into())
        );
        // Idempotent writes are observed by the sampler like plain writes.
        s.write_batch_idempotent(&[json!({"id": 1})], "k", "t")
            .await
            .unwrap();
        assert_eq!(shared.count(), 1);
    }

    struct BookmarkedSource;
    #[async_trait]
    impl faucet_core::Source for BookmarkedSource {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![json!({"id": 1})])
        }
        async fn fetch_with_context_incremental(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
            Ok((vec![json!({"id": 1})], Some(json!("bm"))))
        }
        fn supports_exactly_once(&self) -> bool {
            true
        }
        async fn capture_resume_position(&self) -> Result<Option<Value>, FaucetError> {
            Ok(Some(json!("pos")))
        }
        fn connector_name(&self) -> &'static str {
            "bookmarked"
        }
    }

    #[tokio::test]
    async fn source_forwards_bookmarks_and_capabilities() {
        use faucet_core::Source as _;
        let shared = Arc::new(SampleState::new(10));
        let s = SamplingSource::new(Box::new(BookmarkedSource), Arc::clone(&shared));
        // The incremental fetch must surface the inner bookmark — the trait
        // default would silently drop it (breaking incremental resume when an
        // outer wrapper's default stream_pages builds on this method).
        let (_, bm) = s
            .fetch_with_context_incremental(&std::collections::HashMap::new())
            .await
            .unwrap();
        assert_eq!(bm, Some(json!("bm")));
        assert!(s.supports_exactly_once());
        assert!(!s.consumes_destructively());
        assert_eq!(
            s.replay_guarantee(),
            faucet_core::ReplayGuarantee::Deterministic
        );
        assert_eq!(
            s.capture_resume_position().await.unwrap(),
            Some(json!("pos"))
        );
        assert_eq!(s.lag().await.unwrap(), None);
    }

    // ---- #639: native byte-passthrough must survive lineage/catalog sampling ----

    /// Drain a tapped payload back to its raw bytes, whichever variant it is.
    async fn drain_payload(payload: faucet_core::NativePayload) -> Vec<u8> {
        use futures::StreamExt as _;
        match payload {
            faucet_core::NativePayload::Bytes(b) => b,
            faucet_core::NativePayload::Stream(mut st) => {
                let mut out: Vec<u8> = Vec::new();
                while let Some(c) = st.next().await {
                    out.extend_from_slice(&c.unwrap());
                }
                out
            }
        }
    }

    /// A native-load-capable sink that drains the payload into a buffer and
    /// returns the newline (record) count — modelling a real byte-loading sink.
    struct NativeSink(Arc<std::sync::Mutex<Vec<u8>>>);
    #[async_trait]
    impl Sink for NativeSink {
        async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
            Ok(r.len())
        }
        fn connector_name(&self) -> &'static str {
            "nativesink"
        }
        fn native_load_capabilities(&self) -> Vec<faucet_core::NativeLoadCapability> {
            vec![faucet_core::NativeLoadCapability {
                format: faucet_core::NativeFormat::NdJson,
                mechanism: "test-native",
                write_modes: &[faucet_core::WriteMode::Append],
            }]
        }
        async fn load_native(
            &self,
            batch: faucet_core::NativeBatch,
            _scope: &str,
            _ctx: faucet_core::NativeLoadContext,
        ) -> Result<usize, FaucetError> {
            use futures::StreamExt as _;
            match batch.payload {
                faucet_core::NativePayload::Bytes(b) => {
                    self.0.lock().unwrap().extend_from_slice(&b)
                }
                faucet_core::NativePayload::Stream(mut st) => {
                    while let Some(c) = st.next().await {
                        self.0.lock().unwrap().extend_from_slice(&c?);
                    }
                }
            }
            Ok(self
                .0
                .lock()
                .unwrap()
                .iter()
                .filter(|&&x| x == b'\n')
                .count())
        }
    }

    #[tokio::test]
    async fn sink_load_native_forwards_capability_and_taps_sample() {
        let buf = Arc::new(std::sync::Mutex::new(Vec::new()));
        let inner: Box<dyn Sink> = Box::new(NativeSink(Arc::clone(&buf)));
        let shared = Arc::new(SampleState::new(2));
        let s = SamplingSink::new(inner, Arc::clone(&shared));

        // Capability must forward (not be masked by the wrapper's default).
        let caps = s.native_load_capabilities();
        assert_eq!(caps.len(), 1);
        assert_eq!(caps[0].mechanism, "test-native");

        let bytes = b"{\"id\":1,\"name\":\"a\"}\n{\"id\":2}\n{\"id\":3}\n".to_vec();
        let batch =
            faucet_core::NativeBatch::bytes(faucet_core::NativeFormat::NdJson, bytes.clone());
        let ctx = faucet_core::NativeLoadContext {
            write_mode: faucet_core::WriteMode::Append,
            first_batch: true,
        };
        let n = s.load_native(batch, "scope", ctx).await.unwrap();

        // Inner sink saw every byte unchanged (passthrough), all 3 records.
        assert_eq!(*buf.lock().unwrap(), bytes);
        assert_eq!(n, 3);
        // Tap counted all 3 records but sampled only the first 2 for the schema.
        assert_eq!(shared.count(), 3);
        let names: Vec<String> = shared
            .inferred_schema()
            .fields
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert!(names.contains(&"id".to_string()));
        assert!(names.contains(&"name".to_string()));

        // The wrapper forwards the plain-write path and the connector name of
        // the same inner sink the native path targets.
        assert_eq!(s.connector_name(), "nativesink");
        assert_eq!(s.write_batch(&[json!({"id": 4})]).await.unwrap(), 1);
        assert_eq!(shared.count(), 4);
    }

    /// A native-streaming source that emits one NDJSON batch split across two
    /// byte chunks (so the tap must reassemble a line spanning a chunk boundary).
    struct NativeSource;
    #[async_trait]
    impl faucet_core::Source for NativeSource {
        async fn fetch_with_context(
            &self,
            _: &std::collections::HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
        fn connector_name(&self) -> &'static str {
            "nativesource"
        }
        fn native_output_formats(&self) -> &'static [faucet_core::NativeFormat] {
            &[faucet_core::NativeFormat::NdJson]
        }
        fn stream_native<'a>(
            &'a self,
            _ctx: &'a std::collections::HashMap<String, Value>,
            _format: faucet_core::NativeFormat,
            _batch_size: usize,
        ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::NativeBatch, FaucetError>> + Send + 'a>>
        {
            Box::pin(faucet_core::async_stream::try_stream! {
                let chunks: Vec<Vec<u8>> = vec![
                    b"{\"id\":1}\n{\"i".to_vec(),
                    b"d\":2}\n".to_vec(),
                ];
                let payload = faucet_core::NativePayload::Stream(Box::pin(
                    faucet_core::async_stream::try_stream! {
                        for c in chunks { yield c; }
                    },
                ));
                yield faucet_core::NativeBatch {
                    format: faucet_core::NativeFormat::NdJson,
                    payload,
                    csv: Default::default(),
                    records: Some(2),
                    bookmark: Some(json!("bm")),
                };
            })
        }
    }

    #[tokio::test]
    async fn source_stream_native_forwards_format_and_taps_stream() {
        use faucet_core::Source as _;
        use futures::StreamExt as _;
        let shared = Arc::new(SampleState::new(10));
        let s = SamplingSource::new(Box::new(NativeSource), Arc::clone(&shared));
        assert_eq!(
            s.native_output_formats(),
            &[faucet_core::NativeFormat::NdJson]
        );
        assert_eq!(s.connector_name(), "nativesource");
        let ctx = std::collections::HashMap::new();
        // The required `fetch_with_context` delegates to the inner source.
        assert!(s.fetch_with_context(&ctx).await.unwrap().is_empty());
        let mut collected: Vec<u8> = Vec::new();
        let mut batches = s.stream_native(&ctx, faucet_core::NativeFormat::NdJson, 1000);
        while let Some(b) = batches.next().await {
            collected.extend(drain_payload(b.unwrap().payload).await);
        }
        // Every byte flowed through unchanged (line split across the chunk boundary).
        assert_eq!(collected, b"{\"id\":1}\n{\"id\":2}\n");
        // Tap counted both records and sampled the schema.
        assert_eq!(shared.count(), 2);
        let names: Vec<String> = shared
            .inferred_schema()
            .fields
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert!(names.contains(&"id".to_string()));
    }

    #[tokio::test]
    async fn stream_tap_counts_and_samples_a_final_line_without_trailing_newline() {
        // `…{"id":2}` (no trailing `\n`) is a real record: the `Bytes` arm
        // counts it via `split`, so the `Stream` arm must agree — same bytes,
        // same count, regardless of payload variant.
        let shared = Arc::new(SampleState::new(10));
        let chunks: Vec<Vec<u8>> = vec![b"{\"id\":1}\n{\"i".to_vec(), b"d\":2}".to_vec()];
        let payload =
            faucet_core::NativePayload::Stream(Box::pin(faucet_core::async_stream::try_stream! {
                for c in chunks { yield c; }
            }));
        let tapped = tap_native_payload(
            payload,
            faucet_core::NativeFormat::NdJson,
            None,
            Arc::clone(&shared),
        );
        assert!(
            matches!(&tapped, faucet_core::NativePayload::Stream(_)),
            "stream stays a stream"
        );
        let collected = drain_payload(tapped).await;
        assert_eq!(collected, b"{\"id\":1}\n{\"id\":2}");
        assert_eq!(shared.count(), 2, "trailing line must be counted");
        assert_eq!(shared.samples().len(), 2, "trailing line must be sampled");
    }

    /// The byte-at-a-time count the tap used before.
    fn count_lines_bytewise(chunk: &[u8], line_len: &mut usize) -> u64 {
        let mut lines = 0u64;
        for &b in chunk {
            if b == b'\n' {
                if *line_len > 0 {
                    lines += 1;
                }
                *line_len = 0;
            } else {
                *line_len += 1;
            }
        }
        lines
    }

    #[test]
    fn block_line_counting_matches_the_bytewise_count_at_every_split() {
        let inputs: [&[u8]; 9] = [
            b"",
            b"\n",
            b"\n\n\n",
            b"a",
            b"a\n",
            b"\na\n\nb",
            b"{\"id\":1}\n\n{\"id\":2}\n\n",
            b"\r\n\r\nxy\n\n\nz\n",
            b"abc\ndef\n\n\nghi",
        ];
        for input in inputs {
            for first in 0..=input.len() {
                for second in first..=input.len() {
                    let parts = [&input[..first], &input[first..second], &input[second..]];
                    let (mut open, mut len) = (false, 0usize);
                    let (mut new, mut old) = (0u64, 0u64);
                    for part in parts {
                        new += count_lines(part, &mut open);
                        old += count_lines_bytewise(part, &mut len);
                        assert_eq!(open, len > 0, "{input:?} at {first}/{second}");
                    }
                    assert_eq!(new, old, "{input:?} at {first}/{second}");
                }
            }
        }
    }

    #[test]
    fn the_bytes_tap_samples_the_first_parseable_lines_up_to_the_cap() {
        let data = b"{\"id\":1}\nnot json\n\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}".to_vec();
        let state = Arc::new(SampleState::new(2));
        let _ = tap_native_payload(
            faucet_core::NativePayload::Bytes(data),
            faucet_core::NativeFormat::NdJson,
            None,
            Arc::clone(&state),
        );
        assert_eq!(state.count(), 5);
        assert_eq!(
            state.samples(),
            vec![serde_json::json!({"id": 1}), serde_json::json!({"id": 2})]
        );
        let none = Arc::new(SampleState::new(0));
        let _ = tap_native_payload(
            faucet_core::NativePayload::Bytes(b"{\"id\":1}\n".to_vec()),
            faucet_core::NativeFormat::NdJson,
            None,
            Arc::clone(&none),
        );
        assert_eq!(none.count(), 1);
        assert!(none.samples().is_empty());
    }

    #[tokio::test]
    async fn stream_and_bytes_taps_count_blank_lines_the_same() {
        let data: &[u8] = b"{\"id\":1}\n\n{\"id\":2}\n\n";
        let bytes_state = Arc::new(SampleState::new(10));
        let _ = tap_native_payload(
            faucet_core::NativePayload::Bytes(data.to_vec()),
            faucet_core::NativeFormat::NdJson,
            None,
            Arc::clone(&bytes_state),
        );
        let stream_state = Arc::new(SampleState::new(10));
        let chunks: Vec<Vec<u8>> = vec![
            data[..9].to_vec(),
            data[9..10].to_vec(),
            data[10..].to_vec(),
        ];
        let tapped = tap_native_payload(
            faucet_core::NativePayload::Stream(Box::pin(faucet_core::async_stream::try_stream! {
                for c in chunks { yield c; }
            })),
            faucet_core::NativeFormat::NdJson,
            None,
            Arc::clone(&stream_state),
        );
        assert_eq!(drain_payload(tapped).await, data);
        assert_eq!(bytes_state.count(), 2);
        assert_eq!(stream_state.count(), 2);
    }

    #[tokio::test]
    async fn partial_write_samples_only_accepted_rows() {
        struct HalfSink;
        #[async_trait]
        impl Sink for HalfSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn write_batch_partial(
                &self,
                r: &[Value],
            ) -> Result<Vec<RowOutcome>, FaucetError> {
                Ok(r.iter()
                    .map(|v| {
                        if v["ok"] == json!(true) {
                            Ok(())
                        } else {
                            Err(FaucetError::Sink("rejected".into()))
                        }
                    })
                    .collect())
            }
            async fn flush(&self) -> Result<(), FaucetError> {
                Ok(())
            }
            fn config_schema(&self) -> Value {
                json!({})
            }
        }
        let shared = Arc::new(SampleState::new(10));
        let sink = SamplingSink::new(Box::new(HalfSink), Arc::clone(&shared));
        let out = sink
            .write_batch_partial(&[json!({"ok": true, "a": 1}), json!({"ok": false, "b": 2})])
            .await
            .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(shared.count(), 1);
        assert_eq!(shared.samples(), vec![json!({"ok": true, "a": 1})]);
        let out = sink
            .write_batch_partial(&[json!({"ok": true, "c": 3})])
            .await
            .unwrap();
        assert!(out[0].is_ok());
        assert_eq!(shared.count(), 2);
        assert_eq!(sink.write_batch(&[json!({"ok": true})]).await.unwrap(), 1);
        assert_eq!(shared.count(), 3);
        sink.flush().await.unwrap();
        assert_eq!(sink.config_schema(), json!({}));
    }

    #[tokio::test]
    async fn non_ndjson_tap_passes_through_but_still_counts_declared_records() {
        // CSV/Parquet payloads carry no per-line structure the tap can parse,
        // but a declared row count must still feed the volume counters so a
        // successful native CSV run never shows zero rows in catalog/lineage.
        let shared = Arc::new(SampleState::new(10));
        let payload = faucet_core::NativePayload::Bytes(b"h\na,b\nc,d\n".to_vec());
        let tapped = tap_native_payload(
            payload,
            faucet_core::NativeFormat::Csv,
            Some(2),
            Arc::clone(&shared),
        );
        assert!(
            matches!(&tapped, faucet_core::NativePayload::Bytes(_)),
            "bytes stay bytes"
        );
        assert_eq!(drain_payload(tapped).await, b"h\na,b\nc,d\n".to_vec());
        assert_eq!(shared.count(), 2, "declared count feeds the counter");
        assert!(shared.samples().is_empty(), "no schema sample for CSV");
    }

    #[cfg(feature = "arrow")]
    #[tokio::test]
    async fn sink_columnar_forwards_capability_and_samples() {
        use faucet_core::columnar::values_to_record_batch_inferred;
        struct ColSink(Arc<std::sync::Mutex<usize>>);
        #[async_trait]
        impl Sink for ColSink {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            fn connector_name(&self) -> &'static str {
                "colsink"
            }
            fn supports_columnar(&self) -> bool {
                true
            }
            async fn write_batch_columnar(
                &self,
                batch: &arrow::array::RecordBatch,
            ) -> Result<usize, FaucetError> {
                *self.0.lock().unwrap() += batch.num_rows();
                Ok(batch.num_rows())
            }
        }
        let seen = Arc::new(std::sync::Mutex::new(0usize));
        let inner: Box<dyn Sink> = Box::new(ColSink(Arc::clone(&seen)));
        let shared = Arc::new(SampleState::new(2));
        let s = SamplingSink::new(inner, Arc::clone(&shared));
        // Capability must forward, not be masked by the wrapper default.
        assert!(s.supports_columnar());
        let batch = values_to_record_batch_inferred(&[
            json!({"id": 1, "name": "a"}),
            json!({"id": 2, "name": "b"}),
            json!({"id": 3, "name": "c"}),
        ])
        .unwrap();
        let n = s.write_batch_columnar(&batch).await.unwrap();
        // Inner sink saw all 3 rows; count is all 3; sample is bounded to 2.
        assert_eq!(n, 3);
        assert_eq!(*seen.lock().unwrap(), 3);
        assert_eq!(shared.count(), 3);
        let names: Vec<String> = shared
            .inferred_schema()
            .fields
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert!(names.contains(&"id".to_string()));
        assert!(names.contains(&"name".to_string()));

        // The wrapper forwards the plain-write path and the connector name of
        // the same inner sink the columnar path targets.
        assert_eq!(s.connector_name(), "colsink");
        assert_eq!(
            s.write_batch(&[json!({"id": 4, "name": "d"})])
                .await
                .unwrap(),
            1
        );
        assert_eq!(shared.count(), 4);
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn sample_record_batch_counts_rows_but_skips_conversion_once_full() {
        use faucet_core::columnar::values_to_record_batch_inferred;
        let batch = values_to_record_batch_inferred(&[json!({"id": 1}), json!({"id": 2})]).unwrap();
        // A zero-row batch counts nothing and samples nothing.
        let state = SampleState::new(5);
        sample_record_batch(&batch.slice(0, 0), &state);
        assert_eq!(state.count(), 0);
        assert!(state.samples().is_empty());
        // A capped sample converts only the leading row; every row still counts.
        let state = SampleState::new(1);
        sample_record_batch(&batch, &state);
        assert_eq!(state.count(), 2);
        assert_eq!(state.samples().len(), 1, "sample bounded by cap");
        // Once full, later batches count for volume but the sample is untouched.
        sample_record_batch(&batch, &state);
        assert_eq!(state.count(), 4);
        assert_eq!(state.samples().len(), 1);
    }

    #[cfg(feature = "arrow")]
    #[tokio::test]
    async fn source_stream_batches_forwards_pages_and_samples() {
        use faucet_core::Source as _;
        use faucet_core::columnar::{ColumnarPage, values_to_record_batch_inferred};
        use futures::StreamExt as _;
        struct ColSource;
        #[async_trait]
        impl faucet_core::Source for ColSource {
            async fn fetch_with_context(
                &self,
                _: &std::collections::HashMap<String, Value>,
            ) -> Result<Vec<Value>, FaucetError> {
                Ok(vec![])
            }
            fn connector_name(&self) -> &'static str {
                "colsource"
            }
            fn supports_columnar(&self) -> bool {
                true
            }
            fn stream_batches<'a>(
                &'a self,
                _context: &'a std::collections::HashMap<String, Value>,
                _batch_size: usize,
            ) -> Pin<Box<dyn Stream<Item = Result<ColumnarPage, FaucetError>> + Send + 'a>>
            {
                Box::pin(faucet_core::async_stream::try_stream! {
                    let batch = values_to_record_batch_inferred(&[
                        json!({"id": 1, "name": "a"}),
                        json!({"id": 2, "name": "b"}),
                        json!({"id": 3, "name": "c"}),
                    ])
                    .unwrap();
                    yield ColumnarPage::new(batch, Some(json!("bm")));
                })
            }
        }
        let shared = Arc::new(SampleState::new(2));
        let s = SamplingSource::new(Box::new(ColSource), Arc::clone(&shared));
        // Capability must forward, not be masked by the wrapper default.
        assert!(s.supports_columnar());
        assert_eq!(s.connector_name(), "colsource");
        let ctx = std::collections::HashMap::new();
        assert!(s.fetch_with_context(&ctx).await.unwrap().is_empty());
        let mut pages = s.stream_batches(&ctx, 1000);
        let mut rows = 0usize;
        let mut bookmark = None;
        while let Some(p) = pages.next().await {
            let p = p.unwrap();
            rows += p.batch.num_rows();
            bookmark = p.bookmark.clone();
        }
        // The page flows through unchanged, bookmark included.
        assert_eq!(rows, 3);
        assert_eq!(bookmark, Some(json!("bm")));
        // Tap counted all 3 rows but sampled only the first 2 for the schema.
        assert_eq!(shared.count(), 3);
        assert_eq!(shared.samples().len(), 2, "sample bounded by cap");
        let names: Vec<String> = shared
            .inferred_schema()
            .fields
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert!(names.contains(&"id".to_string()));
        assert!(names.contains(&"name".to_string()));
    }

    #[tokio::test]
    async fn sampling_sink_forwards_admit_page() {
        struct Refuses;
        #[async_trait]
        impl Sink for Refuses {
            async fn write_batch(&self, r: &[Value]) -> Result<usize, FaucetError> {
                Ok(r.len())
            }
            async fn admit_page(&self, _r: &[Value]) -> Result<(), FaucetError> {
                Err(FaucetError::Sink("over budget".into()))
            }
        }
        let s = SamplingSink::new(Box::new(Refuses), Arc::new(SampleState::new(2)));
        let err = s.admit_page(&[json!({"id": 1})]).await.unwrap_err();
        assert!(err.to_string().contains("over budget"), "{err}");
    }
}
