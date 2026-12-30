//! Log shipping for `faucet run` / `faucet schedule` (#806): the capture layer
//! that writes run-log lines into the spool, and the session that ships them.
//!
//! The capture side is a [`SpoolLayer`] in the CLI's tracing subscriber; it
//! is inert until a session starts. Lines are handed to one writer thread
//! through a bounded queue, so a pipeline never waits on log I/O — a full
//! queue drops the line and counts it.

use crate::config::PipelineConfig;
use crate::logship::capture;
use crate::logship::otlp::OtlpLogExporter;
use crate::logship::spool::{PassReport, RunMeta, ShipOptions, Spool, SpoolWriter, ship_pass};
use crate::logship::{LogExportView, LogsSpec, ShipLine};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

/// Capture queue depth (lines).
const QUEUE: usize = 65_536;
/// How often the writer pushes buffered lines to the OS.
const WRITER_TICK: Duration = Duration::from_secs(1);
/// Shipping cadence while exports succeed, and the backoff ceiling.
const SHIP_EVERY: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// How long one retry pass over the deferred `End` messages may block.
const PENDING_END_BUDGET: Duration = Duration::from_millis(250);
/// Deferred `End` messages kept; past it the oldest is dropped (counted).
const PENDING_END_CAP: usize = 1024;
/// How long one control wait polls between attempts to enqueue.
const CONTROL_POLL: Duration = Duration::from_millis(5);

/// A run's writer generation: every `begin_run` of an id takes a newer one, so
/// a deferred `End` of an earlier generation cannot end the run that replaced
/// it (#1168 R88).
static GENERATION: AtomicU64 = AtomicU64::new(1);

enum Msg {
    /// `(spool, meta, max_lines, generation)`.
    Begin(Spool, RunMeta, u64, u64),
    Line(String, ShipLine),
    /// `(run, generation)`.
    End(String, u64),
    Flush(SyncSender<()>),
}

struct Capture {
    tx: SyncSender<Msg>,
    default_run: RwLock<Option<String>>,
    queue_drops: Mutex<HashMap<String, u64>>,
    /// The generation of each run begun and not yet ended.
    generations: Mutex<HashMap<String, u64>>,
    /// `End` messages that found the queue full until their deadline: retried
    /// (never from the async task) so a stalled writer does not leave a run
    /// open for the life of a long-lived process.
    pending_end: Mutex<VecDeque<(String, u64)>>,
}

static CAPTURE: OnceLock<Capture> = OnceLock::new();

fn capture_sink() -> &'static Capture {
    CAPTURE.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::sync_channel(QUEUE);
        std::thread::Builder::new()
            .name("faucet-log-spool".into())
            .spawn(move || writer_loop(rx))
            .map_err(|e| eprintln!("faucet: starting the log-spool writer failed: {e}"))
            .ok();
        Capture {
            tx,
            default_run: RwLock::new(None),
            queue_drops: Mutex::new(HashMap::new()),
            generations: Mutex::new(HashMap::new()),
            pending_end: Mutex::new(VecDeque::new()),
        }
    })
}

fn writer_loop(rx: Receiver<Msg>) {
    let mut writers: HashMap<PathBuf, SpoolWriter> = HashMap::new();
    let mut run_dir: HashMap<String, PathBuf> = HashMap::new();
    let mut run_gen: HashMap<String, u64> = HashMap::new();
    let mut last_flush = Instant::now();
    loop {
        let msg = rx.recv_timeout(WRITER_TICK);
        match msg {
            Ok(Msg::Begin(spool, meta, max, generation)) => {
                let dir = spool.dir().to_path_buf();
                run_dir.insert(meta.run_id.clone(), dir.clone());
                run_gen.insert(meta.run_id.clone(), generation);
                writers
                    .entry(dir)
                    .or_insert_with(|| SpoolWriter::new(spool))
                    .begin(meta, max);
            }
            Ok(Msg::Line(run, line)) => {
                if let Some(w) = run_dir.get(&run).and_then(|d| writers.get_mut(d)) {
                    w.append(&run, line);
                }
            }
            Ok(Msg::End(run, generation)) => {
                // An `End` of an older generation belongs to a run that has
                // since begun again: it must not end the new one.
                // Not `continue`: the periodic flush below must still run.
                let stale = run_gen
                    .get(&run)
                    .is_some_and(|current| *current > generation);
                if !stale {
                    run_gen.remove(&run);
                    apply_queue_drops(&mut writers, &run_dir);
                    if let Some(d) = run_dir.remove(&run)
                        && let Some(w) = writers.get_mut(&d)
                    {
                        w.end(&run);
                    }
                }
            }
            Ok(Msg::Flush(ack)) => {
                apply_queue_drops(&mut writers, &run_dir);
                for w in writers.values_mut() {
                    w.flush(true);
                }
                last_flush = Instant::now();
                let _ = ack.send(());
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
        if last_flush.elapsed() >= WRITER_TICK {
            apply_queue_drops(&mut writers, &run_dir);
            for w in writers.values_mut() {
                w.flush(false);
            }
            last_flush = Instant::now();
        }
    }
}

fn apply_queue_drops(
    writers: &mut HashMap<PathBuf, SpoolWriter>,
    run_dir: &HashMap<String, PathBuf>,
) {
    let drops: Vec<(String, u64)> = CAPTURE
        .get()
        .and_then(|c| c.queue_drops.lock().ok().map(|mut m| m.drain().collect()))
        .unwrap_or_default();
    apply_drops(drops, writers, run_dir);
}

fn apply_drops(
    drops: Vec<(String, u64)>,
    writers: &mut HashMap<PathBuf, SpoolWriter>,
    run_dir: &HashMap<String, PathBuf>,
) {
    for (run, n) in drops {
        if let Some(w) = run_dir.get(&run).and_then(|d| writers.get_mut(d)) {
            w.add_queue_dropped(&run, n);
        }
    }
}

fn send(msg: Msg) -> bool {
    let c = capture_sink();
    enqueue(&c.tx, &c.queue_drops, msg)
}

/// Hand `msg` to the writer. A line that finds the queue full is dropped and
/// counted (capture never waits); control messages wait for room.
fn enqueue(tx: &SyncSender<Msg>, drops: &Mutex<HashMap<String, u64>>, msg: Msg) -> bool {
    match tx.try_send(msg) {
        Ok(()) => true,
        Err(TrySendError::Full(Msg::Line(run, _))) => {
            if let Ok(mut m) = drops.lock() {
                *m.entry(run).or_default() += 1;
            }
            crate::logship::metrics::dropped(crate::logship::metrics::DropReason::QueueFull, 1);
            false
        }
        Err(TrySendError::Full(other)) => tx.send(other).is_ok(),
        Err(TrySendError::Disconnected(_)) => false,
    }
}

/// The outcome of handing a control message to the writer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// Enqueued.
    Yes,
    /// The writer thread is gone: nothing will ever land it.
    WriterGone,
    /// The queue stayed full until the deadline.
    TimedOut,
}

/// Hand a control message (`End`, `Flush`) to the writer, waiting for queue
/// room only until `deadline`. A timeout is counted per `op` (closed set
/// `end` | `flush`).
///
/// Polls with a thread sleep, so it may only run on a blocking thread
/// (`spawn_blocking`) or in `Drop`, never on the async task.
#[allow(clippy::disallowed_methods)] // blocking poll on a blocking thread, deadline-bounded
fn enqueue_control_blocking(
    tx: &SyncSender<Msg>,
    mut msg: Msg,
    deadline: Instant,
    op: &'static str,
) -> Sent {
    loop {
        match tx.try_send(msg) {
            Ok(()) => return Sent::Yes,
            Err(TrySendError::Disconnected(_)) => return Sent::WriterGone,
            Err(TrySendError::Full(back)) => msg = back,
        }
        let now = Instant::now();
        if now >= deadline {
            crate::logship::metrics::control_timeout(op);
            tracing::warn!(
                op,
                "log-spool writer is stalled; a control message timed out"
            );
            return Sent::TimedOut;
        }
        std::thread::sleep(CONTROL_POLL.min(deadline - now));
    }
}

/// Send `End` for `run`; when it cannot be enqueued by `deadline`, remember it
/// in `pending` for a later retry from a blocking context.
fn end_bounded(
    tx: &SyncSender<Msg>,
    pending: &Mutex<VecDeque<(String, u64)>>,
    run: &str,
    generation: u64,
    deadline: Instant,
) -> bool {
    match enqueue_control_blocking(tx, Msg::End(run.to_string(), generation), deadline, "end") {
        Sent::Yes => true,
        Sent::WriterGone => false,
        Sent::TimedOut => {
            defer_end(pending, run, generation);
            false
        }
    }
}

/// Remember an `End` the queue had no room for (capped; the oldest goes).
fn defer_end(pending: &Mutex<VecDeque<(String, u64)>>, run: &str, generation: u64) {
    let mut q = pending.lock().unwrap_or_else(|e| e.into_inner());
    if q.len() >= PENDING_END_CAP {
        q.pop_front();
        crate::logship::metrics::spool_end_dropped();
        tracing::warn!("too many deferred log-spool run ends; dropping the oldest");
    }
    q.push_back((run.to_string(), generation));
}

/// Retry the deferred `End` messages until `deadline`, stopping at the first
/// timeout (the rest wait for the next pass).
fn retry_pending_end(
    tx: &SyncSender<Msg>,
    pending: &Mutex<VecDeque<(String, u64)>>,
    deadline: Instant,
) {
    loop {
        let next = pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        let Some((run, generation)) = next else {
            return;
        };
        // Always one attempt, even with the budget spent: a deferred end gets
        // its non-blocking `try_send` before it is put back.
        let sent = enqueue_control_blocking(tx, Msg::End(run.clone(), generation), deadline, "end");
        match sent {
            Sent::Yes => tracing::debug!(run = %run, "a deferred log-spool run end landed"),
            Sent::WriterGone => return,
            Sent::TimedOut => {
                pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push_front((run, generation));
                return;
            }
        }
    }
}

/// Wait until the writer has fsynced everything queued so far, or `deadline`.
fn flush_until(tx: &SyncSender<Msg>, deadline: Instant) -> bool {
    let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
    if enqueue_control_blocking(tx, Msg::Flush(ack_tx), deadline, "flush") != Sent::Yes {
        return false;
    }
    ack_rx
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .is_ok()
}

/// What `finish_run` does off the async thread: retry deferred ends, end the
/// run, then flush, all under one `deadline`.
fn end_and_flush(
    tx: &SyncSender<Msg>,
    pending: &Mutex<VecDeque<(String, u64)>>,
    run: &str,
    generation: u64,
    deadline: Instant,
) {
    retry_pending_end(
        tx,
        pending,
        deadline.min(Instant::now() + PENDING_END_BUDGET),
    );
    end_bounded(tx, pending, run, generation, deadline);
    flush_until(tx, deadline);
}

/// The tracing layer that feeds the spool. Inert until a session starts.
pub struct SpoolLayer;

impl<S> Layer<S> for SpoolLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if CAPTURE.get().is_some() {
            capture::on_new_span(attrs, id, &ctx);
        }
    }

    fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, ctx: Context<'_, S>) {
        if CAPTURE.get().is_some() {
            capture::on_record(id, values, &ctx);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(c) = CAPTURE.get() else {
            return;
        };
        if capture::is_shipping_noise(event.metadata().target()) {
            return;
        }
        let ev = capture::capture(event, &ctx);
        let run = match ev.attr("log_run_id") {
            Some(r) => r.to_string(),
            None => match c.default_run.read().ok().and_then(|d| d.clone()) {
                Some(r) => r,
                None => return,
            },
        };
        let mut attrs = ev.attrs;
        attrs.remove("log_run_id");
        send(Msg::Line(
            run,
            ShipLine {
                seq: 0,
                ts: ev.ts,
                level: ev.level.to_string(),
                body: ev.body,
                attrs,
            },
        ));
    }
}

/// Whether `cfg` turns log shipping on (`logs` in `observability.otel.export`).
pub fn logs_enabled(cfg: &PipelineConfig) -> bool {
    crate::logship::session_wanted(cfg)
}

/// A fresh, time-ordered run id.
pub fn new_run_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

/// Shipping for one `faucet run` / `faucet schedule` process.
pub struct LogShipSession {
    spool: Spool,
    exporter: Option<OtlpLogExporter>,
    spec: LogsSpec,
    pipeline: String,
    #[cfg(feature = "notify")]
    notifier: Option<Arc<crate::notify::Notifier>>,
    pass_lock: Arc<tokio::sync::Mutex<()>>,
    stop: faucet_core::CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
    open: Mutex<Vec<String>>,
}

/// Everything the background task needs, cloneable.
#[derive(Clone)]
struct Shipper {
    spool: Spool,
    exporter: Option<OtlpLogExporter>,
    opts: ShipOptions,
    pipeline: String,
    #[cfg(feature = "notify")]
    notifier: Option<Arc<crate::notify::Notifier>>,
    pass_lock: Arc<tokio::sync::Mutex<()>>,
}

impl Shipper {
    async fn pass(&self) -> PassReport {
        let _g = self.pass_lock.lock().await;
        let report = ship_pass(
            &self.spool,
            self.exporter.as_ref(),
            self.opts,
            chrono::Utc::now(),
        )
        .await;
        #[cfg(feature = "notify")]
        if let Some(n) = &self.notifier {
            notify_report(n, &self.pipeline, &report).await;
        }
        let _ = &self.pipeline;
        report
    }
}

/// Emit `log_export_failed` for every run the pass flagged.
#[cfg(feature = "notify")]
pub async fn notify_report(n: &crate::notify::Notifier, pipeline: &str, report: &PassReport) {
    for r in &report.runs {
        let row = r.meta.attrs.get("row").cloned().unwrap_or_default();
        let pipe = r
            .meta
            .attrs
            .get("pipeline")
            .cloned()
            .unwrap_or_else(|| pipeline.to_string());
        if r.notify_failure {
            n.emit(crate::notify::NotifyEvent::log_export_failed(
                &pipe,
                &row,
                &r.run_id,
                r.view.pending_lines,
                r.view.dropped_lines,
                r.view.last_error.as_deref().unwrap_or("export failing"),
            ))
            .await;
        }
        if r.notify_drop {
            n.emit(crate::notify::NotifyEvent::log_export_failed(
                &pipe,
                &row,
                &r.run_id,
                r.view.pending_lines,
                r.view.dropped_lines,
                "buffered log lines were dropped before delivery",
            ))
            .await;
        }
    }
}

impl LogShipSession {
    /// Start shipping when `cfg` exports logs. `None` when it does not, or
    /// when the spool cannot be opened (logged; a run is never failed by it).
    pub fn start(cfg: &PipelineConfig, pipeline: &str) -> Option<Self> {
        if !logs_enabled(cfg) {
            return None;
        }
        let spec = cfg
            .observability
            .as_ref()
            .and_then(|o| o.logs.clone())
            .unwrap_or_default();
        let otel = cfg.observability.as_ref().and_then(|o| o.otel.as_ref())?;
        let exporter = match otel.to_core().and_then(|c| OtlpLogExporter::new(&c)) {
            Ok(e) => Some(e),
            Err(e) => {
                tracing::warn!("log shipping disabled: {e}");
                return None;
            }
        };
        Self::with_exporter(spec, exporter, pipeline, cfg)
    }

    /// A session over an explicit exporter (or none: buffer only).
    pub fn with_exporter(
        spec: LogsSpec,
        exporter: Option<OtlpLogExporter>,
        pipeline: &str,
        cfg: &PipelineConfig,
    ) -> Option<Self> {
        let _ = cfg;
        let dir = spec.resolved_spool_dir();
        let spool = match Spool::open(&dir) {
            Ok(s) => s,
            Err(e) => {
                eprintln!(
                    "faucet: log shipping disabled — cannot open the spool {}: {e}",
                    dir.display()
                );
                crate::logship::metrics::local_write_failure(1);
                return None;
            }
        };
        crate::logship::metrics::describe();
        #[cfg(feature = "notify")]
        let notifier = crate::notify::Notifier::from_specs(&cfg.notifications)
            .ok()
            .flatten();
        let pass_lock = Arc::new(tokio::sync::Mutex::new(()));
        let stop = faucet_core::CancellationToken::new();
        let shipper = Shipper {
            spool: spool.clone(),
            exporter: exporter.clone(),
            opts: ShipOptions::from(&spec),
            pipeline: pipeline.to_string(),
            #[cfg(feature = "notify")]
            notifier: notifier.clone(),
            pass_lock: pass_lock.clone(),
        };
        capture_sink();
        let task = tokio::spawn(background(shipper, stop.clone()));
        Some(Self {
            spool,
            exporter,
            spec,
            pipeline: pipeline.to_string(),
            #[cfg(feature = "notify")]
            notifier,
            pass_lock,
            stop,
            task: Some(task),
            open: Mutex::new(Vec::new()),
        })
    }

    pub fn spool(&self) -> &Spool {
        &self.spool
    }

    fn shipper(&self) -> Shipper {
        Shipper {
            spool: self.spool.clone(),
            exporter: self.exporter.clone(),
            opts: ShipOptions::from(&self.spec),
            pipeline: self.pipeline.clone(),
            #[cfg(feature = "notify")]
            notifier: self.notifier.clone(),
            pass_lock: self.pass_lock.clone(),
        }
    }

    /// Open a run in the spool. `attrs` go on every exported record.
    pub fn begin_run(&self, run_id: &str, attrs: BTreeMap<String, String>) {
        let mut attrs = attrs;
        attrs.insert("run_id".into(), run_id.to_string());
        attrs
            .entry("pipeline".into())
            .or_insert_with(|| self.pipeline.clone());
        if let Ok(mut o) = self.open.lock() {
            o.push(run_id.to_string());
        }
        // This begin supersedes any earlier run of the id: a deferred `End`
        // of the old one must not end this one.
        let c = capture_sink();
        let generation = GENERATION.fetch_add(1, Ordering::SeqCst);
        c.generations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(run_id.to_string(), generation);
        c.pending_end
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(r, _)| r != run_id);
        send(Msg::Begin(
            self.spool.clone(),
            RunMeta {
                run_id: run_id.to_string(),
                attrs,
                started_at: Some(chrono::Utc::now()),
                ..Default::default()
            },
            self.spec.max_lines_per_run,
            generation,
        ));
    }

    /// Route events outside any run span to `run_id` (the whole `faucet run`
    /// process is one run).
    pub fn set_default_run(&self, run_id: Option<&str>) {
        if let Ok(mut d) = capture_sink().default_run.write() {
            *d = run_id.map(str::to_string);
        }
    }

    /// Forget `run_id` locally and return its writer generation (`u64::MAX`
    /// for a run this process never began: its `End` always applies).
    fn forget_run(&self, run_id: &str) -> u64 {
        let c = capture_sink();
        if let Ok(mut d) = c.default_run.write()
            && d.as_deref() == Some(run_id)
        {
            *d = None;
        }
        if let Ok(mut o) = self.open.lock() {
            o.retain(|r| r != run_id);
        }
        c.generations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(run_id)
            .unwrap_or(u64::MAX)
    }

    /// Close a run; its lines keep shipping in the background. Never waits:
    /// an `End` the queue has no room for is deferred and retried from a
    /// blocking context ([`finish_run`](Self::finish_run), the shipper tick,
    /// `shutdown`, `Drop`).
    pub fn end_run(&self, run_id: &str) {
        let generation = self.forget_run(run_id);
        let c = capture_sink();
        match c.tx.try_send(Msg::End(run_id.to_string(), generation)) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => {}
            Err(TrySendError::Full(_)) => defer_end(&c.pending_end, run_id, generation),
        }
    }

    /// Wait (up to `timeout`) for the writer to fsync everything queued so far.
    pub async fn flush_writer(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let tx = capture_sink().tx.clone();
        let _ = tokio::task::spawn_blocking(move || flush_until(&tx, deadline)).await;
    }

    /// Close `run_id` and ship its lines for at most `flush_timeout_secs`.
    /// Returns the run's export status.
    #[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
    pub async fn finish_run(&self, run_id: &str) -> LogExportView {
        let timeout = self.spec.flush_timeout();
        let deadline = Instant::now() + timeout;
        let generation = self.forget_run(run_id);
        // The control sends wait for queue room, so they run on a blocking
        // thread under the same deadline as everything after them.
        let tx = capture_sink().tx.clone();
        let run = run_id.to_string();
        let _ = tokio::task::spawn_blocking(move || {
            end_and_flush(&tx, &capture_sink().pending_end, &run, generation, deadline);
        })
        .await;
        let shipper = self.shipper();
        let mut last = None;
        loop {
            // One pass may cover many runs; it gets only what is left of the
            // flush budget.
            let left = deadline.saturating_duration_since(Instant::now());
            let Ok(report) = tokio::time::timeout(left, shipper.pass()).await else {
                break;
            };
            if let Some(r) = report.run(run_id) {
                let done = r.view.pending_lines == 0 && !r.locked_elsewhere;
                last = Some(r.view.clone());
                if done {
                    break;
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200).min(deadline - Instant::now())).await;
        }
        last.or_else(|| crate::logship::spool::run_view(&self.spool, run_id))
            .unwrap_or_else(|| crate::logship::derive_view(true, &Default::default()))
    }

    /// Stop the background shipper after one last bounded flush.
    pub async fn shutdown(mut self) {
        let timeout = self.spec.flush_timeout();
        let deadline = Instant::now() + timeout;
        let tx = capture_sink().tx.clone();
        let _ = tokio::task::spawn_blocking(move || {
            retry_pending_end(
                &tx,
                &capture_sink().pending_end,
                deadline.min(Instant::now() + PENDING_END_BUDGET),
            );
            flush_until(&tx, deadline);
        })
        .await;
        let shipper = self.shipper();
        let _ = tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            shipper.pass(),
        )
        .await;
        self.stop.cancel();
        if let Some(t) = self.task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(1), t).await;
        }
    }
}

impl Drop for LogShipSession {
    fn drop(&mut self) {
        let open: Vec<String> = self
            .open
            .lock()
            .map(|mut o| std::mem::take(&mut *o))
            .unwrap_or_default();
        // One shared budget across every open run, never 250 ms each. On an
        // async worker thread there is no budget at all: each end gets one
        // non-blocking attempt and a full queue defers it to the shipper tick,
        // so a drop never sleeps a runtime thread.
        let budget = if tokio::runtime::Handle::try_current().is_ok() {
            Duration::ZERO
        } else {
            PENDING_END_BUDGET
        };
        let deadline = Instant::now() + budget;
        let c = capture_sink();
        for run in open {
            let generation = self.forget_run(&run);
            end_bounded(&c.tx, &c.pending_end, &run, generation, deadline);
        }
        retry_pending_end(&c.tx, &c.pending_end, deadline);
        self.stop.cancel();
    }
}

#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn background(shipper: Shipper, stop: faucet_core::CancellationToken) {
    let mut wait = SHIP_EVERY;
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(wait) => {}
        }
        // Deferred run ends are retried here, on a blocking thread.
        if capture_sink()
            .pending_end
            .lock()
            .is_ok_and(|q| !q.is_empty())
        {
            let _ = tokio::task::spawn_blocking(|| {
                let c = capture_sink();
                retry_pending_end(&c.tx, &c.pending_end, Instant::now() + PENDING_END_BUDGET);
            })
            .await;
        }
        let report = shipper.pass().await;
        wait = if report.failed {
            backoff(wait)
        } else {
            SHIP_EVERY
        };
    }
}

/// Double the wait (capped) with up to 20 % jitter.
pub fn backoff(prev: Duration) -> Duration {
    let next = (prev * 2).min(MAX_BACKOFF);
    let jitter = (std::process::id() as u64 ^ chrono::Utc::now().timestamp_subsec_nanos() as u64)
        % (next.as_millis() as u64 / 5 + 1);
    next + Duration::from_millis(jitter)
}

/// `faucet logs ship`: one bounded drain of a spool. Returns the pass report.
pub async fn ship_spool(
    spool: &Spool,
    exporter: &OtlpLogExporter,
    spec: &LogsSpec,
    timeout: Duration,
) -> PassReport {
    let deadline = Instant::now() + timeout;
    let opts = ShipOptions::from(spec);
    loop {
        let report = ship_pass(spool, Some(exporter), opts, chrono::Utc::now()).await;
        if report.undelivered() == 0
            || report.failed
            || report.shipped == 0
            || Instant::now() >= deadline
        {
            return report;
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    fn line(body: &str) -> ShipLine {
        ShipLine {
            seq: 0,
            ts: chrono::Utc::now().to_rfc3339(),
            level: "INFO".into(),
            body: body.into(),
            attrs: BTreeMap::new(),
        }
    }

    #[test]
    fn a_full_queue_drops_lines_but_not_control_messages() {
        let drops = Mutex::new(HashMap::new());
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        assert!(enqueue(&tx, &drops, Msg::Line("r".into(), line("a"))));
        assert!(!enqueue(&tx, &drops, Msg::Line("r".into(), line("b"))));
        assert_eq!(drops.lock().unwrap().get("r"), Some(&1));
        let reader = std::thread::spawn(move || {
            let mut n = 0;
            while rx.recv_timeout(Duration::from_secs(2)).is_ok() {
                n += 1;
            }
            n
        });
        assert!(
            enqueue(&tx, &drops, Msg::End("r".into(), 0)),
            "a control message waits"
        );
        drop(tx);
        assert_eq!(reader.join().unwrap(), 2);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        drop(rx);
        assert!(!enqueue(&tx, &drops, Msg::End("r".into(), 0)));
    }

    #[test]
    fn queue_drops_land_on_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let spool = Spool::open(dir.path()).unwrap();
        let mut writers = HashMap::new();
        let mut w = SpoolWriter::new(spool.clone());
        w.begin(
            RunMeta {
                run_id: "q".into(),
                ..Default::default()
            },
            10,
        );
        writers.insert(dir.path().to_path_buf(), w);
        let mut run_dir = HashMap::new();
        run_dir.insert("q".to_string(), dir.path().to_path_buf());
        apply_drops(
            vec![("q".into(), 3), ("unknown".into(), 1)],
            &mut writers,
            &run_dir,
        );
        writers.get_mut(dir.path()).unwrap().end("q");
        assert_eq!(spool.read_meta("q").unwrap().queue_dropped, 3);
        apply_queue_drops(&mut writers, &run_dir);
    }

    fn cfg(extra: &str) -> PipelineConfig {
        crate::config::parse_with_extension(
            &format!(
                "version: 1\npipeline:\n  source: {{ type: rest, config: {{ base_url: \"http://x\" }} }}\n  sink: {{ type: stdout, config: {{}} }}\nobservability:\n{extra}"
            ),
            "yaml",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_bad_exporter_or_spool_disables_shipping_without_failing() {
        let bad_header = cfg("  otel: { export: [logs], headers: { \"bad header\": v } }\n");
        assert!(LogShipSession::start(&bad_header, "p").is_none());
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let spec = LogsSpec {
            spool_dir: Some(file.join("spool")),
            ..Default::default()
        };
        let ok = cfg("  otel: { export: [logs] }\n");
        assert!(LogShipSession::with_exporter(spec, None, "p", &ok).is_none());
    }

    #[tokio::test]
    async fn dropping_a_session_closes_its_open_runs() {
        let dir = tempfile::tempdir().unwrap();
        let ok = cfg("  otel: { export: [logs] }\n");
        let spec = LogsSpec {
            spool_dir: Some(dir.path().to_path_buf()),
            flush_timeout_secs: 1,
            ..Default::default()
        };
        let s = LogShipSession::with_exporter(spec.clone(), None, "p", &ok).unwrap();
        s.begin_run("open-run", Default::default());
        s.flush_writer(Duration::from_secs(2)).await;
        drop(s);
        let spool = Spool::open(dir.path()).unwrap();
        let mut ended = false;
        for _ in 0..50 {
            if spool
                .read_meta("open-run")
                .is_some_and(|m| m.ended_at.is_some())
            {
                ended = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ended, "Drop ends the run so the next shipper can settle it");
    }

    #[tokio::test]
    async fn the_background_task_backs_off_while_the_collector_fails() {
        let dir = tempfile::tempdir().unwrap();
        let spool = Spool::open(dir.path()).unwrap();
        let mut w = SpoolWriter::new(spool.clone());
        w.begin(
            RunMeta {
                run_id: "b".into(),
                ..Default::default()
            },
            10,
        );
        w.append("b", line("x"));
        w.end("b");
        let exporter = OtlpLogExporter::new(&faucet_core::OtelConfig {
            endpoint: "http://127.0.0.1:1".into(),
            protocol: faucet_core::OtelProtocol::Http,
            timeout_secs: 1,
            ..Default::default()
        })
        .unwrap();
        let shipper = Shipper {
            spool,
            exporter: Some(exporter),
            opts: ShipOptions::from(&LogsSpec::default()),
            pipeline: "p".into(),
            #[cfg(feature = "notify")]
            notifier: None,
            pass_lock: Arc::new(tokio::sync::Mutex::new(())),
        };
        let stop = faucet_core::CancellationToken::new();
        let task = tokio::spawn(background(shipper, stop.clone()));
        tokio::time::sleep(Duration::from_millis(2600)).await;
        stop.cancel();
        task.await.unwrap();
    }

    #[cfg(feature = "notify")]
    #[tokio::test]
    async fn pass_reports_notify_log_export_failed() {
        use crate::logship::spool::RunReport;
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200))
            .mount(&server)
            .await;
        let spec: Vec<crate::notify::NotificationSpec> =
            serde_json::from_value(serde_json::json!([{
                "name": "hook",
                "on": ["log_export_failed"],
                "channel": { "type": "webhook", "config": { "url": format!("{}/h", server.uri()) } }
            }]))
            .unwrap();
        let n = crate::notify::Notifier::from_specs(&spec).unwrap().unwrap();
        let mut meta = RunMeta {
            run_id: "r".into(),
            ..Default::default()
        };
        meta.attrs.insert("row".into(), "row-1".into());
        let report = PassReport {
            runs: vec![RunReport {
                run_id: "r".into(),
                meta,
                view: crate::logship::derive_view(true, &Default::default()),
                locked_elsewhere: false,
                removed: false,
                notify_failure: true,
                notify_drop: true,
            }],
            ..Default::default()
        };
        notify_report(&n, "pipe", &report).await;
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[test]
    fn events_outside_any_run_are_not_captured() {
        use tracing_subscriber::layer::SubscriberExt;
        capture_sink();
        if let Ok(mut d) = capture_sink().default_run.write() {
            *d = None;
        }
        let sub = tracing_subscriber::registry().with(SpoolLayer);
        tracing::subscriber::with_default(sub, || {
            let s = tracing::info_span!("t", log_run_id = tracing::field::Empty);
            s.record("log_run_id", "never-begun");
            tracing::info!("orphan line");
            let _g = s.enter();
            tracing::info!("tagged line for a run nobody began");
            tracing::info!(target: "hyper::client", "transport noise");
        });
    }

    #[test]
    fn backoff_doubles_to_a_cap() {
        let b = backoff(Duration::from_secs(2));
        assert!(b >= Duration::from_secs(4) && b <= Duration::from_millis(4800));
        assert!(backoff(Duration::from_secs(50)) <= MAX_BACKOFF + MAX_BACKOFF / 5);
        assert!(!new_run_id().is_empty());
    }

    #[test]
    fn logs_enabled_reads_the_export_list() {
        let yaml = |export: &str| {
            format!(
                "version: 1\npipeline:\n  source: {{ type: rest, config: {{ base_url: \"http://x\" }} }}\n  sink: {{ type: stdout, config: {{}} }}\nobservability:\n  otel: {{ export: [{export}] }}\n"
            )
        };
        let on = crate::config::parse_with_extension(&yaml("traces, logs"), "yaml").unwrap();
        assert!(logs_enabled(&on));
        let off = crate::config::parse_with_extension(&yaml("traces"), "yaml").unwrap();
        assert!(!logs_enabled(&off));
        assert!(LogShipSession::start(&off, "p").is_none());
    }

    // ── #1168 R88 ────────────────────────────────────────────────────────

    fn begin_msg(spool: &Spool, run: &str, generation: u64) -> Msg {
        Msg::Begin(
            spool.clone(),
            RunMeta {
                run_id: run.into(),
                ..Default::default()
            },
            10,
            generation,
        )
    }

    fn soon(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    #[test]
    fn a_control_message_waits_only_until_its_deadline() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let (tx, _rx) = std::sync::mpsc::sync_channel(1);
        tx.send(Msg::End("held".into(), 0)).unwrap();
        let started = Instant::now();
        let sent = enqueue_control_blocking(&tx, Msg::End("r".into(), 1), soon(150), "end");
        let took = started.elapsed();
        assert_eq!(sent, Sent::TimedOut);
        assert!(
            took >= Duration::from_millis(140) && took < Duration::from_millis(250),
            "{took:?}"
        );
        let timeouts: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| k.key().name() == "faucet_logs_writer_control_timeouts_total")
            .map(|(_, _, _, v)| match v {
                DebugValue::Counter(c) => c,
                _ => 0,
            })
            .sum();
        assert_eq!(timeouts, 1);
    }

    #[test]
    fn a_writer_that_frees_room_mid_wait_lets_the_message_land() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        tx.send(Msg::End("held".into(), 0)).unwrap();
        let reader = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(80));
            let mut seen = 0;
            while rx.recv_timeout(Duration::from_millis(300)).is_ok() {
                seen += 1;
            }
            seen
        });
        let sent = enqueue_control_blocking(&tx, Msg::End("r".into(), 1), soon(2000), "end");
        assert_eq!(sent, Sent::Yes);
        drop(tx);
        assert_eq!(reader.join().unwrap(), 2);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        drop(rx);
        assert_eq!(
            enqueue_control_blocking(&tx, Msg::End("r".into(), 1), soon(50), "end"),
            Sent::WriterGone
        );
    }

    /// A vanished writer is not a timeout: nothing is deferred, and a retry
    /// pass gives up at the first end it cannot hand over.
    #[test]
    fn a_vanished_writer_defers_nothing() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        drop(rx);
        let pending = Mutex::new(VecDeque::new());
        assert!(!end_bounded(&tx, &pending, "gone", 1, soon(50)));
        assert!(pending.lock().unwrap().is_empty());
        pending.lock().unwrap().push_back(("a".into(), 1));
        pending.lock().unwrap().push_back(("b".into(), 1));
        retry_pending_end(&tx, &pending, soon(50));
        assert_eq!(
            pending.lock().unwrap().len(),
            1,
            "the first end was taken off the queue and the pass stopped"
        );
    }

    /// A stalled writer cannot hold finish past its deadline, and the lost
    /// `End` is deferred; once the writer is back the deferred `End` lands and
    /// the run settles in the same process.
    #[test]
    fn a_deferred_end_lands_once_the_writer_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let spool = Spool::open(dir.path()).unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        tx.send(begin_msg(&spool, "d", 1)).unwrap();
        let pending = Mutex::new(VecDeque::new());
        let started = Instant::now();
        end_and_flush(&tx, &pending, "d", 1, soon(200));
        assert!(
            started.elapsed() < Duration::from_millis(450),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(pending.lock().unwrap().len(), 1, "the End was deferred");
        let writer = std::thread::spawn(move || writer_loop(rx));
        retry_pending_end(&tx, &pending, soon(2000));
        assert!(pending.lock().unwrap().is_empty());
        assert!(flush_until(&tx, soon(2000)));
        assert!(spool.read_meta("d").unwrap().ended_at.is_some());
        drop(tx);
        writer.join().unwrap();
    }

    /// R3-1: an `End` of an older generation cannot end the run that replaced
    /// it.
    #[test]
    fn a_deferred_end_of_an_older_generation_leaves_the_new_run_open() {
        let dir = tempfile::tempdir().unwrap();
        let spool = Spool::open(dir.path()).unwrap();
        let (tx, rx) = std::sync::mpsc::sync_channel(16);
        let writer = std::thread::spawn(move || writer_loop(rx));
        tx.send(begin_msg(&spool, "g", 1)).unwrap();
        tx.send(begin_msg(&spool, "g", 2)).unwrap();
        tx.send(Msg::End("g".into(), 1)).unwrap();
        assert!(flush_until(&tx, soon(2000)));
        assert!(spool.read_meta("g").unwrap().ended_at.is_none());
        tx.send(Msg::End("g".into(), 2)).unwrap();
        assert!(flush_until(&tx, soon(2000)));
        assert!(spool.read_meta("g").unwrap().ended_at.is_some());
        drop(tx);
        writer.join().unwrap();
    }

    /// R3-2: one retry pass has one small budget, however many ends wait.
    #[test]
    fn a_retry_pass_over_a_full_backlog_stays_within_its_budget() {
        let (tx, _rx) = std::sync::mpsc::sync_channel(1);
        tx.send(Msg::End("held".into(), 0)).unwrap();
        let pending = Mutex::new(VecDeque::new());
        for i in 0..PENDING_END_CAP {
            pending.lock().unwrap().push_back((format!("r{i}"), 1));
        }
        let started = Instant::now();
        retry_pending_end(&tx, &pending, Instant::now() + PENDING_END_BUDGET);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(pending.lock().unwrap().len(), PENDING_END_CAP);
        assert_eq!(pending.lock().unwrap().front().unwrap().0, "r0");
    }

    #[test]
    fn the_deferred_backlog_is_capped() {
        let pending = Mutex::new(VecDeque::new());
        for i in 0..PENDING_END_CAP + 3 {
            defer_end(&pending, &format!("r{i}"), 1);
        }
        let q = pending.lock().unwrap();
        assert_eq!(q.len(), PENDING_END_CAP);
        assert_eq!(q.front().unwrap().0, "r3");
    }

    #[tokio::test]
    async fn a_new_begin_supersedes_a_deferred_end_of_the_same_run() {
        let dir = tempfile::tempdir().unwrap();
        let ok = cfg("  otel: { export: [logs] }\n");
        let spec = LogsSpec {
            spool_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let s = LogShipSession::with_exporter(spec, None, "p", &ok).unwrap();
        defer_end(&capture_sink().pending_end, "begin-supersedes", 1);
        s.begin_run("begin-supersedes", Default::default());
        assert!(
            !capture_sink()
                .pending_end
                .lock()
                .unwrap()
                .iter()
                .any(|(r, _)| r == "begin-supersedes")
        );
        s.end_run("begin-supersedes");
    }
}
