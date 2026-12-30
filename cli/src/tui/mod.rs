//! Live terminal UI for `faucet run --tui` (#203, `cli-tui` feature).
//!
//! The pipeline is untouched: it emits the same `metrics` series it always
//! does, and the TUI samples the in-process Prometheus recorder's rendered
//! text a few times per second (read-only — zero hot-path impact) and draws
//! a full-screen [ratatui] view: per-invocation throughput, errors, DLQ
//! counts, bookmark age, and a live log pane. `q` (or `Ctrl-C`, which raw
//! mode delivers as a key event) cancels cooperatively via the executor's
//! [`CancellationToken`] — in-flight invocations stop at their next page
//! boundary and flush their sinks.
//!
//! Log handling: the normal stdout subscriber would corrupt the alternate
//! screen, so when a TUI session is detected at startup (`--tui` on a real
//! TTY), `run_main` routes the fmt subscriber into an in-memory ring
//! ([`log_buffer`]) that the TUI renders as its log pane. Lines are redacted
//! at capture with the same registry the stdout writer uses. On a non-TTY
//! (CI, pipes) the flag degrades to a plain run with a one-line notice.

pub mod view;

// The Prometheus recorder installer and the pure text sampler now live in the
// shared `livemetrics` module (reused by the `cli-progress` line); re-export
// them here so the TUI's `crate::tui::{metrics, setup_observability, …}` call
// sites are unchanged.
pub use crate::livemetrics::{self as metrics, install_metrics_recorder, setup_observability};

use faucet_core::CancellationToken;
use metrics_exporter_prometheus::PrometheusHandle;
use std::collections::VecDeque;
use std::io::{IsTerminal, Write as _};
use std::sync::{Arc, Mutex, OnceLock};

/// Ring-buffered log lines shared between the tracing subscriber (writer
/// side, installed in `run_main`) and the TUI (render side).
///
/// While the dashboard is not on screen the ring also **tees** every completed
/// line to a sink (stderr by default), so a run that never reaches the
/// dashboard (a topology run, a config error, a terminal that fails to
/// initialise) logs live like the plain subscriber (R200). The tee decision is
/// taken inside the same critical section as the ring push, so a line is either
/// teed *and* recorded or only recorded, never written to the terminal in the
/// gap around the alternate screen.
#[derive(Clone)]
pub struct LogBuffer {
    inner: Arc<Mutex<Ring>>,
    sink: Arc<Mutex<Box<dyn std::io::Write + Send>>>,
}

impl Default for LogBuffer {
    fn default() -> Self {
        Self::with_sink(Box::new(std::io::stderr()))
    }
}

struct Ring {
    /// Each line with whether it was teed live (an alternate-screen line the
    /// operator never saw is `false`, wherever later lines were teed).
    lines: VecDeque<(String, bool)>,
    /// Tee completed lines to the sink.
    passthrough: bool,
}

const LOG_BUFFER_CAP: usize = 200;

impl LogBuffer {
    /// A buffer whose tee writes to `sink` (tests; the default is stderr).
    pub fn with_sink(sink: Box<dyn std::io::Write + Send>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Ring {
                lines: VecDeque::new(),
                passthrough: false,
            })),
            sink: Arc::new(Mutex::new(sink)),
        }
    }

    /// Turn the live tee on or off. Off while the dashboard owns the screen.
    pub fn set_passthrough(&self, on: bool) {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .passthrough = on;
    }

    /// Append one already-formatted subscriber line (redacted at capture).
    pub fn push_line(&self, line: &str) {
        let line = crate::secrets::registry::redact(line).into_owned();
        let mut ring = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if ring.lines.len() == LOG_BUFFER_CAP {
            ring.lines.pop_front();
        }
        let streamed = ring.passthrough;
        if streamed {
            // Logging must never fail the run: a closed stderr is ignored.
            let mut sink = self.sink.lock().unwrap_or_else(|p| p.into_inner());
            let _ = writeln!(sink, "{line}");
            let _ = sink.flush();
        }
        ring.lines.push_back((line, streamed));
    }

    /// Snapshot the buffered lines (oldest first).
    pub fn snapshot(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .lines
            .iter()
            .map(|(line, _)| line.clone())
            .collect()
    }

    /// The last `max` lines that were never teed live (the failure replay:
    /// lines the operator already saw are not printed twice).
    pub fn unstreamed_tail(&self, max: usize) -> Vec<String> {
        let ring = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let unseen: Vec<String> = ring
            .lines
            .iter()
            .filter(|(_, streamed)| !streamed)
            .map(|(line, _)| line.clone())
            .collect();
        let start = unseen.len().saturating_sub(max);
        unseen[start..].to_vec()
    }
}

/// Line-splitting `io::Write` adapter for the tracing subscriber.
pub struct LogBufferWriter {
    buffer: LogBuffer,
    partial: String,
}

impl std::io::Write for LogBufferWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.partial.push_str(&String::from_utf8_lossy(buf));
        while let Some(at) = self.partial.find('\n') {
            let line: String = self.partial.drain(..=at).collect();
            let line = line.trim_end();
            if !line.is_empty() {
                self.buffer.push_line(line);
            }
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuffer {
    type Writer = LogBufferWriter;
    fn make_writer(&'a self) -> Self::Writer {
        LogBufferWriter {
            buffer: self.clone(),
            partial: String::new(),
        }
    }
}

/// The process-wide TUI log ring. Populated by `run_main` when it detects a
/// TUI session before installing the subscriber; read by the render loop.
static TUI_LOGS: OnceLock<LogBuffer> = OnceLock::new();

/// `--tui` was passed *and* stdout is a real terminal — the full-screen UI
/// applies. On a non-TTY the caller degrades to a plain run.
pub fn is_tui_session(tui_flag: bool) -> bool {
    tui_flag && std::io::stdout().is_terminal()
}

/// Install the ring-buffered tracing subscriber for a TUI session. Called by
/// `run_main` *instead of* the stdout subscriber, before any log line is
/// emitted. Returns the buffer for the render loop. The live tee starts **on**:
/// every path that never reaches the dashboard logs to stderr exactly like the
/// plain subscriber; `drive` turns it off while the dashboard is drawing.
pub fn install_tui_tracing(level: &str) -> LogBuffer {
    install_tui_tracing_with(level, crate::cli::LogFormat::Text)
}

/// [`install_tui_tracing`] with the process log format: under `--log-format
/// json` the ring (and so the tee) holds JSON objects, like the plain
/// subscriber (R203).
pub fn install_tui_tracing_with(level: &str, format: crate::cli::LogFormat) -> LogBuffer {
    use tracing_subscriber::EnvFilter;
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let buffer = TUI_LOGS.get_or_init(LogBuffer::default).clone();
    buffer.set_passthrough(true);
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(buffer.clone());
    let fmt = match format {
        crate::cli::LogFormat::Text => fmt.boxed(),
        crate::cli::LogFormat::Json => fmt
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_span_list(false)
            .boxed(),
    };
    let _ = tracing_subscriber::registry()
        .with(crate::trace_layer_slot())
        .with(filter)
        .with(fmt)
        .try_init();
    buffer
}

/// The TUI log ring, if `run_main` installed one this process.
pub fn log_buffer() -> Option<LogBuffer> {
    TUI_LOGS.get().cloned()
}

/// A scroll command for the invocation table (R204).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrollCmd {
    Up,
    Down,
    PageUp,
    PageDown,
    Home,
    End,
}

/// What one input poll found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputPoll {
    /// The user asked to cancel (`q` / `Ctrl-C`).
    pub cancel: bool,
    /// Scroll commands, in the order they arrived.
    pub scroll: Vec<ScrollCmd>,
    /// Reading input failed (a closed or broken terminal).
    pub failed: bool,
}

/// Source of user input — abstracted from crossterm so [`drive_loop`] is
/// testable against a scripted sequence.
pub trait CancelEvents {
    /// Drain any pending input; `true` when the user asked to cancel
    /// (`q` / `Ctrl-C`).
    fn cancel_requested(&mut self) -> bool;

    /// Drain pending input: cancel, scroll commands and input failures. The
    /// default reports only [`cancel_requested`](Self::cancel_requested), so an
    /// implementation that predates scrolling keeps working.
    fn poll(&mut self) -> InputPoll {
        InputPoll {
            cancel: self.cancel_requested(),
            ..InputPoll::default()
        }
    }
}

/// The real, non-blocking crossterm key poll.
struct CrosstermEvents;

impl CancelEvents for CrosstermEvents {
    fn cancel_requested(&mut self) -> bool {
        self.poll().cancel
    }

    fn poll(&mut self) -> InputPoll {
        drain_input(
            || ratatui::crossterm::event::poll(std::time::Duration::ZERO),
            ratatui::crossterm::event::read,
        )
    }
}

/// Fold one key press into `out`: `q` / `Ctrl-C` cancel, the arrow / vi / page
/// keys scroll, anything else is ignored.
fn apply_key(
    out: &mut InputPoll,
    code: ratatui::crossterm::event::KeyCode,
    modifiers: ratatui::crossterm::event::KeyModifiers,
) {
    use ratatui::crossterm::event::{KeyCode, KeyModifiers};
    let ctrl_c = code == KeyCode::Char('c') && modifiers.contains(KeyModifiers::CONTROL);
    match code {
        KeyCode::Char('q') => out.cancel = true,
        _ if ctrl_c => out.cancel = true,
        KeyCode::Up | KeyCode::Char('k') => out.scroll.push(ScrollCmd::Up),
        KeyCode::Down | KeyCode::Char('j') => out.scroll.push(ScrollCmd::Down),
        KeyCode::PageUp => out.scroll.push(ScrollCmd::PageUp),
        KeyCode::PageDown => out.scroll.push(ScrollCmd::PageDown),
        KeyCode::Home => out.scroll.push(ScrollCmd::Home),
        KeyCode::End => out.scroll.push(ScrollCmd::End),
        _ => {}
    }
}

/// Drain every pending terminal event through `has_event` / `read` (the
/// crossterm calls, or a script under test).
fn drain_input(
    mut has_event: impl FnMut() -> std::io::Result<bool>,
    mut read: impl FnMut() -> std::io::Result<ratatui::crossterm::event::Event>,
) -> InputPoll {
    use ratatui::crossterm::event::Event;
    let mut out = InputPoll::default();
    loop {
        match has_event() {
            Ok(true) => {}
            Ok(false) => break,
            Err(_) => {
                out.failed = true;
                break;
            }
        }
        match read() {
            Ok(Event::Key(key)) => apply_key(&mut out, key.code, key.modifiers),
            Ok(_) => {}
            Err(_) => {
                out.failed = true;
                break;
            }
        }
    }
    out
}

/// Restores the terminal (and re-enables the live log tee) on every exit of
/// [`drive`], a panic in the run included.
struct RestoreOnDrop {
    logs: Option<LogBuffer>,
    entered: bool,
}

impl RestoreOnDrop {
    fn restore(&mut self) {
        self.restore_with(ratatui::restore);
    }

    fn restore_with(&mut self, leave: impl FnOnce()) {
        if self.entered {
            self.entered = false;
            leave();
        }
        if let Some(logs) = &self.logs {
            logs.set_passthrough(true);
        }
    }
}

impl Drop for RestoreOnDrop {
    fn drop(&mut self) {
        self.restore();
    }
}

/// Open the terminal, or say why not. The seam [`drive`] initialises through,
/// so the failure path is testable.
///
/// `ratatui::try_init` enables raw mode before it enters the alternate screen,
/// so a failure part-way leaves the tty in raw mode (Ctrl-C no longer raises
/// SIGINT, log lines stair-step, the shell stays raw): `restore` always runs on
/// that path.
fn setup_terminal<T>(
    init: impl FnOnce() -> std::io::Result<T>,
    restore: impl FnOnce(),
) -> Option<T> {
    match init() {
        Ok(t) => Some(t),
        Err(e) => {
            restore();
            tracing::warn!(error = %e, "cannot initialise the terminal; running without the dashboard");
            None
        }
    }
}

/// Drive the run future under the full-screen TUI. Returns the run's result
/// after the terminal is restored. `cancel` is the token wired into
/// `ExecuteOptions.cancel`; `q` / `Ctrl-C` trigger it. A terminal that cannot
/// be opened, or that fails repeatedly while the run is going, degrades the run
/// to headless (logs to stderr) instead of leaving it blind or cancelling it.
pub async fn drive<T>(
    run: impl Future<Output = T>,
    pipeline: &str,
    handle: PrometheusHandle,
    cancel: CancellationToken,
) -> T {
    let logs = log_buffer().unwrap_or_default();
    // Nothing is teed once the alternate screen can be entered.
    logs.set_passthrough(false);
    // `ratatui::try_init` enters the alternate screen + raw mode and installs a
    // panic hook that restores the terminal before the default hook runs.
    let Some(mut terminal) = setup_terminal(ratatui::try_init, ratatui::restore) else {
        logs.set_passthrough(true);
        return run.await;
    };
    let mut guard = RestoreOnDrop {
        logs: Some(logs),
        entered: true,
    };
    let result = drive_loop_with(
        &mut terminal,
        CrosstermEvents,
        run,
        pipeline,
        handle,
        cancel,
        std::time::Duration::from_millis(250),
        || guard.restore(),
    )
    .await;
    guard.restore();
    result
}

/// Consecutive failed polls or draws after which the dashboard is abandoned.
const DEGRADE_AFTER: u32 = 3;

/// The render/cancel loop behind [`drive`], generic over the terminal
/// backend and the event source so it runs headless under test.
pub async fn drive_loop<B, E, T>(
    terminal: &mut ratatui::Terminal<B>,
    events: E,
    run: impl Future<Output = T>,
    pipeline: &str,
    handle: PrometheusHandle,
    cancel: CancellationToken,
    tick: std::time::Duration,
) -> T
where
    B: ratatui::backend::Backend,
    E: CancelEvents,
{
    drive_loop_with(terminal, events, run, pipeline, handle, cancel, tick, || {}).await
}

/// [`drive_loop`] with a hook run once when the dashboard is abandoned
/// (the real terminal is restored there).
#[allow(clippy::too_many_arguments)]
pub async fn drive_loop_with<B, E, T>(
    terminal: &mut ratatui::Terminal<B>,
    mut events: E,
    run: impl Future<Output = T>,
    pipeline: &str,
    handle: PrometheusHandle,
    cancel: CancellationToken,
    tick: std::time::Duration,
    on_degrade: impl FnOnce(),
) -> T
where
    B: ratatui::backend::Backend,
    E: CancelEvents,
{
    let started = std::time::Instant::now();
    let mut sampler = metrics::Sampler::new(pipeline);
    let logs = log_buffer().unwrap_or_default();
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut view_state = view::ViewState::default();
    let mut consecutive_failures = 0u32;

    tokio::pin!(run);
    loop {
        tokio::select! {
            biased;
            result = &mut run => break result,
            _ = interval.tick() => {
                let input = events.poll();
                if input.cancel {
                    cancel.cancel();
                }
                handle.run_upkeep();
                let model = sampler.observe(&handle.render(), started.elapsed());
                for cmd in &input.scroll {
                    view_state = view::apply_scroll(
                        view_state,
                        *cmd,
                        model.rows.len(),
                        view_state.visible,
                    );
                }
                let log_lines = logs.snapshot();
                let cancelling = cancel.is_cancelled();
                let drawn = terminal.draw(|frame| {
                    view::draw_with(
                        frame,
                        pipeline,
                        &model,
                        started.elapsed(),
                        &log_lines,
                        cancelling,
                        &mut view_state,
                    );
                });
                if input.failed || drawn.is_err() {
                    consecutive_failures += 1;
                } else {
                    consecutive_failures = 0;
                }
                if consecutive_failures >= DEGRADE_AFTER {
                    on_degrade();
                    logs.set_passthrough(true);
                    tracing::warn!(
                        "terminal unusable; continuing the run without the dashboard \
                         (Ctrl-C / SIGTERM still stop it)"
                    );
                    break (&mut run).await;
                }
            }
        }
    }
}

/// Flush the tail of the buffered log ring to stderr — called after terminal
/// restore when the run failed, so the operator keeps the context that was
/// on screen. Lines already teed live (before the dashboard started or after
/// it was abandoned) are not repeated.
pub fn flush_logs_to_stderr(max_lines: usize) {
    if let Some(buffer) = log_buffer() {
        for line in buffer.unstreamed_tail(max_lines) {
            eprintln!("{line}");
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn log_buffer_caps_and_orders_lines() {
        let buffer = LogBuffer::default();
        for i in 0..(LOG_BUFFER_CAP + 10) {
            buffer.push_line(&format!("line {i}"));
        }
        let snap = buffer.snapshot();
        assert_eq!(snap.len(), LOG_BUFFER_CAP);
        assert_eq!(snap.first().unwrap(), "line 10");
        assert_eq!(
            snap.last().unwrap(),
            &format!("line {}", LOG_BUFFER_CAP + 9)
        );
    }

    #[test]
    fn writer_splits_lines_and_keeps_partials() {
        let buffer = LogBuffer::default();
        let mut writer = LogBufferWriter {
            buffer: buffer.clone(),
            partial: String::new(),
        };
        writer.write_all(b"first line\nsecond ").unwrap();
        writer.write_all(b"half\ntrailing").unwrap();
        let snap = buffer.snapshot();
        assert_eq!(
            snap,
            vec!["first line".to_string(), "second half".to_string()]
        );
    }

    #[test]
    fn log_lines_are_redacted_at_capture() {
        crate::secrets::registry::register("tui-secret-value");
        let buffer = LogBuffer::default();
        buffer.push_line("token is tui-secret-value here");
        let snap = buffer.snapshot();
        assert!(!snap[0].contains("tui-secret-value"), "got: {}", snap[0]);
    }

    #[test]
    fn non_tty_is_not_a_tui_session() {
        // Test harnesses never run on a TTY stdout, so the flag alone must
        // not start a session — this is the CI/pipe fallback contract.
        assert!(!is_tui_session(true) || std::io::stdout().is_terminal());
        assert!(!is_tui_session(false));
    }

    /// Scripted event source: yields `true` once at the configured tick.
    struct ScriptedEvents {
        cancel_on_call: usize,
        calls: usize,
    }

    impl CancelEvents for ScriptedEvents {
        fn cancel_requested(&mut self) -> bool {
            self.calls += 1;
            self.calls == self.cancel_on_call
        }
    }

    /// Never cancels.
    struct NoEvents;
    impl CancelEvents for NoEvents {
        fn cancel_requested(&mut self) -> bool {
            false
        }
    }

    fn test_terminal() -> ratatui::Terminal<ratatui::backend::TestBackend> {
        ratatui::Terminal::new(ratatui::backend::TestBackend::new(100, 24)).expect("terminal")
    }

    fn recorder_handle() -> PrometheusHandle {
        // The process-global recorder slot may be taken by any other test in
        // this binary; install_metrics_recorder tolerates that and hands back
        // a usable handle either way.
        install_metrics_recorder(None).expect("recorder")
    }

    #[tokio::test(start_paused = true)]
    async fn drive_loop_ticks_render_and_exit_on_run_completion() {
        let mut terminal = test_terminal();
        let cancel = CancellationToken::new();
        let result = drive_loop(
            &mut terminal,
            NoEvents,
            async {
                tokio::time::sleep(std::time::Duration::from_millis(320)).await;
                42
            },
            "loop-pipeline",
            recorder_handle(),
            cancel.clone(),
            std::time::Duration::from_millis(100),
        )
        .await;
        assert_eq!(result, 42);
        assert!(!cancel.is_cancelled());
        // At least one tick rendered the header into the test buffer.
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("faucet run · loop-pipeline"), "{text}");
    }

    #[tokio::test(start_paused = true)]
    async fn drive_loop_fires_the_cancel_token_on_user_request() {
        let mut terminal = test_terminal();
        let cancel = CancellationToken::new();
        let run_cancel = cancel.clone();
        let result = drive_loop(
            &mut terminal,
            ScriptedEvents {
                cancel_on_call: 2,
                calls: 0,
            },
            async move {
                // A cooperative pipeline: winds down when cancelled.
                run_cancel.cancelled().await;
                "cancelled"
            },
            "loop-pipeline",
            recorder_handle(),
            cancel.clone(),
            std::time::Duration::from_millis(50),
        )
        .await;
        assert_eq!(result, "cancelled");
        assert!(cancel.is_cancelled());
        // The frame after the cancel shows the banner.
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("cancelling…"), "{text}");
    }

    #[test]
    fn flush_logs_to_stderr_replays_the_tail() {
        let buffer = install_tui_tracing("info");
        buffer.push_line("tail line A");
        buffer.push_line("tail line B");
        // Covers the ring lookup + tail slicing; output goes to stderr.
        flush_logs_to_stderr(1);
        flush_logs_to_stderr(1000);
    }

    /// A shared in-memory sink for the tee.
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl Capture {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    #[test]
    fn passthrough_tees_redacted_lines_only_while_on() {
        crate::secrets::registry::register("tee-secret-value");
        let sink = Capture::default();
        let buffer = LogBuffer::with_sink(Box::new(sink.clone()));
        buffer.push_line("recorded only");
        assert_eq!(sink.text(), "", "off by default for a bare buffer");
        buffer.set_passthrough(true);
        buffer.push_line("teed tee-secret-value line");
        assert!(sink.text().contains("teed"), "{}", sink.text());
        assert!(!sink.text().contains("tee-secret-value"), "{}", sink.text());
        buffer.set_passthrough(false);
        buffer.push_line("after the flag cleared");
        assert!(!sink.text().contains("after the flag"), "{}", sink.text());
        assert_eq!(
            buffer.snapshot().len(),
            3,
            "every line is recorded either way"
        );
    }

    /// A line teed live is not replayed after a failed dashboard run; lines
    /// recorded only during the dashboard are (R200).
    #[test]
    fn failure_replay_skips_lines_already_streamed() {
        let sink = Capture::default();
        let buffer = LogBuffer::with_sink(Box::new(sink.clone()));
        buffer.set_passthrough(true);
        for i in 0..10 {
            buffer.push_line(&format!("live {i}"));
        }
        buffer.set_passthrough(false);
        for i in 0..5 {
            buffer.push_line(&format!("dash {i}"));
        }
        let replay = buffer.unstreamed_tail(25);
        assert_eq!(
            replay,
            (0..5).map(|i| format!("dash {i}")).collect::<Vec<_>>()
        );
        assert_eq!(buffer.unstreamed_tail(2), vec!["dash 3", "dash 4"]);
        assert_eq!(sink.text().lines().count(), 10);
    }

    #[test]
    fn replay_accounts_for_lines_evicted_from_the_ring() {
        let buffer = LogBuffer::with_sink(Box::new(Capture::default()));
        buffer.set_passthrough(true);
        buffer.push_line("early");
        buffer.set_passthrough(false);
        for i in 0..(LOG_BUFFER_CAP + 5) {
            buffer.push_line(&format!("l{i}"));
        }
        // "early" was evicted; every remaining line is unstreamed.
        assert_eq!(buffer.unstreamed_tail(1000).len(), LOG_BUFFER_CAP);
    }

    /// Concurrent writers against a clearing flag never tee a line after the
    /// flag cleared: the decision is inside the ring's critical section.
    #[test]
    fn no_line_is_teed_after_the_flag_cleared() {
        let sink = Capture::default();
        let buffer = LogBuffer::with_sink(Box::new(sink.clone()));
        buffer.set_passthrough(true);
        let writers: Vec<_> = (0..4)
            .map(|t| {
                let b = buffer.clone();
                std::thread::spawn(move || {
                    for i in 0..200 {
                        b.push_line(&format!("t{t}-{i}"));
                    }
                })
            })
            .collect();
        std::thread::sleep(std::time::Duration::from_millis(1));
        buffer.set_passthrough(false);
        let teed_at_clear = sink.text().lines().count();
        for w in writers {
            w.join().unwrap();
        }
        assert_eq!(sink.text().lines().count(), teed_at_clear);
    }

    #[test]
    fn a_closed_sink_never_fails_logging() {
        struct Closed;
        impl std::io::Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
        }
        let buffer = LogBuffer::with_sink(Box::new(Closed));
        buffer.set_passthrough(true);
        buffer.push_line("still recorded");
        assert_eq!(buffer.snapshot(), vec!["still recorded"]);
    }

    /// Under `--log-format json` the tee holds JSON objects (R203).
    #[test]
    fn json_lines_are_teed_as_json() {
        let sink = Capture::default();
        let buffer = LogBuffer::with_sink(Box::new(sink.clone()));
        buffer.set_passthrough(true);
        buffer.push_line(r#"{"level":"INFO","message":"hello"}"#);
        let line = sink.text();
        let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(v["message"], "hello");
    }

    #[test]
    fn setup_terminal_reports_an_init_failure_as_none() {
        assert_eq!(
            setup_terminal(|| Ok::<_, std::io::Error>(7), || {}),
            Some(7)
        );
        let none: Option<u8> = setup_terminal(|| Err(std::io::Error::other("no tty")), || {});
        assert!(none.is_none());
    }

    /// A failed init (raw mode already on, alternate screen refused) restores
    /// the terminal; a successful one does not.
    #[test]
    fn a_failed_terminal_init_restores_the_terminal() {
        let restored = std::cell::Cell::new(0);
        let none: Option<u8> = setup_terminal(
            || Err(std::io::Error::other("alternate screen refused")),
            || restored.set(restored.get() + 1),
        );
        assert!(none.is_none());
        assert_eq!(restored.get(), 1);
        let some = setup_terminal(|| Ok::<_, std::io::Error>(1), || restored.set(99));
        assert_eq!(some, Some(1));
        assert_eq!(restored.get(), 1, "no restore after a good init");
    }

    /// The marker is per line: a dashboard-period line before a teed one is
    /// still replayed after a failure (the degrade teed a later line).
    #[test]
    fn failure_replay_keeps_dashboard_lines_recorded_before_a_teed_line() {
        let sink = Capture::default();
        let buffer = LogBuffer::with_sink(Box::new(sink.clone()));
        buffer.push_line("dash 1");
        buffer.push_line("dash 2");
        buffer.set_passthrough(true);
        buffer.push_line("teed after the degrade");
        buffer.set_passthrough(false);
        buffer.push_line("dash 3");
        assert_eq!(
            buffer.unstreamed_tail(25),
            vec!["dash 1", "dash 2", "dash 3"]
        );
        assert_eq!(sink.text().lines().count(), 1);
    }

    /// A scripted source whose polls fail.
    struct FailingInput;
    impl CancelEvents for FailingInput {
        fn cancel_requested(&mut self) -> bool {
            false
        }
        fn poll(&mut self) -> InputPoll {
            InputPoll {
                failed: true,
                ..InputPoll::default()
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn persistent_input_failure_degrades_to_headless_without_cancelling() {
        let mut terminal = test_terminal();
        let cancel = CancellationToken::new();
        let degraded = std::sync::atomic::AtomicUsize::new(0);
        let result = drive_loop_with(
            &mut terminal,
            FailingInput,
            async {
                tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                "finished"
            },
            "degrade",
            recorder_handle(),
            cancel.clone(),
            std::time::Duration::from_millis(100),
            || {
                degraded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        )
        .await;
        assert_eq!(result, "finished", "the run completes after degrading");
        assert_eq!(degraded.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(
            !cancel.is_cancelled(),
            "a cosmetic failure never cancels the run"
        );
    }

    /// A single failed poll is tolerated: the counter resets on success.
    struct FlakyInput(usize);
    impl CancelEvents for FlakyInput {
        fn cancel_requested(&mut self) -> bool {
            false
        }
        fn poll(&mut self) -> InputPoll {
            self.0 += 1;
            InputPoll {
                failed: self.0 % 3 == 1,
                ..InputPoll::default()
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_occasional_failure_does_not_degrade() {
        let mut terminal = test_terminal();
        let degraded = std::sync::atomic::AtomicUsize::new(0);
        drive_loop_with(
            &mut terminal,
            FlakyInput(0),
            async {
                tokio::time::sleep(std::time::Duration::from_millis(900)).await;
            },
            "flaky",
            recorder_handle(),
            CancellationToken::new(),
            std::time::Duration::from_millis(100),
            || {
                degraded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        )
        .await;
        assert_eq!(degraded.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A backend whose draws fail on demand.
    struct Flaky {
        inner: ratatui::backend::TestBackend,
        fail: Arc<std::sync::atomic::AtomicBool>,
    }
    impl ratatui::backend::Backend for Flaky {
        type Error = std::io::Error;
        fn draw<'a, I>(&mut self, content: I) -> Result<(), Self::Error>
        where
            I: Iterator<Item = (u16, u16, &'a ratatui::buffer::Cell)>,
        {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(std::io::Error::other("tty gone"));
            }
            self.inner.draw(content).map_err(|e| match e {})
        }
        fn hide_cursor(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn show_cursor(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn get_cursor_position(&mut self) -> Result<ratatui::layout::Position, Self::Error> {
            Ok(ratatui::layout::Position::new(0, 0))
        }
        fn set_cursor_position<P: Into<ratatui::layout::Position>>(
            &mut self,
            _: P,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn clear(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn clear_region(&mut self, _: ratatui::backend::ClearType) -> Result<(), Self::Error> {
            Ok(())
        }
        fn size(&self) -> Result<ratatui::layout::Size, Self::Error> {
            Ok(ratatui::layout::Size::new(100, 24))
        }
        fn window_size(&mut self) -> Result<ratatui::backend::WindowSize, Self::Error> {
            Ok(ratatui::backend::WindowSize {
                columns_rows: ratatui::layout::Size::new(100, 24),
                pixels: ratatui::layout::Size::new(0, 0),
            })
        }
        fn flush(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_draw_failures_degrade_the_loop() {
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut terminal = ratatui::Terminal::new(Flaky {
            inner: ratatui::backend::TestBackend::new(100, 24),
            fail: fail.clone(),
        })
        .expect("terminal");
        let degraded = std::sync::atomic::AtomicUsize::new(0);
        let result = drive_loop_with(
            &mut terminal,
            NoEvents,
            async {
                tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                1
            },
            "draw-fail",
            recorder_handle(),
            CancellationToken::new(),
            std::time::Duration::from_millis(100),
            || {
                degraded.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            },
        )
        .await;
        assert_eq!(result, 1);
        assert_eq!(degraded.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// Scroll commands from the input reach the table: the loop renders the
    /// row the user scrolled to.
    struct ScrollOnce(bool);
    impl CancelEvents for ScrollOnce {
        fn cancel_requested(&mut self) -> bool {
            false
        }
        fn poll(&mut self) -> InputPoll {
            let first = !self.0;
            self.0 = true;
            InputPoll {
                scroll: if first {
                    vec![ScrollCmd::Down; 3]
                } else {
                    Vec::new()
                },
                ..InputPoll::default()
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_default_poll_wraps_cancel_requested() {
        let mut ev = ScriptedEvents {
            cancel_on_call: 1,
            calls: 0,
        };
        assert!(ev.poll().cancel);
        assert!(!ev.poll().cancel);
        let _ = ScrollOnce(false).poll();
    }

    // ── #1168 coverage: input, restore and the non-tty start ─────────────

    fn key(
        code: ratatui::crossterm::event::KeyCode,
        modifiers: ratatui::crossterm::event::KeyModifiers,
    ) -> ratatui::crossterm::event::Event {
        ratatui::crossterm::event::Event::Key(ratatui::crossterm::event::KeyEvent::new(
            code, modifiers,
        ))
    }

    #[test]
    fn keys_map_to_cancel_and_scroll_commands() {
        use ratatui::crossterm::event::{KeyCode, KeyModifiers};
        let none = KeyModifiers::NONE;
        let mut out = InputPoll::default();
        for code in [
            KeyCode::Up,
            KeyCode::Char('k'),
            KeyCode::Down,
            KeyCode::Char('j'),
            KeyCode::PageUp,
            KeyCode::PageDown,
            KeyCode::Home,
            KeyCode::End,
            KeyCode::Char('x'),
        ] {
            apply_key(&mut out, code, none);
        }
        assert_eq!(
            out.scroll,
            vec![
                ScrollCmd::Up,
                ScrollCmd::Up,
                ScrollCmd::Down,
                ScrollCmd::Down,
                ScrollCmd::PageUp,
                ScrollCmd::PageDown,
                ScrollCmd::Home,
                ScrollCmd::End,
            ]
        );
        assert!(!out.cancel);
        let mut q = InputPoll::default();
        apply_key(&mut q, KeyCode::Char('q'), none);
        assert!(q.cancel);
        let mut c = InputPoll::default();
        apply_key(&mut c, KeyCode::Char('c'), none);
        assert!(!c.cancel, "a bare c does not cancel");
        apply_key(&mut c, KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert!(c.cancel, "Ctrl-C cancels");
    }

    #[test]
    fn draining_input_collects_keys_until_the_queue_is_empty() {
        use ratatui::crossterm::event::{KeyCode, KeyModifiers};
        let mut script = vec![
            key(KeyCode::Down, KeyModifiers::NONE),
            ratatui::crossterm::event::Event::FocusGained,
            key(KeyCode::Char('q'), KeyModifiers::NONE),
        ]
        .into_iter();
        let remaining = std::cell::Cell::new(3);
        let out = drain_input(
            || Ok(remaining.get() > 0),
            || {
                remaining.set(remaining.get() - 1);
                Ok(script.next().unwrap())
            },
        );
        assert_eq!(out.scroll, vec![ScrollCmd::Down]);
        assert!(out.cancel && !out.failed);
    }

    #[test]
    fn a_failing_poll_or_read_marks_the_input_failed() {
        let polled = drain_input(|| Err(std::io::Error::other("closed")), || unreachable!());
        assert!(polled.failed && !polled.cancel);
        let read = drain_input(
            || Ok(true),
            || Err(std::io::Error::other("broken terminal")),
        );
        assert!(read.failed);
    }

    #[test]
    fn restore_leaves_the_screen_once_and_turns_the_tee_back_on() {
        let sink = Capture::default();
        let logs = LogBuffer::with_sink(Box::new(sink.clone()));
        logs.set_passthrough(false);
        let mut guard = RestoreOnDrop {
            logs: Some(logs.clone()),
            entered: true,
        };
        let left = std::cell::Cell::new(0);
        guard.restore_with(|| left.set(left.get() + 1));
        guard.restore_with(|| left.set(left.get() + 1));
        assert_eq!(left.get(), 1, "the terminal is left exactly once");
        logs.push_line("teed again");
        assert!(sink.text().contains("teed again"), "{}", sink.text());
        // Dropping a guard that never entered only re-enables the tee.
        logs.set_passthrough(false);
        drop(RestoreOnDrop {
            logs: Some(logs.clone()),
            entered: false,
        });
        logs.push_line("after drop");
        assert!(sink.text().contains("after drop"), "{}", sink.text());
    }

    #[tokio::test]
    async fn drive_returns_the_runs_result_whether_or_not_a_terminal_opens() {
        let out = drive(
            async { 5 },
            "no-tty",
            recorder_handle(),
            CancellationToken::new(),
        )
        .await;
        assert_eq!(out, 5);
    }

    #[test]
    fn the_json_subscriber_installs_a_ring() {
        let buffer = install_tui_tracing_with("info", crate::cli::LogFormat::Json);
        buffer.push_line("{\"json\":true}");
        assert!(buffer.snapshot().iter().any(|l| l.contains("json")));
    }

    #[tokio::test(start_paused = true)]
    async fn scroll_commands_from_the_input_are_applied_by_the_loop() {
        let mut terminal = test_terminal();
        let result = drive_loop(
            &mut terminal,
            ScrollOnce(false),
            async {
                tokio::time::sleep(std::time::Duration::from_millis(320)).await;
                9
            },
            "scrolling",
            recorder_handle(),
            CancellationToken::new(),
            std::time::Duration::from_millis(100),
        )
        .await;
        assert_eq!(result, 9);
        let text: String = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains("faucet run · scrolling"), "{text}");
    }
}
