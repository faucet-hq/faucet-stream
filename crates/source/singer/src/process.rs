//! Tap subprocess runner: spawn, stream stdout as parsed messages over a
//! **bounded** channel (backpressure), drain stderr into `tracing`, and always
//! reap the child (SIGTERM → grace → SIGKILL on the paths we control;
//! `kill_on_drop` is the backstop for an abrupt drop/cancel).

use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use faucet_core::{FaucetError, Value};
use tokio::io::BufReader;
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::config::SingerSourceConfig;
use crate::message::SingerMessage;
use faucet_common_singer::{LineError, parse_tap_line};

/// Bounded channel capacity between the stdout reader task and the stream. This
/// is the backpressure knob: the reader blocks on a full channel, which in turn
/// blocks reading the tap's stdout, so memory stays bounded regardless of how
/// fast the tap produces.
const CHANNEL_CAPACITY: usize = 256;

/// How many trailing stderr lines to retain for the failure message.
const STDERR_TAIL_LINES: usize = 20;

/// How long an exited tap's stderr reader may take to read what the tap wrote
/// before it exited, so a failure message carries the tap's last lines. Bounded:
/// a grandchild that inherited stderr can keep the pipe open.
const STDERR_DRAIN: Duration = Duration::from_secs(1);

/// Grace period between SIGTERM and SIGKILL on a controlled shutdown.
const SIGTERM_GRACE: Duration = Duration::from_secs(5);

/// One item read from the tap's stdout: a parsed message, or a malformed line
/// (the caller applies the [`MalformedPolicy`](crate::config::MalformedPolicy)).
pub enum Line {
    Parsed(SingerMessage),
    Malformed(String),
    /// A `RECORD` / `STATE` / `SCHEMA` message that cannot be read (always
    /// fatal: skipping it would lose a row or a checkpoint).
    Broken {
        message_type: Option<String>,
        reason: String,
    },
    /// A line longer than `max_line_bytes`; reading stops (always fatal).
    Overlong(usize),
}

/// Outcome of a single [`TapProcess::recv`] call.
pub enum Recv {
    /// A line was read.
    Line(Line),
    /// The tap closed stdout (end of stream).
    Eof,
    /// No line arrived within the configured idle timeout.
    IdleTimeout,
}

/// Conservative secret redactor, re-exported from [`faucet_common_singer`].
pub use faucet_common_singer::Redactor;

/// A running tap process and its stdout message channel.
pub struct TapProcess {
    child: Child,
    pid: Option<u32>,
    rx: mpsc::Receiver<Line>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    // Temp files kept alive for the process lifetime; deleted on drop.
    _temp_files: Vec<tempfile::NamedTempFile>,
    _reader: JoinHandle<()>,
    stderr_task: Option<JoinHandle<()>>,
}

impl TapProcess {
    /// Spawn the tap with `--config` (and optionally `--catalog` / `--state`).
    ///
    /// `start_state` is the resume bookmark loaded from the state store (the
    /// STATE `value` blob), materialized to a `state.json` and passed as
    /// `--state` when present.
    ///
    /// An `ETXTBSY` retry blocks the thread for at most 150 ms; async callers
    /// use [`spawn_in`](Self::spawn_in).
    pub fn spawn(
        cfg: &SingerSourceConfig,
        start_state: Option<&Value>,
    ) -> Result<Self, FaucetError> {
        let (mut command, temp_files, redactor) = Self::command(cfg, start_state)?;
        let child = faucet_common_singer::spawn_command(&mut command);
        Self::start(cfg, child, temp_files, redactor)
    }

    /// [`spawn`](Self::spawn) without blocking the thread: an `ETXTBSY` retry
    /// waits through `calls`, so the run's cancel token or deadline ends it
    /// (#880).
    pub async fn spawn_in(
        cfg: &SingerSourceConfig,
        start_state: Option<&Value>,
        calls: &faucet_core::CallContext,
    ) -> Result<Self, FaucetError> {
        let (mut command, temp_files, redactor) = Self::command(cfg, start_state)?;
        let child = faucet_common_singer::spawn_command_in(&mut command, calls).await;
        Self::start(cfg, child, temp_files, redactor)
    }

    fn command(
        cfg: &SingerSourceConfig,
        start_state: Option<&Value>,
    ) -> Result<(Command, Vec<tempfile::NamedTempFile>, Redactor), FaucetError> {
        let redactor = Redactor::from_config(&cfg.tap_config);
        let mut temp_files = Vec::new();

        let config_path = write_temp("config", &cfg.tap_config)?;
        let mut command = Command::new(&cfg.executable);
        command.arg("--config").arg(config_path.path());
        temp_files.push(config_path);

        if let Some(catalog) = &cfg.catalog {
            let catalog_path = write_temp("catalog", catalog)?;
            command.arg("--catalog").arg(catalog_path.path());
            temp_files.push(catalog_path);
        }

        if let Some(state) = start_state {
            let state_path = write_temp("state", state)?;
            command.arg("--state").arg(state_path.path());
            temp_files.push(state_path);
        }

        command.args(&cfg.args);
        if let Some(env) = cfg.inherit_env.from_process() {
            command.env_clear().envs(env);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        tracing::debug!(
            executable = %cfg.executable,
            stream = %cfg.stream,
            "spawning singer tap"
        );
        Ok((command, temp_files, redactor))
    }

    fn start(
        cfg: &SingerSourceConfig,
        child: std::io::Result<Child>,
        temp_files: Vec<tempfile::NamedTempFile>,
        redactor: Redactor,
    ) -> Result<Self, FaucetError> {
        let mut child = child.map_err(|e| {
            FaucetError::Source(format!(
                "failed to spawn tap '{}': {}",
                redactor.redact(&cfg.executable),
                e
            ))
        })?;
        let pid = child.id();

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| FaucetError::Source("tap stdout not captured".into()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| FaucetError::Source("tap stderr not captured".into()))?;

        let (tx, rx) = mpsc::channel::<Line>(CHANNEL_CAPACITY);
        let non_finite = faucet_core::fidelity::NonFiniteCounter::current();
        let policy_reader = {
            let tx = tx.clone();
            let max_line = cfg.max_line_bytes;
            tokio::spawn(async move {
                let mut reader = BufReader::new(stdout);
                loop {
                    match faucet_common_singer::read_capped_singer_line(&mut reader, max_line).await
                    {
                        Ok(faucet_common_singer::SingerLine::TooLong) => {
                            let _ = tx.send(Line::Overlong(max_line)).await;
                            break;
                        }
                        Ok(faucet_common_singer::SingerLine::Line(line)) => {
                            let parsed = faucet_core::fidelity::propagate(&non_finite, || {
                                parse_tap_line(&line)
                            });
                            let item = match parsed {
                                Ok(msg) => Line::Parsed(msg),
                                Err(LineError::Broken {
                                    message_type,
                                    reason,
                                }) => Line::Broken {
                                    message_type,
                                    reason,
                                },
                                Err(e) => Line::Malformed(e.to_string()),
                            };
                            // `send().await` blocks on a full channel — this is
                            // the backpressure that bounds memory.
                            if tx.send(item).await.is_err() {
                                break; // consumer gone
                            }
                        }
                        Ok(faucet_common_singer::SingerLine::Eof) => break,
                        // A JSON-looking line that is not UTF-8 was a message
                        // faucet cannot read: stop before a later STATE
                        // checkpoints past it (R242). Other bytes are noise.
                        Ok(faucet_common_singer::SingerLine::NotUtf8 { json_like, reason }) => {
                            let item = if json_like {
                                Line::Broken {
                                    message_type: None,
                                    reason,
                                }
                            } else {
                                Line::Malformed(reason)
                            };
                            if tx.send(item).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx
                                .send(Line::Malformed(format!("stdout read error: {e}")))
                                .await;
                            break;
                        }
                    }
                }
            })
        };
        drop(tx);

        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_TAIL_LINES)));
        let stderr_task = {
            let stderr_tail = Arc::clone(&stderr_tail);
            let redactor = redactor.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr);
                while let Ok(Some(line)) = faucet_common_singer::read_log_line(
                    &mut reader,
                    faucet_common_singer::MAX_LOG_LINE_BYTES,
                )
                .await
                {
                    let redacted = redactor.redact(&line);
                    tracing::debug!(target: "faucet_source_singer::tap", "{redacted}");
                    let mut tail = stderr_tail.lock().unwrap();
                    if tail.len() == STDERR_TAIL_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(redacted);
                }
            })
        };

        Ok(Self {
            child,
            pid,
            rx,
            stderr_tail,
            _temp_files: temp_files,
            _reader: policy_reader,
            stderr_task: Some(stderr_task),
        })
    }

    /// The next stdout line if one is already waiting, without waiting:
    /// `None` when the channel is empty. A disconnected channel is [`Recv::Eof`].
    pub fn try_recv(&mut self) -> Option<Recv> {
        match self.rx.try_recv() {
            Ok(line) => Some(Recv::Line(line)),
            Err(mpsc::error::TryRecvError::Empty) => None,
            Err(mpsc::error::TryRecvError::Disconnected) => Some(Recv::Eof),
        }
    }

    /// Receive the next stdout line, honoring the optional idle timeout.
    pub async fn recv(&mut self, idle_timeout: Option<Duration>) -> Recv {
        match idle_timeout {
            Some(timeout) => match tokio::time::timeout(timeout, self.rx.recv()).await {
                Ok(Some(line)) => Recv::Line(line),
                Ok(None) => Recv::Eof,
                Err(_) => Recv::IdleTimeout,
            },
            None => match self.rx.recv().await {
                Some(line) => Recv::Line(line),
                None => Recv::Eof,
            },
        }
    }

    /// Let the stderr reader take what the exited tap wrote (up to
    /// [`STDERR_DRAIN`]). The exit can be seen before the reader has read the
    /// pipe, and the failure message would then miss the tap's last lines.
    async fn drain_stderr(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            // A reader still running at the bound is detached, not aborted.
            let _ = tokio::time::timeout(STDERR_DRAIN, task).await;
        }
    }

    /// The trailing stderr lines (already redacted), newest last.
    pub fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .unwrap()
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Gracefully stop the tap (SIGTERM → grace → SIGKILL) and reap it, then
    /// return an error if it exited non-zero. Idempotent-ish: safe to call once
    /// on the normal EOF path or the idle-timeout path.
    pub async fn shutdown_and_check(&mut self) -> Result<(), FaucetError> {
        let status = self.terminate().await;
        if !matches!(&status, Ok(s) if s.success()) {
            self.drain_stderr().await;
        }
        match status {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(FaucetError::Source(format!(
                "tap exited with status {}; last stderr:\n{}",
                status,
                self.stderr_tail()
            ))),
            Err(e) => Err(FaucetError::Source(format!(
                "failed to reap tap: {e}; last stderr:\n{}",
                self.stderr_tail()
            ))),
        }
    }

    /// After the tap closed its stdout: wait up to `timeout` for it to exit on
    /// its own (it may still be cleaning up — it is not signalled), then check
    /// its status. A tap still running at the deadline is terminated and the
    /// run fails; this never reports success for a tap that had to be killed
    /// (R246).
    pub async fn finish_after_eof(&mut self, timeout: Duration) -> Result<(), FaucetError> {
        match tokio::time::timeout(timeout, self.child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(status)) => {
                self.drain_stderr().await;
                Err(FaucetError::Source(format!(
                    "tap exited with status {}; last stderr:\n{}",
                    status,
                    self.stderr_tail()
                )))
            }
            Ok(Err(e)) => Err(FaucetError::Source(format!(
                "failed to reap tap: {e}; last stderr:\n{}",
                self.stderr_tail()
            ))),
            Err(_) => {
                let tail = self.stderr_tail();
                self.shutdown().await;
                Err(FaucetError::Source(format!(
                    "tap did not exit within {}s after closing stdout (exit_timeout_secs); \
                     last stderr:\n{tail}",
                    timeout.as_secs()
                )))
            }
        }
    }

    /// Terminate and reap the tap, ignoring its exit status. Used on the error
    /// paths (idle timeout, malformed-fail) where the failure reason is already
    /// known and the exit code is irrelevant.
    pub async fn shutdown(&mut self) {
        let _ = self.terminate().await;
    }

    /// SIGTERM → grace → SIGKILL, then reap. Returns the final exit status.
    #[allow(unsafe_code)] // sends SIGTERM to the child process
    async fn terminate(&mut self) -> std::io::Result<std::process::ExitStatus> {
        if let Ok(Some(status)) = self.child.try_wait() {
            return Ok(status); // already exited
        }
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            // SAFETY: pid is this child's pid; SIGTERM is a defined signal.
            unsafe {
                libc::kill(pid as i32, libc::SIGTERM);
            }
        }
        #[cfg(not(unix))]
        let _ = self.pid; // silence unused on non-unix
        match tokio::time::timeout(SIGTERM_GRACE, self.child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                tracing::warn!("tap did not exit within grace period; sending SIGKILL");
                let _ = self.child.start_kill();
                self.child.wait().await
            }
        }
    }
}

/// Write `value` as JSON to a private (0600) temp file.
pub(crate) fn write_temp(
    kind: &str,
    value: &Value,
) -> Result<tempfile::NamedTempFile, FaucetError> {
    faucet_common_singer::write_private_json(kind, value).map_err(FaucetError::Source)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn write_temp_is_private_and_valid_json() {
        let f = write_temp("config", &json!({"a": 1})).unwrap();
        let contents = std::fs::read_to_string(f.path()).unwrap();
        assert_eq!(contents, r#"{"a":1}"#);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(f.path()).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[cfg(unix)]
    fn echo_tap(dir: &std::path::Path) -> SingerSourceConfig {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("tap.sh");
        std::fs::write(
            &path,
            "#!/bin/sh\necho '{\"type\":\"RECORD\",\"stream\":\"s\",\"record\":{\"id\":1}}'\n",
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        SingerSourceConfig::new(path.to_string_lossy(), "s")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawn_and_spawn_in_both_start_the_tap() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = echo_tap(dir.path());
        let mut sync = TapProcess::spawn(&cfg, Some(&json!({"b": 1}))).unwrap();
        assert!(matches!(sync.recv(None).await, Recv::Line(Line::Parsed(_))));
        let ctx = faucet_core::CallContext::new();
        let mut in_ctx = TapProcess::spawn_in(&cfg, None, &ctx).await.unwrap();
        assert!(matches!(
            in_ctx.recv(None).await,
            Recv::Line(Line::Parsed(_))
        ));
    }

    #[tokio::test]
    async fn spawn_in_reports_a_missing_executable() {
        let cfg = SingerSourceConfig::new("/nonexistent/faucet-tap", "s");
        let err = TapProcess::spawn_in(&cfg, None, &faucet_core::CallContext::new())
            .await
            .err()
            .expect("spawn fails");
        assert!(err.to_string().contains("failed to spawn tap"), "{err}");
    }

    #[cfg(unix)]
    fn script_tap(dir: &std::path::Path, body: &str) -> SingerSourceConfig {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("tap-script.sh");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        SingerSourceConfig::new(path.to_string_lossy(), "s")
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn finish_after_eof_reports_a_failed_exit_with_the_stderr_tail() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = script_tap(dir.path(), "echo boom-from-tap >&2\nexit 3");
        let mut tap = TapProcess::spawn(&cfg, None).unwrap();
        let err = tap
            .finish_after_eof(Duration::from_secs(10))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("tap exited with status"), "{err}");
        assert!(err.contains("boom-from-tap"), "{err}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn finish_after_eof_accepts_a_clean_exit() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = script_tap(dir.path(), "exit 0");
        let mut tap = TapProcess::spawn(&cfg, None).unwrap();
        tap.finish_after_eof(Duration::from_secs(10)).await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn finish_after_eof_fails_a_tap_that_outlives_the_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = script_tap(dir.path(), "exec sleep 30");
        let mut tap = TapProcess::spawn(&cfg, None).unwrap();
        let err = tap
            .finish_after_eof(Duration::from_millis(200))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("did not exit within"), "{err}");
    }
}
