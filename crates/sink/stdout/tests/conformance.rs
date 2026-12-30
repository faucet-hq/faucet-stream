//! `faucet-conformance` battery against the real stdout sink.
//!
//! The stdout/stderr sink is append-only — it advertises no idempotency
//! mechanism, so the battery exercises the **honest branch**:
//! - check 1 `assert_config_schema_valid_value` (value form, for sinks);
//! - check 5 `assert_capabilities_truthful` — Append works, and the sink does
//!   *not* claim idempotent/keyed dedup (so the pipeline correctly refuses
//!   `delivery: exactly_once` for it).
//!
//! Counting durable output is done by pointing the sink at an in-memory
//! capture writer (via [`StdoutSink::with_writer`]) instead of the real OS
//! stream, so the test runs fully offline with no dependency on stdout/stderr.
use faucet_conformance::assert_config_schema_valid_value;
use faucet_core::{FaucetError, Sink};
use faucet_sink_stdout::{StdoutSink, StdoutSinkConfig};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::AsyncWrite;

/// In-memory async writer that records every byte, shareable across the sink
/// and the count closure. In the default JSON-Lines format the sink emits one
/// newline-terminated line per record, so the durable record count is the
/// number of non-empty captured lines.
#[derive(Clone, Default)]
struct CaptureWriter {
    bytes: Arc<Mutex<Vec<u8>>>,
}

impl CaptureWriter {
    fn line_count(&self) -> usize {
        String::from_utf8(self.bytes.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .count()
    }
}

impl AsyncWrite for CaptureWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.bytes.lock().unwrap().extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[test]
fn conformance_config_schema_valid() {
    let schema =
        serde_json::to_value(schemars::schema_for!(faucet_sink_stdout::StdoutSinkConfig)).unwrap();
    assert_config_schema_valid_value(&schema, "stdout");
}

// ── Check 10: connector_name is non-empty ─────────────────────────────────────
#[test]
fn conformance_connector_name_nonempty() {
    let sink = StdoutSink::new(StdoutSinkConfig::new());
    faucet_conformance::assert_batch_atomicity_declared(&sink);
    faucet_conformance::assert_connector_name_nonempty_value(
        sink.connector_name(),
        sink.connector_name(),
    );
    assert_eq!(sink.connector_name(), "stdout");
}

// ── Check 11: preflight check() is well-formed ────────────────────────────────
#[tokio::test]
async fn conformance_preflight_check_wellformed() {
    // The stdout sink's probe always passes; the check must return Ok(report)
    // with a well-formed probe.
    let sink = StdoutSink::new(StdoutSinkConfig::new());
    faucet_conformance::assert_sink_preflight_check_wellformed(
        &sink,
        &faucet_core::check::CheckContext::default(),
    )
    .await;
}

#[tokio::test]
async fn conformance_capabilities_truthful() {
    let capture = CaptureWriter::default();
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(capture.clone()));
    let sink_ref = &sink;
    let capture_ref = &capture;

    faucet_conformance::assert_capabilities_truthful(&sink, || async move {
        // The sink buffers into the capture writer; flush so the durable line
        // count reflects the writes.
        sink_ref.flush().await.expect("flush");
        capture_ref.line_count()
    })
    .await;

    // The honest branch must have left the append-only sink non-idempotent.
    assert!(!sink.supports_idempotent_writes());
    assert!(!sink.dedups_by_key());
}

/// #878: output buffered when a run is cancelled is still flushed, and the
/// write report accounts for every row — including rows past `max_records`,
/// which the sink drops by design and reports as skipped.
#[tokio::test]
async fn conformance_cancellation_flushes_and_reports_rows() {
    let capture = CaptureWriter::default();
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(capture.clone()));
    let capture_ref = &capture;
    faucet_conformance::assert_cancellation_flushes(
        &sink,
        || async move { capture_ref.line_count() },
    )
    .await;
    faucet_conformance::assert_reported_rows_truthful(
        &sink,
        || async move { capture_ref.line_count() },
    )
    .await;

    let capped = CaptureWriter::default();
    let capped_sink = StdoutSink::with_writer(
        StdoutSinkConfig::new().max_records(2),
        Box::new(capped.clone()),
    );
    let capped_ref = &capped;
    faucet_conformance::assert_reported_rows_truthful(&capped_sink, || async move {
        capped_ref.line_count()
    })
    .await;
    assert_eq!(capped.line_count(), 2);
}

#[test]
fn conformance_descriptor_matches_built_sink() {
    for v in [serde_json::json!({}), serde_json::json!({"format": "tsv"})] {
        let cfg: faucet_sink_stdout::StdoutSinkConfig = serde_json::from_value(v.clone()).unwrap();
        let built = faucet_sink_stdout::StdoutSink::new(cfg);
        faucet_conformance::assert_descriptor_matches_sink(
            &faucet_sink_stdout::DESCRIPTOR,
            "stdout",
            &v,
            &built,
        );
    }
}

/// RFC 0014: the sink runs on the family-neutral sink driver.
#[tokio::test]
async fn conformance_driver_truthful() {
    let capture = CaptureWriter::default();
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(capture.clone()));
    faucet_conformance::assert_driver_declarations_truthful(&sink).await;
    faucet_conformance::assert_driver_row_paths_agree(&sink).await;
    sink.flush().await.expect("flush");
    assert_eq!(capture.line_count(), 12);
}

/// A writer whose flush reports a closed pipe.
struct ClosedOnFlush;

impl AsyncWrite for ClosedOnFlush {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// A pipe the consumer closed fails the flush (the page is not checkpointed),
/// and keeps failing: closing is sticky (#1168 R251).
#[tokio::test]
async fn a_closed_pipe_at_flush_is_a_consumer_closed_error() {
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(ClosedOnFlush));
    sink.write_batch(&[serde_json::json!({"id": 1})])
        .await
        .unwrap();
    let first = sink.flush().await.unwrap_err();
    assert!(
        matches!(first, FaucetError::ConsumerClosed { .. }),
        "{first:?}"
    );
    let second = sink.flush().await.unwrap_err();
    assert!(
        matches!(second, FaucetError::ConsumerClosed { .. }),
        "{second:?}"
    );
    let mut per_record = StdoutSinkConfig::new();
    per_record.flush_per_record = true;
    let sink = StdoutSink::with_writer(per_record, Box::new(ClosedOnFlush));
    let err = sink
        .write_batch_reported(&[serde_json::json!({"id": 1}), serde_json::json!({"id": 2})])
        .await
        .unwrap_err();
    assert!(matches!(err, FaucetError::ConsumerClosed { .. }), "{err:?}");
}

/// In TSV, a non-object record fails alone on the per-row path; the
/// whole-page path refuses the page before printing anything.
#[tokio::test]
async fn a_non_object_tsv_record_fails_alone_or_prints_nothing() {
    let rows = [
        serde_json::json!({"a": 1}),
        serde_json::json!(7),
        serde_json::json!({"a": 3}),
    ];
    let capture = CaptureWriter::default();
    let config = StdoutSinkConfig::new().format(faucet_sink_stdout::StdoutFormat::Tsv);
    let sink = StdoutSink::with_writer(config.clone(), Box::new(capture.clone()));
    let outcomes = sink.write_batch_partial(&rows).await.unwrap();
    assert!(outcomes[0].is_ok() && outcomes[1].is_err() && outcomes[2].is_ok());
    assert_eq!(capture.line_count(), 2);

    let capture = CaptureWriter::default();
    let sink = StdoutSink::with_writer(config, Box::new(capture.clone()));
    assert!(sink.write_batch(&rows).await.is_err());
    assert_eq!(capture.line_count(), 0);
}
