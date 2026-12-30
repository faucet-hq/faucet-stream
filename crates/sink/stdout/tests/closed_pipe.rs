//! #1168 R251 — a closed stdout pipe stops the run before the page is
//! checkpointed, even with a dead-letter queue configured.
//!
//! The engine converts an outer write error into per-row dead-letter rows under
//! `on_batch_error: dlq_all`; a closed consumer must not take that path, or the
//! run would stay green, the bookmark would move and a destructive source would
//! delete rows nobody read.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use faucet_conformance::scripted::{Event, EventLog, PagedSource, ScriptedSink};
use faucet_core::dlq::{DlqConfig, OnBatchError};
use faucet_core::{FaucetError, Pipeline, StateStore};
use faucet_sink_stdout::{StdoutSink, StdoutSinkConfig};
use tokio::io::AsyncWrite;

/// A reader that has gone away: every write is a broken pipe.
struct ClosedPipe;

impl AsyncWrite for ClosedPipe {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        _buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn a_closed_stdout_pipe_does_not_persist_the_page_bookmark() {
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(ClosedPipe));
    let store = Arc::new(faucet_core::state::MemoryStateStore::new());
    let source = PagedSource::new(3, 4);

    let err = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        .run()
        .await
        .expect_err("a closed pipe must fail the run");
    assert!(matches!(err, FaucetError::ConsumerClosed { .. }), "{err:?}");
    assert_eq!(store.get("scripted:paged").await.unwrap(), None);
}

#[tokio::test]
async fn a_closed_pipe_with_dlq_all_writes_nothing_to_the_dlq_and_keeps_the_bookmark() {
    let log = EventLog::new();
    let sink = StdoutSink::with_writer(StdoutSinkConfig::new(), Box::new(ClosedPipe));
    let dlq = Arc::new(ScriptedSink::new(log.clone()).as_dlq());
    let store = Arc::new(faucet_core::state::MemoryStateStore::new());
    let source = PagedSource::new(3, 4);

    let err = Pipeline::new(&source, &sink)
        .with_state_store(store.clone())
        // stdout is best-effort, so `dlq_all` needs this opt-in to be accepted at
        // all; the point here is that a closed pipe still never reaches the DLQ.
        .allow_dlq_all_duplicates(true)
        .with_dlq(DlqConfig {
            on_batch_error: OnBatchError::DlqAll,
            ..DlqConfig::new(dlq)
        })
        .run()
        .await
        .expect_err("a closed pipe must fail the run");
    assert!(matches!(err, FaucetError::ConsumerClosed { .. }), "{err:?}");
    assert!(
        !log.any(|e| matches!(e, Event::DlqWrite(_))),
        "nothing may be dead-lettered: {:?}",
        log.events()
    );
    assert_eq!(store.get("scripted:paged").await.unwrap(), None);
}
