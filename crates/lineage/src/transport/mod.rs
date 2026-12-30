//! Event transports.

use async_trait::async_trait;
use faucet_core::FaucetError;

pub mod file;
pub mod http;
#[cfg(feature = "transport-kafka")]
pub mod kafka;

/// A sink for serialized OpenLineage events. Implementations send one event
/// (already serialized to JSON bytes) per call. Errors are surfaced to the
/// emitter, which logs + drops them — they never fail the pipeline run.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn send(&self, event_json: Vec<u8>) -> Result<(), FaucetError>;

    /// [`send`](Self::send) with the event's ordering key: the run id. A
    /// transport that partitions (Kafka) keeps one run's events together and in
    /// order by keying on it; the default ignores the key, so existing
    /// transports keep working.
    async fn send_keyed(&self, key: &str, event_json: Vec<u8>) -> Result<(), FaucetError> {
        let _ = key;
        self.send(event_json).await
    }
}
