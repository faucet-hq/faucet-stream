#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-sink-sqs
//!
//! AWS SQS sink connector for
//! [faucet-stream](https://github.com/faucet-hq/faucet-stream): batched
//! `SendMessageBatch` writes (≤10 entries / ≤1 MiB per request, 256 KiB where
//! a queue still enforces the older limit), bounded
//! concurrent in-flight requests, per-entry partial-failure retry, optional
//! FIFO `message_group_id` / `message_deduplication_id`, and DLQ-routable
//! per-record outcomes.
//!
//! Delivery is **at-least-once** at the run level (a replayed page can
//! double-write), but a request whose outcome is unknown (a timeout, a reset
//! after the body was written, any 5xx) is **never resent inside the run**. On
//! a FIFO queue set `message_deduplication_id_field` (or enable content-based
//! dedup on the queue) so a replayed page within the 5-minute dedup window
//! converges.

mod classify;
mod config;
mod sink;

pub use config::{MAX_BATCH_BYTES, MAX_ENTRIES_PER_REQUEST, MAX_MESSAGE_BYTES, SqsSinkConfig};
pub use sink::SqsSink;

// Shared connection types, re-exported so users need only this crate.
pub use faucet_common_sqs::{SqsCredentials, build_client, build_client_for_sink};

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: faucet_core::ConnectorDescriptor =
    faucet_core::ConnectorDescriptor::new("sqs", faucet_core::capabilities::append_only_sink)
        .with_host_identity(faucet_common_sqs::host_identity);
