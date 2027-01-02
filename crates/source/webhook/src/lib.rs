#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-source-webhook
//!
//! A webhook receiver source connector that starts a temporary HTTP server,
//! collects incoming POST payloads, and returns them as records.

pub mod config;
mod serve;
pub mod stream;

pub use faucet_core::{FaucetError, Source};

pub use config::{
    AckMode, SignatureAlgorithm, SignatureEncoding, WebhookSignature, WebhookSourceConfig,
};
pub use stream::WebhookSource;

/// The connector's static descriptor (RFC 0013): its capabilities, answered from config alone.
pub const DESCRIPTOR: faucet_core::ConnectorDescriptor =
    faucet_core::ConnectorDescriptor::new("webhook", capabilities);

/// Reading opens a listener; with `ack: on_commit` (the default) it also
/// answers senders as their events are written, so it cannot be read again.
fn capabilities(config: &faucet_core::Value) -> faucet_core::Capabilities {
    let on_commit = config.is_null()
        || config.get("ack").and_then(faucet_core::Value::as_str) != Some("on_receive");
    faucet_core::Capabilities::builder()
        .read_side_effects(true)
        .consumes_destructively(on_commit)
        .build()
}
