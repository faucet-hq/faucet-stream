//! `request_timeout_secs` ends a command the peer never answers, and a write
//! that times out is an unknown outcome (audit MSG-M3). The peer accepts the
//! connection and reads, and never replies.

use std::time::{Duration, Instant};

use faucet_core::{FaucetError, Sink};
use faucet_sink_redis::{RedisSink, RedisSinkConfig, RedisSinkType};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// A RESP peer that answers the connection handshake (`CLIENT …`, `SELECT`,
/// `PING`) and then stops answering every other command.
async fn silent_peer() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (read, mut write) = socket.into_split();
                let mut lines = BufReader::new(read).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let Some(n) = line.strip_prefix('*') else {
                        continue;
                    };
                    let mut name = String::new();
                    for i in 0..2 * n.parse::<usize>().unwrap_or(0) {
                        let Ok(Some(part)) = lines.next_line().await else {
                            return;
                        };
                        if i == 1 {
                            name = part.to_ascii_uppercase();
                        }
                    }
                    if matches!(name.as_str(), "CLIENT" | "SELECT" | "PING" | "AUTH")
                        && write.write_all(b"+OK\r\n").await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    format!("redis://{addr}")
}

fn config(url: &str, secs: Option<u64>) -> RedisSinkConfig {
    let mut cfg = RedisSinkConfig::new(
        url,
        RedisSinkType::List {
            key: "events".into(),
        },
    );
    cfg.request_timeout_secs = secs;
    cfg
}

#[tokio::test]
async fn a_write_the_peer_never_answers_fails_as_an_unknown_outcome() {
    let url = silent_peer().await;
    let started = Instant::now();
    let sink = match tokio::time::timeout(
        Duration::from_secs(20),
        RedisSink::new(config(&url, Some(1))),
    )
    .await
    {
        Ok(Ok(sink)) => sink,
        // Connecting may already need an answer; that is bounded too.
        Ok(Err(e)) => {
            assert!(started.elapsed() < Duration::from_secs(15), "{e}");
            return;
        }
        Err(_) => panic!("the connection hung past every bound"),
    };
    let err = tokio::time::timeout(
        Duration::from_secs(15),
        sink.write_batch(&[json!({"id": 1})]),
    )
    .await
    .expect("the write must not hang")
    .unwrap_err();
    assert!(matches!(err, FaucetError::OutcomeUnknown { .. }), "{err:?}");
    assert!(!err.is_retriable());
    assert!(started.elapsed() < Duration::from_secs(15));
}

#[tokio::test]
async fn null_and_zero_are_refused_on_a_sink() {
    for secs in [None, Some(0)] {
        let err = RedisSink::new(config("redis://127.0.0.1:1", secs))
            .await
            .err()
            .expect("refused before connecting")
            .to_string();
        assert!(err.contains("request_timeout_secs"), "{err}");
    }
}
