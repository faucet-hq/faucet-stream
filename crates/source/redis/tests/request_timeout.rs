//! `request_timeout_secs` ends a command the peer never answers (audit
//! MSG-M3); `null` lifts the bound for a source, `0` is refused.

use std::time::{Duration, Instant};

use faucet_source_redis::{RedisSource, RedisSourceConfig, RedisSourceType};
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

fn config(url: &str, secs: Option<u64>) -> RedisSourceConfig {
    let mut cfg = RedisSourceConfig::new(url, RedisSourceType::List { key: "k".into() });
    cfg.request_timeout_secs = secs;
    cfg
}

#[tokio::test]
async fn a_command_the_peer_never_answers_fails_within_the_timeout() {
    let url = silent_peer().await;
    let source = RedisSource::new(config(&url, Some(1))).unwrap();
    let started = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(20), source.fetch_all())
        .await
        .expect("the read must not hang");
    assert!(result.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn zero_is_refused_and_null_and_the_default_are_accepted() {
    assert!(RedisSource::new(config("redis://127.0.0.1:1", Some(0))).is_err());
    assert!(RedisSource::new(config("redis://127.0.0.1:1", None)).is_ok());
    let dflt = RedisSourceConfig::new("redis://h", RedisSourceType::List { key: "k".into() });
    assert_eq!(dflt.request_timeout_secs, Some(300));
    let parsed: RedisSourceConfig = serde_json::from_value(serde_json::json!({
        "url": "redis://h", "source_type": {"type": "List", "key": "k"},
        "request_timeout_secs": null
    }))
    .unwrap();
    assert_eq!(parsed.request_timeout_secs, None);
}
