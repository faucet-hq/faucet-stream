//! A core subscription that ends because the connection is gone fails the
//! run, after delivering what it had already received (audit MSG-M2). A tiny
//! in-process server speaks just enough of the NATS protocol: no container.
#![allow(clippy::disallowed_methods)] // the fake server paces itself with sleeps

use std::collections::HashMap;
use std::time::Duration;

use faucet_core::Source;
use faucet_source_nats::{NatsSource, NatsSourceConfig};
use futures::StreamExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// A server that answers the handshake and, on the first `SUB`, sends one
/// `MSG`; then, when `hang_up`, closes the connection and stops listening so
/// every reconnect is refused.
async fn fake_nats(hang_up: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        if hang_up {
            drop(listener);
        }
        let (read, mut write) = socket.into_split();
        let info = format!(
            "INFO {{\"server_id\":\"FAKE\",\"server_name\":\"fake\",\"version\":\"2.10.0\",\
             \"proto\":1,\"go\":\"go1.21\",\"host\":\"127.0.0.1\",\"port\":{},\
             \"headers\":true,\"max_payload\":1048576}}\r\n",
            addr.port()
        );
        write.write_all(info.as_bytes()).await.unwrap();
        let mut lines = BufReader::new(read).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line.starts_with("PING") {
                write.write_all(b"PONG\r\n").await.unwrap();
            } else if let Some(rest) = line.strip_prefix("SUB ") {
                let mut parts = rest.split(' ');
                let (subject, sid) = (parts.next().unwrap(), parts.next_back().unwrap());
                let payload = "{\"hello\":true}";
                let msg = format!("MSG {subject} {sid} {}\r\n{payload}\r\n", payload.len());
                write.write_all(msg.as_bytes()).await.unwrap();
                if hang_up {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    return; // closes the connection
                }
            }
        }
    });
    format!("nats://{addr}")
}

fn config(server: &str, max_messages: usize) -> NatsSourceConfig {
    let mut cfg = NatsSourceConfig::new("events");
    cfg.connection.servers = vec![server.to_string()];
    cfg.max_messages = Some(max_messages);
    cfg
}

fn fast_reconnect_budget() {
    // Debug builds only: exhaust the reconnect budget in seconds, not minutes.
    faucet_common_nats::connection::set_test_reconnect_budget(1);
}

#[tokio::test]
async fn a_dropped_connection_delivers_the_buffered_page_then_fails() {
    fast_reconnect_budget();
    let server = fake_nats(true).await;
    let source = NatsSource::new(config(&server, 100)).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 10);
    let mut delivered = Vec::new();
    let mut failure = None;
    let run = async {
        while let Some(item) = pages.next().await {
            match item {
                Ok(page) => delivered.extend(page.records),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the read must end once the reconnect budget is spent");
    assert_eq!(delivered, vec![serde_json::json!({"hello": true})]);
    let err = failure
        .expect("a closed subscription is an error")
        .to_string();
    assert!(err.contains("closed"), "{err}");
    assert!(err.contains("'events'"), "{err}");
}

#[tokio::test]
async fn reaching_max_messages_still_ends_cleanly() {
    let server = fake_nats(false).await;
    let source = NatsSource::new(config(&server, 1)).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 10);
    let mut delivered = Vec::new();
    let run = async {
        while let Some(item) = pages.next().await {
            delivered.extend(item.expect("a clean stop is not an error").records);
        }
    };
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("max_messages ends the read");
    assert_eq!(delivered.len(), 1);
}

#[tokio::test]
async fn an_idle_timeout_still_ends_cleanly() {
    let server = fake_nats(false).await;
    let mut cfg = config(&server, 100);
    cfg.idle_timeout_secs = Some(1);
    let source = NatsSource::new(cfg).await.unwrap();
    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, 10);
    let mut delivered = 0;
    let run = async {
        while let Some(item) = pages.next().await {
            delivered += item.expect("an idle stop is not an error").records.len();
        }
    };
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("the idle window ends the read");
    assert_eq!(delivered, 1);
}
