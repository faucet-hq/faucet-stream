//! Test fixtures for `faucet-source-grpc` integration tests.
//!
//! Spins up an in-process `EchoService` tonic server backed by the `.proto`
//! compiled in `build.rs`. The same server handles unary and server-streaming
//! RPCs and includes a `fail_after` knob to exercise the source's reconnect
//! path.
#![allow(clippy::disallowed_methods)] // tests drive time and raw clients directly

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, transport::Server};

#[allow(clippy::result_large_err)] // tonic-generated: `Status` is large by design
pub mod pb {
    tonic::include_proto!("faucet.test.echo");
}

use pb::echo_service_server::{EchoService, EchoServiceServer};
use pb::{Event, Inner, Item, ListRequest, ListResponse, Reading, TailRequest};

/// Path on disk to the descriptor set emitted by `build.rs`.
pub fn descriptor_set_path() -> PathBuf {
    PathBuf::from(env!("ECHO_DESCRIPTOR_PATH"))
}

#[derive(Default)]
pub struct EchoServer {
    /// Counts the number of `Tail` invocations seen — useful for verifying
    /// reconnect behaviour (one connect per attempt).
    pub tail_attempts: Arc<AtomicU32>,
}

#[tonic::async_trait]
impl EchoService for EchoServer {
    async fn list(&self, request: Request<ListRequest>) -> Result<Response<ListResponse>, Status> {
        reject_stale_token(&request)?;
        if request.metadata().get("x-expect").is_some() {
            let tags: Vec<String> = request
                .metadata()
                .get_all("x-tag")
                .iter()
                .map(|v| v.to_str().unwrap_or_default().to_string())
                .collect();
            let bin = request
                .metadata()
                .get_bin("trace-bin")
                .and_then(|v| v.to_bytes().ok())
                .map(|b| b.to_vec());
            if tags != ["a", "b"] || bin != Some(vec![1, 2, 3]) {
                return Err(Status::invalid_argument(format!("{tags:?} {bin:?}")));
            }
        }
        let req = request.into_inner();
        if req.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(req.delay_ms.into())).await;
        }
        let count = req.count;
        let items = (0..count)
            .map(|i| Item {
                id: i,
                name: format!("item-{i}"),
            })
            .collect();
        Ok(Response::new(ListResponse { items }))
    }

    type TailStream = ReceiverStream<Result<Event, Status>>;

    async fn tail(
        &self,
        request: Request<TailRequest>,
    ) -> Result<Response<Self::TailStream>, Status> {
        let attempt = self.tail_attempts.fetch_add(1, Ordering::SeqCst);
        reject_stale_token(&request)?;
        let req = request.into_inner();
        if req.start_delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(req.start_delay_ms.into())).await;
        }
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            let mut emitted: u32 = 0;
            let count = if attempt > 0 && req.retry_count > 0 {
                req.retry_count
            } else {
                req.count
            };
            while emitted < count {
                // Fail-after injection: on the *first* attempt only, close
                // the stream with an UNAVAILABLE status after `fail_after`
                // events. Subsequent attempts run to completion so the test
                // can assert the reconnect produced the full record set.
                if req.fail_after > 0 && attempt == 0 && emitted >= req.fail_after {
                    let status = if req.fail_code == 0 {
                        Status::unavailable("simulated disconnect")
                    } else {
                        Status::new(req.fail_code.into(), "simulated failure")
                    };
                    let _ = tx.send(Err(status)).await;
                    return;
                }
                if req.empty_between && tx.send(Ok(Event::default())).await.is_err() {
                    return;
                }
                let event = Event {
                    seq: emitted as u64,
                    payload: format!("event-{emitted}"),
                };
                if tx.send(Ok(event)).await.is_err() {
                    return;
                }
                emitted += 1;
            }
            if req.big_last {
                let _ = tx
                    .send(Ok(Event {
                        seq: u64::from(emitted),
                        payload: "x".repeat(64 * 1024),
                    }))
                    .await;
            }
            if req.hold_open || (req.first_hold && attempt == 0) {
                tx.closed().await;
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn measure(&self, request: Request<ListRequest>) -> Result<Response<Reading>, Status> {
        let finite = request.into_inner().count == 1;
        let (f, d, ds, inner, by_name) = if finite {
            (1.5, 2.5, vec![0.5, 1.5], 3.5, 4.5)
        } else {
            (
                f32::NAN,
                f64::INFINITY,
                vec![1.5, f64::NEG_INFINITY, f64::NAN],
                f64::NAN,
                f64::NAN,
            )
        };
        Ok(Response::new(Reading {
            f,
            d,
            ds,
            label: "NaN".into(),
            inner: Some(Inner { v: inner }),
            by_name: [("a".to_string(), by_name)].into_iter().collect(),
        }))
    }

    async fn upload(
        &self,
        _request: Request<tonic::Streaming<Event>>,
    ) -> Result<Response<ListResponse>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

/// The token a refreshing test provider hands out first; the server rejects
/// it with UNAUTHENTICATED.
pub const STALE_TOKEN: &str = "Bearer stale";

#[allow(clippy::result_large_err)]
fn reject_stale_token<T>(request: &Request<T>) -> Result<(), Status> {
    match request.metadata().get("authorization") {
        Some(v) if v.to_str().ok() == Some(STALE_TOKEN) => {
            Err(Status::unauthenticated("token revoked"))
        }
        _ => Ok(()),
    }
}

/// A running EchoService instance bound to an ephemeral port. Drop the handle
/// to shut down the server.
pub struct ServerHandle {
    #[allow(dead_code)]
    pub addr: SocketAddr,
    pub endpoint: String,
    #[allow(dead_code)]
    pub tail_attempts: Arc<AtomicU32>,
    shutdown: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.join.take() {
            // Best-effort: abort if the runtime is still alive. We don't
            // await here to keep `Drop` non-async; the test runtime will
            // reap the task on shutdown.
            handle.abort();
        }
    }
}

/// Start an EchoService server bound to an OS-assigned port. Returns a
/// handle whose `endpoint` field is the `http://127.0.0.1:PORT` URL the
/// `GrpcStream` should connect to.
#[allow(dead_code)]
pub async fn start_server() -> ServerHandle {
    start(None).await
}

/// The test CA and server identity under `tests/fixtures/tls` (`localhost`
/// / `127.0.0.1`, signed by `ca.pem`).
#[allow(dead_code)]
pub fn tls_fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

/// [`start_server`] serving TLS with the fixture identity; the endpoint is
/// `https://localhost:PORT`.
#[allow(dead_code)]
pub async fn start_tls_server() -> ServerHandle {
    faucet_core::ensure_crypto_provider();
    let identity = tonic::transport::Identity::from_pem(
        std::fs::read(tls_fixture("server.pem")).unwrap(),
        std::fs::read(tls_fixture("server.key")).unwrap(),
    );
    start(Some(
        tonic::transport::ServerTlsConfig::new().identity(identity),
    ))
    .await
}

async fn start(tls: Option<tonic::transport::ServerTlsConfig>) -> ServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let endpoint = match tls {
        Some(_) => format!("https://localhost:{}", addr.port()),
        None => format!("http://{addr}"),
    };

    let server = EchoServer::default();
    let tail_attempts = server.tail_attempts.clone();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let mut builder = Server::builder();
    if let Some(tls) = tls {
        builder = builder.tls_config(tls).expect("server tls");
    }
    let join = tokio::spawn(async move {
        let _ = builder
            .add_service(EchoServiceServer::new(server))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    // Wait for the server to become reachable before returning. tonic's
    // `serve_with_incoming` is ready as soon as `bind` succeeded, but the
    // first connect can still race against axum's routing setup on cold
    // start — a tiny yield is enough.
    tokio::task::yield_now().await;

    ServerHandle {
        addr,
        endpoint,
        tail_attempts,
        shutdown: Some(shutdown_tx),
        join: Some(join),
    }
}
