//! The hardened HTTP accept loop of `faucet serve` (#1190, SERVE-CORE-L6).
//!
//! `axum::serve` builds hyper without a timer, so nothing bounded how long a
//! client could take to send its request head, connections were unlimited and
//! graceful shutdown waited for every connection to close. This loop keeps what
//! `axum::serve` does (upgrades, peer address, graceful close) and adds:
//!
//! * a **head-read deadline**: once the first byte of a request head arrives
//!   the request has to reach the handler within `header_read`; an idle
//!   keep-alive connection is bounded separately by the longer
//!   [`KEEP_ALIVE_IDLE`];
//! * a **connection cap**: over `max_connections` a connection is answered
//!   with a fast `503` and closed, so health probes get an answer instead of
//!   waiting in the backlog;
//! * a **shutdown grace** for connections that do not close on their own.
//!
//! The request *body* idle timeout is a tower layer (`RequestBodyTimeoutLayer`)
//! on the router, so it does not cut long responses such as the SSE log tail.

// The accept loop paces itself and bounds shutdown with plain timers: it makes
// no backend call, so there is no `CallContext` to wait through.
#![allow(clippy::disallowed_methods)]

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use hyper::body::Incoming;
use hyper::{Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tower::Service;

/// How long a keep-alive connection may sit idle between requests.
pub const KEEP_ALIVE_IDLE: Duration = Duration::from_secs(75);

/// The HTTP listener bounds (`--header-read-timeout-secs`,
/// `--request-body-idle-timeout-secs`, `--max-connections`,
/// `--shutdown-connection-grace-secs`).
#[derive(Debug, Clone, Copy)]
pub struct HttpLimits {
    /// The request head must be complete this long after its first byte.
    pub header_read: Duration,
    /// A request body may stall this long between reads.
    pub body_idle: Duration,
    /// Connections served at once; more are answered `503` and closed.
    pub max_connections: usize,
    /// After shutdown starts, connections that are still open after this long
    /// are dropped.
    pub shutdown_connection_grace: Duration,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            header_read: Duration::from_secs(15),
            body_idle: Duration::from_secs(30),
            max_connections: 4096,
            shutdown_connection_grace: Duration::from_secs(10),
        }
    }
}

/// Per-connection request bookkeeping shared by the IO wrapper, the service
/// and the connection's watcher.
struct Live {
    epoch: Instant,
    in_flight: AtomicUsize,
    /// Milliseconds since `epoch` (+1) at which the current request head
    /// started arriving; 0 = none.
    head_started: AtomicU64,
}

impl Live {
    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            in_flight: AtomicUsize::new(0),
            head_started: AtomicU64::new(0),
        }
    }

    fn now_tick(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64 + 1
    }

    /// Bytes were read from the socket: when no request is being handled they
    /// belong to a request head.
    fn on_read(&self) {
        if self.in_flight.load(Ordering::Acquire) == 0
            && self.head_started.load(Ordering::Relaxed) == 0
        {
            self.head_started.store(self.now_tick(), Ordering::Relaxed);
        }
    }

    fn enter(&self) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        self.head_started.store(0, Ordering::Relaxed);
    }

    fn exit(&self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }

    /// Whether a request head has been arriving for longer than `limit`.
    fn head_overdue(&self, limit: Duration) -> bool {
        if self.in_flight.load(Ordering::Acquire) != 0 {
            return false;
        }
        match self.head_started.load(Ordering::Relaxed) {
            0 => false,
            started => self.now_tick().saturating_sub(started) > limit.as_millis() as u64,
        }
    }
}

/// A socket that reports reads to [`Live`].
struct Tracked {
    inner: TcpStream,
    live: Arc<Live>,
}

impl AsyncRead for Tracked {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(polled, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            self.live.on_read();
        }
        polled
    }
}

impl AsyncWrite for Tracked {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// The router as one connection's service: the peer address goes in as the
/// `ConnectInfo` extension, and the request count feeds [`Live`].
#[derive(Clone)]
struct PerConnection {
    app: Router,
    peer: SocketAddr,
    live: Arc<Live>,
}

struct Leave(Arc<Live>);
impl Drop for Leave {
    fn drop(&mut self) {
        self.0.exit();
    }
}

impl Service<Request<Incoming>> for PerConnection {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Body>, Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<Incoming>) -> Self::Future {
        self.live.enter();
        let leave = Leave(self.live.clone());
        let mut req = req.map(Body::new);
        req.extensions_mut().insert(ConnectInfo(self.peer));
        let mut app = self.app.clone();
        Box::pin(async move {
            let _leave = leave;
            app.call(req).await
        })
    }
}

/// The answer to a connection over the cap.
const OVER_CAP: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";

async fn refuse(mut stream: TcpStream) {
    use tokio::io::AsyncWriteExt;
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        let _ = stream.write_all(OVER_CAP).await;
        let _ = stream.shutdown().await;
    })
    .await;
}

/// Serve `app` on `listener` until `shutdown` resolves, then close the
/// connections gracefully (up to the limits' grace).
pub async fn serve_hardened(
    listener: TcpListener,
    app: Router,
    shutdown: impl Future<Output = ()>,
    limits: HttpLimits,
) -> io::Result<()> {
    let graceful = GracefulShutdown::new();
    let permits = Arc::new(Semaphore::new(limits.max_connections.max(1)));
    let force = CancellationToken::new();
    let mut shutdown = pin!(shutdown);
    let mut last_accept_error: Option<Instant> = None;
    loop {
        let (stream, peer) = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(pair) => pair,
                Err(e) => {
                    // EMFILE and friends: back off instead of spinning.
                    if last_accept_error.is_none_or(|t| t.elapsed() >= Duration::from_secs(1)) {
                        tracing::warn!(error = %e, "accepting a connection failed");
                        last_accept_error = Some(Instant::now());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let _ = stream.set_nodelay(true);
        let Ok(permit) = permits.clone().try_acquire_owned() else {
            crate::serve::metrics::connection_refused();
            tokio::spawn(refuse(stream));
            continue;
        };
        let live = Arc::new(Live::new());
        let io = TokioIo::new(Tracked {
            inner: stream,
            live: live.clone(),
        });
        let service = TowerToHyperService::new(PerConnection {
            app: app.clone(),
            peer,
            live: live.clone(),
        });
        let watch = graceful.watcher();
        let force = force.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _open = crate::serve::metrics::OpenConnection::new();
            let mut builder = Builder::new(TokioExecutor::new()).http1_only();
            builder
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(KEEP_ALIVE_IDLE);
            let conn = builder.serve_connection_with_upgrades(io, service);
            let mut conn = pin!(watch.watch(conn));
            let mut tick = tokio::time::interval(Duration::from_millis(500));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = &mut conn => break,
                    () = force.cancelled() => break,
                    _ = tick.tick() => {
                        if live.head_overdue(limits.header_read) {
                            crate::serve::metrics::connection_timeout("header");
                            break;
                        }
                    }
                }
            }
        });
    }
    drop(listener);
    tokio::select! {
        () = graceful.shutdown() => {}
        () = tokio::time::sleep(limits.shutdown_connection_grace) => {
            tracing::warn!("connections still open after the shutdown grace; dropping them");
            force.cancel();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn start(
        limits: HttpLimits,
    ) -> (SocketAddr, CancellationToken, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .route(
                "/peer",
                axum::routing::get(|ConnectInfo(a): ConnectInfo<SocketAddr>| async move {
                    a.ip().to_string()
                }),
            )
            .route(
                "/slow",
                axum::routing::get(|| async {
                    tokio::time::sleep(Duration::from_millis(1500)).await;
                    "slow"
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let s = stop.clone();
        let handle = tokio::spawn(async move {
            serve_hardened(listener, app, s.cancelled_owned(), limits)
                .await
                .unwrap();
        });
        (addr, stop, handle)
    }

    async fn get(addr: SocketAddr, path: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn a_request_is_answered_and_the_peer_address_reaches_the_handler() {
        let (addr, stop, handle) = start(HttpLimits::default()).await;
        assert!(get(addr, "/").await.ends_with("ok"));
        assert!(get(addr, "/peer").await.ends_with("127.0.0.1"));
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_client_that_dribbles_its_head_is_closed() {
        let limits = HttpLimits {
            header_read: Duration::from_millis(700),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let started = Instant::now();
        // One byte every 300 ms never completes the head.
        let closed = loop {
            tokio::time::sleep(Duration::from_millis(300)).await;
            if s.write_all(b"X").await.is_err() || started.elapsed() > Duration::from_secs(5) {
                break s.write_all(b"X").await.is_err();
            }
            let mut b = [0u8; 1];
            if let Ok(Ok(0)) = tokio::time::timeout(Duration::from_millis(10), s.read(&mut b)).await
            {
                break true;
            }
        };
        assert!(closed, "the dribbling connection was not closed");
        assert!(started.elapsed() < Duration::from_secs(4));
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn an_idle_connection_is_not_cut_at_the_header_deadline() {
        let limits = HttpLimits {
            header_read: Duration::from_millis(400),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).await.unwrap();
        assert!(out.ends_with("ok"), "{out}");
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_slow_handler_is_not_a_slow_head() {
        let limits = HttpLimits {
            header_read: Duration::from_millis(300),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        assert!(get(addr, "/slow").await.ends_with("slow"));
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn over_the_cap_a_connection_gets_a_fast_503() {
        let limits = HttpLimits {
            max_connections: 1,
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let _held = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut second = TcpStream::connect(addr).await.unwrap();
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(3), second.read_to_string(&mut out))
            .await
            .expect("answered promptly")
            .unwrap();
        assert!(out.starts_with("HTTP/1.1 503"), "{out}");
        drop(_held);
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_drops_a_stalled_connection_after_the_grace() {
        let limits = HttpLimits {
            shutdown_connection_grace: Duration::from_millis(500),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let _idle = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop.cancel();
        let started = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("shutdown returned")
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(3));
    }
}
