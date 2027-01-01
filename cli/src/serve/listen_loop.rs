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
//!   waiting in the backlog; one peer address may hold at most
//!   `max_per_peer` of them; the refusals themselves are bounded by a second
//!   semaphore, and a refused client's request bytes are drained briefly so
//!   closing the socket never resets the `503` away;
//! * a **total request-body deadline** (`body_total`) on top of the tower
//!   layer's idle timeout, so a client sending one byte just inside the idle
//!   limit cannot hold a connection for hours;
//! * a **write stall timeout** (`write_idle`): a client that stops reading a
//!   response is dropped after it;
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
/// `--request-body-idle-timeout-secs`, `--request-body-total-timeout-secs`,
/// `--write-timeout-secs`, `--max-connections`,
/// `--max-connections-per-peer`, `--shutdown-connection-grace-secs`).
#[derive(Debug, Clone, Copy)]
pub struct HttpLimits {
    /// The request head must be complete this long after its first byte.
    pub header_read: Duration,
    /// A request body may stall this long between reads.
    pub body_idle: Duration,
    /// A request body must be complete this long after the request reached
    /// its handler, however steadily it trickles in.
    pub body_total: Duration,
    /// A response write may make no progress this long (the client stopped
    /// reading) before the connection is dropped.
    pub write_idle: Duration,
    /// Connections served at once; more are answered `503` and closed.
    pub max_connections: usize,
    /// Connections one peer address may hold at once; `0` = no per-peer cap.
    pub max_per_peer: usize,
    /// After shutdown starts, connections that are still open after this long
    /// are dropped.
    pub shutdown_connection_grace: Duration,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            header_read: Duration::from_secs(15),
            body_idle: Duration::from_secs(30),
            body_total: Duration::from_secs(300),
            write_idle: Duration::from_secs(30),
            max_connections: 4096,
            max_per_peer: 2048,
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
    /// Woken when a request head starts arriving, so the watcher sleeps
    /// (no timer at all) while the connection is idle.
    head_begun: tokio::sync::Notify,
}

impl Live {
    fn new() -> Self {
        Self {
            epoch: Instant::now(),
            in_flight: AtomicUsize::new(0),
            head_started: AtomicU64::new(0),
            head_begun: tokio::sync::Notify::new(),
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
            self.head_begun.notify_one();
        }
    }

    /// How long until the head now arriving is overdue; `None` when no head
    /// is arriving.
    fn head_deadline_in(&self, limit: Duration) -> Option<Duration> {
        if self.in_flight.load(Ordering::Acquire) != 0 {
            return None;
        }
        match self.head_started.load(Ordering::Relaxed) {
            0 => None,
            started => {
                let elapsed = self.now_tick().saturating_sub(started);
                Some(Duration::from_millis(
                    (limit.as_millis() as u64 + 1).saturating_sub(elapsed),
                ))
            }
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
    write_idle: Duration,
    /// Armed while a write is pending: the client is not reading.
    write_wait: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl Tracked {
    /// Fold a write-side poll into the stall timer: progress (or an error)
    /// disarms it, `Pending` arms it, and the timer firing fails the write.
    fn write_poll<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        match polled {
            Poll::Ready(r) => {
                self.write_wait = None;
                Poll::Ready(r)
            }
            Poll::Pending => {
                let idle = self.write_idle;
                let wait = self
                    .write_wait
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(idle)));
                if wait.as_mut().poll(cx).is_ready() {
                    self.write_wait = None;
                    crate::serve::metrics::connection_timeout("write");
                    Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the client stopped reading the response",
                    )))
                } else {
                    Poll::Pending
                }
            }
        }
    }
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
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.write_poll(cx, polled)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_flush(cx);
        self.write_poll(cx, polled)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.write_poll(cx, polled)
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
    body_total: Duration,
}

/// A request body that fails once `deadline` passes, whatever its pace.
struct TotalDeadlineBody {
    inner: Body,
    deadline: Pin<Box<tokio::time::Sleep>>,
}

/// The total body deadline passed.
#[derive(Debug)]
struct BodyTimedOut;

impl std::fmt::Display for BodyTimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the request body took too long to arrive")
    }
}

impl std::error::Error for BodyTimedOut {}

impl hyper::body::Body for TotalDeadlineBody {
    type Data = <Body as hyper::body::Body>::Data;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            crate::serve::metrics::connection_timeout("body");
            return Poll::Ready(Some(Err(Box::new(BodyTimedOut))));
        }
        Pin::new(&mut self.inner)
            .poll_frame(cx)
            .map_err(|e| Box::new(e) as Self::Error)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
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
        let deadline = Box::pin(tokio::time::sleep(self.body_total));
        let mut req = req.map(|b| {
            Body::new(TotalDeadlineBody {
                inner: Body::new(b),
                deadline,
            })
        });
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

/// Refusals in flight at once; past that a refused connection is closed
/// without an answer rather than costing a task and a descriptor each.
const MAX_REFUSALS: usize = 64;

/// Write the refusal, half-close, and read what the client already sent (a
/// bounded amount, briefly): closing a socket with unread bytes resets it,
/// and the reset can destroy the `503` before the client reads it.
async fn refuse(mut stream: TcpStream, _slot: tokio::sync::OwnedSemaphorePermit) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        let _ = stream.write_all(OVER_CAP).await;
        let _ = stream.shutdown().await;
        let mut sink = [0u8; 1024];
        let mut drained = 0usize;
        while drained < 16 * 1024 {
            match stream.read(&mut sink).await {
                Ok(0) | Err(_) => break,
                Ok(n) => drained += n,
            }
        }
    })
    .await;
}

/// The key a peer is counted under: an IPv4-mapped IPv6 address counts as its
/// IPv4 address (a dual-stack socket reports either form for one host), and an
/// IPv6 address as its /64, the smallest block a single subscriber holds, so
/// one customer cannot spread across the addresses of its prefix.
fn peer_key(ip: std::net::IpAddr) -> std::net::IpAddr {
    match ip {
        std::net::IpAddr::V4(_) => ip,
        std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => std::net::IpAddr::V4(v4),
            None => {
                let mut o = v6.octets();
                o[8..].fill(0);
                std::net::IpAddr::V6(std::net::Ipv6Addr::from(o))
            }
        },
    }
}

/// Connections held per peer (see [`peer_key`]).
#[derive(Default)]
struct PeerCounts(std::sync::Mutex<std::collections::HashMap<std::net::IpAddr, usize>>);

struct PeerSlot {
    counts: Arc<PeerCounts>,
    ip: std::net::IpAddr,
}

impl PeerCounts {
    /// One more connection for `ip`, unless it already holds `limit`
    /// (`0` = no limit).
    fn enter(self: &Arc<Self>, ip: std::net::IpAddr, limit: usize) -> Option<PeerSlot> {
        let ip = peer_key(ip);
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let n = map.entry(ip).or_insert(0);
        if limit != 0 && *n >= limit {
            return None;
        }
        *n += 1;
        Some(PeerSlot {
            counts: self.clone(),
            ip,
        })
    }
}

impl Drop for PeerSlot {
    fn drop(&mut self) {
        let mut map = self.counts.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = map.get_mut(&self.ip) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                map.remove(&self.ip);
            }
        }
    }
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
    let refusals = Arc::new(Semaphore::new(MAX_REFUSALS));
    let peers = Arc::new(PeerCounts::default());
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
        let admitted = permits
            .clone()
            .try_acquire_owned()
            .ok()
            .and_then(|permit| Some((permit, peers.enter(peer.ip(), limits.max_per_peer)?)));
        let Some((permit, peer_slot)) = admitted else {
            crate::serve::metrics::connection_refused();
            if let Ok(slot) = refusals.clone().try_acquire_owned() {
                tokio::spawn(refuse(stream, slot));
            }
            continue;
        };
        let live = Arc::new(Live::new());
        let io = TokioIo::new(Tracked {
            inner: stream,
            live: live.clone(),
            write_idle: limits.write_idle,
            write_wait: None,
        });
        let service = TowerToHyperService::new(PerConnection {
            app: app.clone(),
            peer,
            live: live.clone(),
            body_total: limits.body_total,
        });
        let watch = graceful.watcher();
        let force = force.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _peer_slot = peer_slot;
            let _open = crate::serve::metrics::OpenConnection::new();
            let mut builder = Builder::new(TokioExecutor::new()).http1_only();
            builder
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(KEEP_ALIVE_IDLE);
            let conn = builder.serve_connection_with_upgrades(io, service);
            let mut conn = pin!(watch.watch(conn));
            // No timer while the connection is idle: the watcher sleeps until a
            // request head starts arriving, then until that head is overdue.
            loop {
                let due = live.head_deadline_in(limits.header_read);
                tokio::select! {
                    _ = &mut conn => break,
                    () = force.cancelled() => break,
                    () = async {
                        match due {
                            Some(d) => tokio::time::sleep(d).await,
                            None => live.head_begun.notified().await,
                        }
                    } => {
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
                "/upload",
                axum::routing::post(
                    |body: axum::body::Bytes| async move { body.len().to_string() },
                ),
            )
            .route(
                "/big",
                axum::routing::get(|| async {
                    let chunk = axum::body::Bytes::from(vec![b'x'; 1024 * 1024]);
                    Body::from_stream(futures::stream::iter(
                        (0..64).map(move |_| Ok::<_, Infallible>(chunk.clone())),
                    ))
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

    /// PR #1194 round 2 (R2S3): a body that trickles in just inside the idle
    /// limit is still cut at the total deadline.
    #[tokio::test]
    async fn a_body_that_trickles_past_the_total_deadline_is_cut() {
        let limits = HttpLimits {
            body_total: Duration::from_millis(800),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n")
            .await
            .unwrap();
        let started = Instant::now();
        let mut answer = Vec::new();
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if s.write_all(b"x").await.is_err() {
                break;
            }
            let mut b = [0u8; 256];
            if let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(5), s.read(&mut b)).await
            {
                answer.extend_from_slice(&b[..n]);
                if n == 0 || !answer.is_empty() {
                    break;
                }
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "still open after {:?}",
            started.elapsed()
        );
        let text = String::from_utf8_lossy(&answer).to_string();
        assert!(
            !text.ends_with("100"),
            "the body was never complete: {text}"
        );
        stop.cancel();
        handle.await.unwrap();
    }

    /// A client that stops reading a large response is dropped after the write
    /// timeout instead of pinning the connection.
    #[tokio::test]
    async fn a_client_that_stops_reading_is_dropped_after_the_write_timeout() {
        let limits = HttpLimits {
            write_idle: Duration::from_millis(400),
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut received = 0usize;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            match tokio::time::timeout(Duration::from_secs(3), s.read(&mut buf)).await {
                Ok(Ok(0)) | Ok(Err(_)) => break,
                Ok(Ok(n)) => received += n,
                Err(_) => panic!("the connection neither finished nor closed"),
            }
        }
        assert!(
            received < 64 * 1024 * 1024,
            "the whole response was delivered to a client that did not read it"
        );
        stop.cancel();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn one_peer_address_may_not_hold_more_than_its_share() {
        let limits = HttpLimits {
            max_per_peer: 1,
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
        stop.cancel();
        handle.await.unwrap();
    }

    /// The refusal is drained, not reset: a client that already sent its
    /// request still reads the `503`.
    #[tokio::test]
    async fn a_refused_client_that_sent_a_request_still_reads_the_503() {
        let limits = HttpLimits {
            max_connections: 1,
            ..HttpLimits::default()
        };
        let (addr, stop, handle) = start(limits).await;
        let _held = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut second = TcpStream::connect(addr).await.unwrap();
        second
            .write_all(b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nabcd")
            .await
            .unwrap();
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(3), second.read_to_string(&mut out))
            .await
            .expect("answered promptly")
            .expect("the 503 is read, not reset away");
        assert!(out.starts_with("HTTP/1.1 503"), "{out}");
        stop.cancel();
        handle.await.unwrap();
    }

    #[test]
    fn the_peer_counter_caps_and_forgets_idle_peers() {
        let counts = Arc::new(PeerCounts::default());
        let ip: std::net::IpAddr = "192.0.2.1".parse().unwrap();
        let a = counts.enter(ip, 2).expect("first");
        let b = counts.enter(ip, 2).expect("second");
        assert!(counts.enter(ip, 2).is_none(), "over the cap");
        assert!(counts.enter(ip, 0).is_some(), "0 means no cap");
        drop((a, b));
        assert!(
            counts.0.lock().unwrap().is_empty(),
            "idle peers are forgotten"
        );
    }

    /// PR #1194 round 3 (R3-6): the two forms of one dual-stack host, and the
    /// addresses of one /64, share a count.
    #[test]
    fn the_peer_counter_keys_on_the_host_not_the_address_form() {
        let counts = Arc::new(PeerCounts::default());
        let v4: std::net::IpAddr = "192.0.2.7".parse().unwrap();
        let mapped: std::net::IpAddr = "::ffff:192.0.2.7".parse().unwrap();
        let _a = counts.enter(v4, 1).expect("first");
        assert!(
            counts.enter(mapped, 1).is_none(),
            "mapped form is the same peer"
        );

        let one: std::net::IpAddr = "2001:db8:1:2:aaaa::1".parse().unwrap();
        let two: std::net::IpAddr = "2001:db8:1:2:bbbb::2".parse().unwrap();
        let other: std::net::IpAddr = "2001:db8:1:3::1".parse().unwrap();
        let _b = counts.enter(one, 1).expect("first in the /64");
        assert!(counts.enter(two, 1).is_none(), "same /64 is the same peer");
        assert!(
            counts.enter(other, 1).is_some(),
            "another /64 is another peer"
        );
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
