//! The accept loop both webhook servers run on.
//!
//! It is `axum::serve` with one addition: a header-read timeout. A connection
//! that opens a socket and then trickles (or never sends) its request head is
//! closed after [`HEADER_READ_TIMEOUT`] instead of holding a task and a file
//! descriptor for the whole collection window. Everything else matches
//! `axum::serve`: accept errors that are not per-connection back off for a
//! second, shutdown stops accepting and asks each connection to finish its
//! in-flight request (the caller bounds the wait), and HTTP/1 and HTTP/2 are
//! both served.

use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio::sync::watch;

/// How long a connection may take to send a complete request head.
pub(crate) const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// The address of the connection a request arrived on, added to every
/// request's extensions so a handler can bound what one peer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Peer(pub(crate) std::net::IpAddr);

/// Whether an `accept` error belongs to the one connection that failed (the
/// peer went away before it was accepted) rather than to the listener.
fn is_connection_error(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{ConnectionAborted, ConnectionRefused, ConnectionReset};
    matches!(
        e.kind(),
        ConnectionRefused | ConnectionAborted | ConnectionReset
    )
}

/// Serve `app` on `listener` until `stop` resolves, then let open connections
/// finish their in-flight request. Returns once every connection has closed.
pub(crate) async fn serve(
    listener: TcpListener,
    app: Router,
    stop: impl Future<Output = ()>,
) -> std::io::Result<()> {
    serve_with(listener, app, stop, HEADER_READ_TIMEOUT).await
}

pub(crate) async fn serve_with(
    listener: TcpListener,
    app: Router,
    stop: impl Future<Output = ()>,
    header_timeout: Duration,
) -> std::io::Result<()> {
    let mut stop = pin!(stop);
    let (closed_tx, closed_rx) = watch::channel(());
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    loop {
        let accepted = tokio::select! {
            r = listener.accept() => r,
            () = &mut stop => break,
        };
        let stream = match accepted {
            Ok((stream, peer)) => (stream, peer),
            Err(e) if is_connection_error(&e) => continue,
            Err(e) => {
                tracing::warn!(error = %e, "webhook accept failed; retrying in 1 s");
                #[allow(clippy::disallowed_methods)] // accept-error backoff, not a backend wait
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let (stream, peer) = stream;
        let service = TowerToHyperService::new(app.clone().layer(axum::Extension(Peer(peer.ip()))));
        let mut shutdown = shutdown_rx.clone();
        let closed = closed_rx.clone();
        tokio::spawn(async move {
            let mut builder = Builder::new(TokioExecutor::new());
            builder
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(header_timeout);
            let conn = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
            let mut conn = pin!(conn);
            tokio::select! {
                _ = conn.as_mut() => {}
                _ = shutdown.changed() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.as_mut().await;
                }
            }
            drop(closed);
        });
    }
    drop(shutdown_tx);
    drop(closed_rx);
    closed_tx.closed().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn listener() -> (TcpListener, std::net::SocketAddr) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        (l, a)
    }

    #[tokio::test]
    async fn every_request_carries_its_peer_address() {
        let (l, addr) = listener().await;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let app = Router::new().route(
            "/",
            axum::routing::get(|axum::Extension(p): axum::Extension<Peer>| async move {
                p.0.to_string()
            }),
        );
        let server = tokio::spawn(serve_with(
            l,
            app,
            async {
                let _ = stop_rx.await;
            },
            HEADER_READ_TIMEOUT,
        ));
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).await.unwrap();
        assert!(out.ends_with("127.0.0.1"), "{out}");
        let _ = stop_tx.send(());
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_connection_that_never_finishes_its_headers_is_closed() {
        let (l, addr) = listener().await;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let app = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let server = tokio::spawn(serve_with(
            l,
            app,
            async {
                let _ = stop_rx.await;
            },
            Duration::from_millis(200),
        ));
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n").await.unwrap();
        let mut buf = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut buf)).await;
        assert!(read.is_ok(), "the slow connection was not closed");
        // A complete request is still answered.
        let mut ok = tokio::net::TcpStream::connect(addr).await.unwrap();
        ok.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut body = String::new();
        ok.read_to_string(&mut body).await.unwrap();
        assert!(body.starts_with("HTTP/1.1 200"), "{body}");
        assert!(body.ends_with("ok"), "{body}");
        let _ = stop_tx.send(());
        assert!(
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn stopping_returns_once_idle_connections_have_closed() {
        let (l, addr) = listener().await;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let app = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let server = tokio::spawn(serve(l, app, async {
            let _ = stop_rx.await;
        }));
        let _idle = tokio::net::TcpStream::connect(addr).await.unwrap();
        #[allow(clippy::disallowed_methods)] // the test drives time directly
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = stop_tx.send(());
        let done = tokio::time::timeout(Duration::from_secs(5), server).await;
        assert!(done.is_ok(), "shutdown did not finish");
    }

    #[test]
    fn only_per_connection_accept_errors_are_skipped() {
        use std::io::{Error, ErrorKind};
        assert!(is_connection_error(&Error::from(
            ErrorKind::ConnectionReset
        )));
        assert!(!is_connection_error(&Error::from(ErrorKind::Other)));
    }
}
