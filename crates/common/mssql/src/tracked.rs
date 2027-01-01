//! A dirty-aware connection pool for connectors that run manual transactions
//! (the MSSQL sink, R66).
//!
//! The stock [`ConnectionManager`] never reports a connection broken, so a
//! connection returned to the pool inside an open `BEGIN TRAN` (a write future
//! dropped mid-transaction) or after a statement was cut mid-TDS reaches the
//! next caller. [`TrackedClient`] carries that state with the connection, and
//! [`TrackedManager`] discards such a connection when its guard drops
//! (`has_broken`) and re-checks `@@TRANCOUNT` before handing one out
//! (`is_valid`, a backstop for a future dropped before it could be marked).

use std::ops::{Deref, DerefMut};
use std::time::Duration;

use bb8::{Pool, PooledConnection};
use faucet_core::FaucetError;

use crate::config::MssqlConnectionConfig;
use crate::pool::{ConnectionManager, MssqlClient, build_config};

/// How long the `@@TRANCOUNT` validation may take before the connection is
/// discarded.
pub const VALIDATE_TIMEOUT: Duration = Duration::from_secs(10);

/// A pooled client plus what the pool needs to know to retire it.
pub struct TrackedClient {
    client: MssqlClient,
    in_txn: bool,
    desynced: bool,
    /// A `BEGIN TRAN` is owed: the caller sends it in the same batch as its
    /// first statement ([`defer_begin`](Self::defer_begin)).
    pending_begin: bool,
}

impl TrackedClient {
    fn new(client: MssqlClient) -> Self {
        Self {
            client,
            in_txn: false,
            desynced: false,
            pending_begin: false,
        }
    }

    /// A `BEGIN TRAN` is about to be (or was) sent: until [`end_txn`](Self::end_txn)
    /// the pool discards this connection on release.
    pub fn begin_txn(&mut self) {
        self.in_txn = true;
    }

    /// The transaction was committed or rolled back.
    pub fn end_txn(&mut self) {
        self.in_txn = false;
        self.pending_begin = false;
    }

    /// Like [`begin_txn`](Self::begin_txn), for a `BEGIN TRAN` that travels in
    /// the same batch as the transaction's first statement (one round trip
    /// fewer): the connection is dirty from now on, and
    /// [`take_pending_begin`](Self::take_pending_begin) tells the caller the
    /// statement it is about to send must carry the `BEGIN TRAN`.
    pub fn defer_begin(&mut self) {
        self.in_txn = true;
        self.pending_begin = true;
    }

    /// Whether the owed `BEGIN TRAN` has not been sent yet.
    pub fn has_pending_begin(&self) -> bool {
        self.pending_begin
    }

    /// Take the owed `BEGIN TRAN`: `true` once, for the first statement.
    pub fn take_pending_begin(&mut self) -> bool {
        std::mem::take(&mut self.pending_begin)
    }

    /// A statement was cut mid-request: the stream may be desynced.
    pub fn mark_desynced(&mut self) {
        self.desynced = true;
    }

    /// Whether a statement was cut short and the stream was not replaced.
    pub fn is_desynced(&self) -> bool {
        self.desynced
    }

    /// Whether the pool will discard this connection when it is released.
    pub fn is_dirty(&self) -> bool {
        self.in_txn || self.desynced
    }

    /// Swap in a freshly connected client; the connection is clean again.
    pub fn replace_client(&mut self, fresh: MssqlClient) -> MssqlClient {
        self.in_txn = false;
        self.desynced = false;
        self.pending_begin = false;
        std::mem::replace(&mut self.client, fresh)
    }
}

impl Deref for TrackedClient {
    type Target = MssqlClient;
    fn deref(&self) -> &MssqlClient {
        &self.client
    }
}

impl DerefMut for TrackedClient {
    fn deref_mut(&mut self) -> &mut MssqlClient {
        &mut self.client
    }
}

/// The `bb8` manager behind [`TrackedPool`]: [`ConnectionManager`] plus
/// discard-when-dirty and a `@@TRANCOUNT` check.
#[derive(Debug)]
pub struct TrackedManager(ConnectionManager);

impl TrackedManager {
    /// A manager over `config` (see [`ConnectionManager::new`]).
    pub fn new(config: tiberius::Config) -> Self {
        Self(ConnectionManager::new(config))
    }
}

impl bb8::ManageConnection for TrackedManager {
    type Connection = TrackedClient;
    type Error = tiberius::error::Error;

    async fn connect(&self) -> Result<Self::Connection, Self::Error> {
        self.0.connect().await.map(TrackedClient::new)
    }

    async fn is_valid(&self, conn: &mut Self::Connection) -> Result<(), Self::Error> {
        if conn.is_dirty() {
            return Err(tiberius::error::Error::Protocol(
                "connection is mid-transaction or desynced".into(),
            ));
        }
        let check = async {
            let row = conn
                .simple_query("SELECT @@TRANCOUNT")
                .await?
                .into_row()
                .await?;
            Ok::<_, tiberius::error::Error>(
                row.and_then(|r| r.get::<i32, _>(0)).unwrap_or_default(),
            )
        };
        match tokio::time::timeout(VALIDATE_TIMEOUT, check).await {
            Ok(Ok(0)) => Ok(()),
            Ok(Ok(open)) => {
                tracing::warn!(
                    open,
                    "MSSQL: discarding a pooled connection with an open transaction"
                );
                metrics::counter!("faucet_mssql_connections_discarded_total", "reason" => "open_transaction")
                    .increment(1);
                Err(tiberius::error::Error::Protocol(
                    "pooled connection has an open transaction".into(),
                ))
            }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(tiberius::error::Error::Protocol(
                "connection validation timed out".into(),
            )),
        }
    }

    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        let dirty = conn.is_dirty();
        if dirty {
            metrics::counter!("faucet_mssql_connections_discarded_total", "reason" => "dirty")
                .increment(1);
        }
        dirty
    }
}

/// A `bb8` pool of [`TrackedClient`]s.
pub type TrackedPool = Pool<TrackedManager>;
/// A connection checked out of a [`TrackedPool`].
pub type TrackedPooledConnection<'a> = PooledConnection<'a, TrackedManager>;

/// [`build_pool`](crate::build_pool) for a [`TrackedPool`].
pub async fn build_tracked_pool(
    cfg: &MssqlConnectionConfig,
    max_connections: u32,
) -> Result<TrackedPool, FaucetError> {
    let manager = TrackedManager::new(build_config(cfg)?);
    let pool = Pool::builder()
        .max_size(max_connections.max(1))
        .build(manager)
        .await
        .map_err(|e| FaucetError::Config(format!("MSSQL pool build failed: {e}")))?;
    pool.get()
        .await
        .map_err(|e| FaucetError::Config(format!("MSSQL connection failed: {e}")))?;
    Ok(pool)
}

/// [`replace_connection_within`](crate::replace_connection_within) for a
/// tracked connection: on success the connection is clean again; on failure it
/// stays desynced, so the pool discards it on release.
pub async fn replace_tracked_connection_within(
    cfg: &MssqlConnectionConfig,
    conn: &mut TrackedPooledConnection<'_>,
    ctx: &faucet_core::CallContext,
) -> Result<(), FaucetError> {
    conn.mark_desynced();
    let fresh = crate::pool::fresh_client(cfg, ctx).await?;
    drop(conn.replace_client(fresh));
    Ok(())
}
