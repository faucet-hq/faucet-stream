//! Postgres-backed run history (`serve-history-postgres`, Phase 5 of #127).
//! Connection setup only — the schema, statements, and `RunHistory` impl are
//! shared with SQLite via [`impl_sql_history!`](super::sql).

use super::HistoryError;
use super::sql::{Dialect, Stmts, classify_backend_error_with_context, impl_sql_history};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

impl_sql_history!(PostgresHistory, sqlx::PgPool, "BEGIN");

impl PostgresHistory {
    /// Connect, create the schema if absent, and return the backend. `lease_ttl`
    /// and `instance_id` drive instance-fenced orphan recovery (#146 H7).
    pub async fn connect(
        url: &str,
        idem_retention: Duration,
        lease_ttl: Duration,
        instance_id: String,
    ) -> Result<Self, HistoryError> {
        let pool = PgPoolOptions::new()
            .max_connections(super::sql::POOL_MAX_CONNECTIONS)
            .max_lifetime(super::sql::POOL_MAX_LIFETIME)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    let keepalive = super::sql::session_keepalive_sql(lease_ttl);
                    if let Err(e) = sqlx::Executor::execute(&mut *conn, keepalive.as_str()).await {
                        tracing::debug!(error = %e, "run history: TCP keepalive not set for this session");
                    }
                    Ok(())
                })
            })
            .before_acquire(|conn, meta| {
                Box::pin(async move {
                    Ok(super::sql::usable_connection(conn)
                        && !super::sql::opened_before_demotion(meta.age))
                })
            })
            .after_release(|_, meta| {
                Box::pin(async move { Ok(!super::sql::opened_before_demotion(meta.age)) })
            })
            .connect(url)
            .await
            .map_err(|e| classify_backend_error_with_context("Postgres connection failed", e))?;
        migrate_serialized(&pool).await?;
        Ok(Self::from_parts(
            pool,
            idem_retention,
            lease_ttl,
            instance_id,
            Stmts::new(Dialect::Postgres),
        ))
    }
}

/// Advisory-lock key the migration holds ("faucet" in ASCII).
const MIGRATION_LOCK: i64 = 0x6661_7563_6574;

/// How long an instance waits for another's migration before giving up.
const MIGRATION_LOCK_WAIT: Duration = Duration::from_secs(300);
/// How often a waiting instance tries for the lock.
const MIGRATION_LOCK_POLL: Duration = Duration::from_millis(200);

/// Run the migration under a session advisory lock, so instances starting
/// together take turns: Postgres does not make concurrent `CREATE TABLE IF NOT
/// EXISTS` of one table safe, and the loser would start degraded (#914).
///
/// The migration runs on a pool of its own whose connections wait at most a few
/// seconds for a table lock (`lock_timeout`), with no statement timeout so long
/// backfill reads are not cut. A queued `ALTER TABLE` makes every new query on
/// its table wait behind it, so the migration never waits long for one lock:
/// each statement retries a bounded number of times
/// ([`run_ddl`](super::sql::run_ddl)) and startup fails, rather than stalling
/// peers, when the lock is never free (#1168, R441).
async fn migrate_serialized(pool: &sqlx::PgPool) -> Result<(), HistoryError> {
    let lock_error =
        |e| classify_backend_error_with_context("taking the run-history migration lock", e);
    let timeout_ms = super::sql::migration_lock_timeout_ms();
    let set_timeouts = format!("SET lock_timeout = '{timeout_ms}ms'; SET statement_timeout = 0");
    let migration_pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |conn, _| {
            let set_timeouts = set_timeouts.clone();
            Box::pin(async move {
                sqlx::Executor::execute(&mut *conn, set_timeouts.as_str()).await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .map_err(lock_error)?;
    let mut lock = migration_pool.acquire().await.map_err(lock_error)?;
    // Waiting for another migrator's advisory lock is the one wait that may be
    // long. It polls with short statements instead of one blocking
    // `pg_advisory_lock`: the lock holder builds indexes CONCURRENTLY, which
    // waits for every older transaction in the database, and a waiter blocked
    // inside one statement is such a transaction, so the two would wait for
    // each other until the timeout.
    let deadline = std::time::Instant::now() + MIGRATION_LOCK_WAIT;
    loop {
        let got: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(MIGRATION_LOCK)
            .fetch_one(&mut *lock)
            .await
            .map_err(lock_error)?;
        if got {
            break;
        }
        if std::time::Instant::now() >= deadline {
            return Err(HistoryError::Backend(
                "taking the run-history migration lock: another instance held it for longer than \
                 the wait allows"
                    .into(),
            ));
        }
        #[allow(clippy::disallowed_methods)] // a startup poll, not a backend call
        tokio::time::sleep(MIGRATION_LOCK_POLL).await;
    }
    let migrated = super::sql::migrate!(&migration_pool, "BEGIN");
    // Ending the session releases its advisory lock, and the connection never
    // goes back to the pool still holding it.
    let _ = sqlx::Connection::close(lock.detach()).await;
    migration_pool.close().await;
    migrated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unreachable_database_fails_the_migration_lock() {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(500))
            .connect_lazy("postgres://u:p@127.0.0.1:1/x")
            .unwrap();
        let err = migrate_serialized(&pool).await.unwrap_err();
        assert!(err.to_string().contains("migration lock"), "{err}");
    }
}
