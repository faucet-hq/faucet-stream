//! Single-flight for *failures* (CORE-IO-M4).
//!
//! Every provider holds its lock across the token fetch, so concurrent callers
//! share a successful fetch through the cache. Without this, a failed fetch was
//! shared with nobody: each caller queued on the lock then ran its own full
//! retry sequence (N sequences against a struggling IdP, and a revoked rotating
//! refresh token sent N times). A caller whose [`Ticket`] predates a failure
//! that finished while it waited for the lock is covered by that attempt and
//! shares its error; a caller arriving later runs its own attempt, so recovery
//! is immediate and nothing is cached.

use faucet_core::FaucetError;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// A position in a provider's failure history, taken before the lock wait.
pub(crate) struct Ticket(u64);

#[derive(Default)]
pub(crate) struct Flight {
    epoch: AtomicU64,
    last: Mutex<Option<(u64, FaucetError)>>,
}

const SHARED: &str =
    " (shared with an earlier token request that failed while this call was waiting)";

/// A copy of `e` that keeps its class: callers' retry policies classify the
/// copy exactly as they would the original.
pub(crate) fn replica(e: &FaucetError) -> FaucetError {
    match e {
        FaucetError::Auth(s) => FaucetError::Auth(format!("{s}{SHARED}")),
        FaucetError::Config(s) => FaucetError::Config(s.clone()),
        FaucetError::Timeout { operation, after } => FaucetError::Timeout {
            operation: operation.clone(),
            after: *after,
        },
        FaucetError::RateLimited(d) => FaucetError::RateLimited(*d),
        FaucetError::HttpStatus { status, url, body } => FaucetError::HttpStatus {
            status: *status,
            url: url.clone(),
            body: format!("{body}{SHARED}"),
        },
        other if other.is_retriable() => FaucetError::HttpStatus {
            status: 503,
            url: String::new(),
            body: format!("{other}{SHARED}"),
        },
        other => FaucetError::Auth(format!("{other}{SHARED}")),
    }
}

impl Flight {
    /// Take before `state.lock().await`.
    pub(crate) fn ticket(&self) -> Ticket {
        Ticket(self.epoch.load(Ordering::Acquire))
    }

    /// After the lock and the cache check: the failure that covered this
    /// caller's need, if one finished since its ticket was taken.
    pub(crate) fn failed_since(&self, t: &Ticket, provider: &'static str) -> Option<FaucetError> {
        let g = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let (epoch, e) = g.as_ref()?;
        if *epoch > t.0 {
            metrics::counter!("faucet_auth_shared_failure_total", "provider" => provider)
                .increment(1);
            Some(replica(e))
        } else {
            None
        }
    }

    /// Under the provider lock, when a fetch failed. A cancelled caller learned
    /// nothing about the IdP, so `Cancelled` is not recorded.
    pub(crate) fn record(&self, e: &FaucetError) {
        if matches!(e, FaucetError::Cancelled { .. }) {
            return;
        }
        let epoch = self.epoch.fetch_add(1, Ordering::AcqRel) + 1;
        *self.last.lock().unwrap_or_else(|p| p.into_inner()) = Some((epoch, replica(e)));
    }

    /// Run `fetch`, recording a failure.
    pub(crate) async fn run<T, F>(&self, fetch: F) -> Result<T, FaucetError>
    where
        F: std::future::Future<Output = Result<T, FaucetError>>,
    {
        let r = fetch.await;
        if let Err(e) = &r {
            self.record(e);
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_waiter_before_the_failure_shares_it_and_a_latecomer_does_not() {
        let f = Flight::default();
        let waiter = f.ticket();
        f.record(&FaucetError::Auth("invalid_grant".into()));
        let shared = f.failed_since(&waiter, "t").expect("shared");
        assert!(shared.to_string().contains("invalid_grant"));
        assert!(shared.to_string().contains("shared with an earlier"));
        let latecomer = f.ticket();
        assert!(f.failed_since(&latecomer, "t").is_none());
    }

    #[test]
    fn the_failure_class_is_kept() {
        let t = replica(&FaucetError::Timeout {
            operation: "x".into(),
            after: Duration::from_secs(3),
        });
        assert!(matches!(t, FaucetError::Timeout { .. }) && t.is_retriable());
        let r = replica(&FaucetError::RateLimited(Duration::from_secs(2)));
        assert!(matches!(r, FaucetError::RateLimited(d) if d == Duration::from_secs(2)));
        let s = replica(&FaucetError::HttpStatus {
            status: 503,
            url: "u".into(),
            body: "b".into(),
        });
        assert!(s.is_retriable());
        let a = replica(&FaucetError::Auth("no".into()));
        assert!(!a.is_retriable());
        let c = replica(&FaucetError::Config("c".into()));
        assert!(matches!(c, FaucetError::Config(_)));
    }

    #[test]
    fn a_cancelled_call_is_not_recorded() {
        let f = Flight::default();
        let t = f.ticket();
        f.record(&FaucetError::Cancelled {
            operation: "x".into(),
        });
        assert!(f.failed_since(&t, "t").is_none());
    }
}
