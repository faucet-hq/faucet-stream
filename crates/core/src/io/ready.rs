//! Row reads that skip the call wrapper when the row is already buffered.

use super::CallContext;
use crate::FaucetError;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

/// Run `fut` as the backend step `op` of `calls`, polling it once first.
///
/// A SQL source reads one buffered row per step; wrapping every row in
/// [`CallContext::call_once`] (a timeout, a cancel race, a redaction pass)
/// costs more than the row. A future that is ready on its first poll has
/// nothing to bound, so its result is returned straight away. A future that is
/// pending is handed, already polled, to the ordinary call and gets its full
/// timeout, deadline and cancel handling, so a stalled read can never skip
/// them.
///
/// The ready path keeps what the awaited path does for a step: the cancel and
/// deadline are checked first ([`CallContext::ensure_live`]) and an error is
/// redacted like any call's. Round-trip metering is not recorded there, so
/// pass a context whose metering is off (`with_roundtrip_metering(false)`),
/// as a per-row step context is; otherwise the counter would see only the
/// pending steps.
///
/// `fut` must tolerate being polled once with a waker that wakes nothing and
/// then again by the call (every `Future` must); a sqlx row stream is also safe
/// to drop and recreate.
pub async fn ready_first<T, Fut>(
    calls: &CallContext,
    op: &'static str,
    fut: Fut,
) -> Result<T, FaucetError>
where
    Fut: Future<Output = Result<T, FaucetError>>,
{
    calls.ensure_live(op)?;
    let mut fut = pin!(fut);
    // The context is dropped before any await (it is not `Send`).
    let polled = {
        let mut cx = Context::from_waker(Waker::noop());
        fut.as_mut().poll(&mut cx)
    };
    match polled {
        Poll::Ready(done) => done.map_err(|e| calls.redact_error(e)),
        Poll::Pending => calls.call_once(op, fut).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn ctx() -> CallContext {
        CallContext::new().with_roundtrip_metering(false)
    }

    #[tokio::test]
    async fn a_ready_future_is_returned_without_the_call_path() {
        let polls = AtomicUsize::new(0);
        let fut = async {
            polls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, FaucetError>(7)
        };
        assert_eq!(ready_first(&ctx(), "row", fut).await.unwrap(), 7);
        assert_eq!(polls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_pending_future_still_gets_the_attempt_timeout() {
        let calls = ctx().with_timeout(Duration::from_millis(50));
        let never = std::future::pending::<Result<(), FaucetError>>();
        let err = ready_first(&calls, "row", never).await.unwrap_err();
        assert!(matches!(err, FaucetError::Timeout { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn a_pending_future_that_becomes_ready_completes() {
        let mut yielded = false;
        let fut = std::future::poll_fn(move |cx| {
            if yielded {
                Poll::Ready(Ok::<_, FaucetError>(3))
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        });
        assert_eq!(ready_first(&ctx(), "row", fut).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn a_cancelled_context_refuses_even_a_ready_row() {
        let token = crate::CancellationToken::new();
        token.cancel();
        let calls = ctx().with_cancel(token);
        let err = ready_first(&calls, "row", async { Ok::<_, FaucetError>(1) })
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::Cancelled { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn an_error_on_the_ready_path_is_redacted_like_a_call_error() {
        let calls = ctx().with_redactor(std::sync::Arc::new(|t: &str| t.replace("hunter2", "***")));
        let fut = async {
            Err::<(), _>(FaucetError::HttpStatus {
                status: 500,
                url: "http://h/?pw=hunter2".into(),
                body: "bad hunter2".into(),
            })
        };
        match ready_first(&calls, "row", fut).await.unwrap_err() {
            FaucetError::HttpStatus { url, body, .. } => {
                assert!(!url.contains("hunter2") && !body.contains("hunter2"));
            }
            other => panic!("{other:?}"),
        }
    }
}
