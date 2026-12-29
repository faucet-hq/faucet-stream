//! Check 29 (R321): a sink that qualifies its exactly-once watermark by
//! destination adopts, refuses or ignores a legacy (unqualified) row the way
//! `faucet_core::idempotency::plan_adoption` decides.

use faucet_core::idempotency::{adopt_legacy_watermark, format_token};
use faucet_core::{FaucetError, Sink};
use serde_json::{Value, json};
use std::future::Future;

fn rows() -> Vec<Value> {
    (1..=2)
        .map(|i| json!({ "id": i, "v": format!("v{i}") }))
        .collect()
}

/// Run the four resume cases against `sink`, which must be a watermark sink
/// (`supports_idempotent_writes`) pointed at an empty destination.
///
/// `seed_legacy(scope, token)` writes `token` under the **unqualified** key
/// `scope`, the way an earlier release stored it. Each case uses its own scope.
///
/// 1. legacy seq = state + 1, static destination: adopted (the qualified key
///    now holds it, the legacy row is untouched);
/// 2. legacy seq more than one ahead of the state: refused, nothing adopted;
/// 3. legacy seq = state + 1 but the destination is not static: refused;
/// 4. no legacy row: only the qualified key is written, and nothing is read
///    from or written to the legacy key.
#[allow(deprecated)] // the engine still drives these hooks until RFC 0014 phase 3b
pub async fn assert_legacy_watermark_adoption<F, Fut>(sink: &dyn Sink, seed_legacy: F)
where
    F: Fn(String, String) -> Fut,
    Fut: Future<Output = ()>,
{
    let label = sink.connector_name();

    let adopt = "legacy-adopt::row";
    seed_legacy(adopt.into(), format_token(5)).await;
    adopt_legacy_watermark(sink, adopt, 4, true)
        .await
        .unwrap_or_else(|e| panic!("[{label}] adoption of a legacy token at state+1 failed: {e}"));
    assert_eq!(
        sink.last_committed_token(adopt).await.unwrap(),
        Some(format_token(5)),
        "[{label}] the legacy token at state+1 was not adopted into the qualified key"
    );
    assert_eq!(
        sink.legacy_committed_token(adopt).await.unwrap(),
        Some(format_token(5)),
        "[{label}] adoption must leave the legacy row in place (rolling downgrade)"
    );

    let refuse = "legacy-refuse::row";
    seed_legacy(refuse.into(), format_token(9)).await;
    match adopt_legacy_watermark(sink, refuse, 4, true).await {
        Err(FaucetError::State(_)) => {}
        other => panic!("[{label}] a legacy token above state+1 must be refused, got {other:?}"),
    }
    assert_eq!(
        sink.last_committed_token(refuse).await.unwrap(),
        None,
        "[{label}] a refused legacy token must not reach the qualified key"
    );

    let dynamic = "legacy-dynamic::row";
    seed_legacy(dynamic.into(), format_token(3)).await;
    match adopt_legacy_watermark(sink, dynamic, 2, false).await {
        Err(FaucetError::State(_)) => {}
        other => panic!(
            "[{label}] a legacy token at state+1 must be refused for a non-static destination, got {other:?}"
        ),
    }
    assert_eq!(sink.last_committed_token(dynamic).await.unwrap(), None);

    let fresh = "legacy-none::row";
    sink.write_batch_idempotent(&rows(), fresh, &format_token(1))
        .await
        .unwrap_or_else(|e| panic!("[{label}] idempotent write failed: {e}"));
    adopt_legacy_watermark(sink, fresh, 0, true)
        .await
        .unwrap_or_else(|e| panic!("[{label}] resume with no legacy row failed: {e}"));
    assert_eq!(
        sink.last_committed_token(fresh).await.unwrap(),
        Some(format_token(1)),
        "[{label}] the qualified key must hold the written token"
    );
    assert_eq!(
        sink.legacy_committed_token(fresh).await.unwrap(),
        None,
        "[{label}] with no legacy row, the unqualified key must stay empty"
    );
}
