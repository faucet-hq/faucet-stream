//! A store that does not measure bytes answers the defaulted byte probes
//! with "cannot say", so callers fall back to claiming.
#![cfg(feature = "conformance")]

use faucet_common_feed::{FeedStore, FeedUid, Seq, StalledStore, TenantId};
use faucet_core::io::CallContext;

#[tokio::test]
async fn the_defaulted_byte_probes_cannot_say() {
    let store = StalledStore::new();
    let calls = CallContext::new();
    let feed = FeedUid::generate();
    assert_eq!(
        store
            .reaches_bytes(&calls, &feed, Seq(1), 10, 5)
            .await
            .unwrap(),
        None
    );
    let tenant = TenantId::new("t-defaults").unwrap();
    assert_eq!(store.tenant_bytes(&calls, &tenant).await.unwrap(), None);
}

/// The defaulted `append_refs` copies the events and calls `append`: on a
/// store that never answers it waits through the call context like `append`
/// does, and ends with the context's timeout.
#[tokio::test]
async fn the_defaulted_append_refs_goes_through_append() {
    let store = StalledStore::new();
    let calls = CallContext::new().with_timeout(std::time::Duration::from_millis(50));
    let feed = FeedUid::generate();
    let event = faucet_common_feed::NewEvent::new("application/json", b"{}".to_vec());
    let err = store
        .append_refs(&calls, &feed, &[&event, &event])
        .await
        .expect_err("a stalled store never acknowledges");
    assert!(
        matches!(err, faucet_common_feed::FeedError::Call(_)),
        "{err:?}"
    );
}
