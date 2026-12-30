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
