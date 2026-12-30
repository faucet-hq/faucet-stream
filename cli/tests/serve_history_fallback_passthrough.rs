//! The fallback wrapper forwards the shard-release, trigger-edge and
//! conditional schedule-delete calls to a healthy primary (#1168).
#![cfg(feature = "serve")]

use faucet_cli::serve::history::fallback::FallbackHistory;
use faucet_cli::serve::history::memory::MemoryHistory;
use faucet_cli::serve::history::{Fence, RunHistory};
use std::time::Duration;

fn wrapped() -> FallbackHistory {
    FallbackHistory::healthy(
        Box::new(MemoryHistory::new(Duration::from_secs(60))),
        Duration::from_secs(60),
        "memory",
    )
}

#[tokio::test]
async fn a_healthy_fallback_forwards_edges_shards_and_schedule_deletes() {
    let h = wrapped();
    let n = h.trigger_edge_rise("q").await.unwrap().unwrap();
    assert_eq!(h.trigger_edge_pending("q").await.unwrap(), Some(n));
    h.trigger_edge_confirm("q", n).await.unwrap();
    assert_eq!(h.trigger_edge_pending("q").await.unwrap(), None);
    h.trigger_edge_retract("q", n).await.unwrap();

    assert!(!h.release_shard("r", "0", Fence::Unclaimed).await.unwrap());
    assert!(!h.schedule_delete_expecting("s", "id", 1).await.unwrap());
}
