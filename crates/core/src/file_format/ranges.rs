//! Coalescing of ranged reads (GAP11-M1).
//!
//! A Parquet row group is read as one range per projected column chunk.
//! Fetching each as its own request costs a round trip apiece, so nearby
//! ranges are merged into one request and sliced apart again. The planning is
//! pure; [`get_coalesced`] runs a plan through a caller-supplied fetch.

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use std::future::Future;
use std::ops::Range;

/// Ranges this close (in bytes) are merged into one request.
pub const DEFAULT_COALESCE_GAP: u64 = 1 << 20;
/// Merged requests in flight at once.
pub const RANGE_CONCURRENCY: usize = 4;

/// One request and the original ranges it serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangePlan {
    /// The merged range to fetch.
    pub range: Range<u64>,
    /// `(index in the caller's list, original range)`, each inside `range`.
    pub parts: Vec<(usize, Range<u64>)>,
}

/// Merge ranges whose gap is at most `max_gap` while the merged length stays
/// at most `max_merged`. Zero-length ranges are served without a request
/// (they are not in any plan; [`get_coalesced`] returns empty bytes for
/// them). The caller validates every original range first.
pub fn plan_ranges(ranges: &[Range<u64>], max_gap: u64, max_merged: u64) -> Vec<RangePlan> {
    let mut order: Vec<usize> = (0..ranges.len())
        .filter(|&i| ranges[i].end > ranges[i].start)
        .collect();
    order.sort_by_key(|&i| (ranges[i].start, ranges[i].end));
    let mut plans: Vec<RangePlan> = Vec::new();
    for i in order {
        let r = ranges[i].clone();
        if let Some(last) = plans.last_mut() {
            let merged_end = last.range.end.max(r.end);
            if r.start <= last.range.end.saturating_add(max_gap)
                && merged_end - last.range.start <= max_merged
            {
                last.range.end = merged_end;
                last.parts.push((i, r));
                continue;
            }
        }
        plans.push(RangePlan {
            range: r.clone(),
            parts: vec![(i, r)],
        });
    }
    plans
}

/// The original ranges' bytes out of the merged fetch of `plan`.
pub fn slice_parts(merged: &Bytes, plan: &RangePlan) -> Vec<(usize, Bytes)> {
    plan.parts
        .iter()
        .map(|(i, r)| {
            let from = (r.start - plan.range.start) as usize;
            let to = (r.end - plan.range.start) as usize;
            (*i, merged.slice(from..to))
        })
        .collect()
}

/// Fetch `ranges` through `fetch`, merging nearby ones and running up to
/// [`RANGE_CONCURRENCY`] merged requests at once. The result is in the
/// caller's order; the first error wins and drops the requests in flight.
/// `fetch` must return exactly the bytes asked for (the callers check this).
pub async fn get_coalesced<F, Fut, E>(
    ranges: &[Range<u64>],
    max_gap: u64,
    max_merged: u64,
    fetch: F,
) -> Result<Vec<Bytes>, E>
where
    F: Fn(Range<u64>) -> Fut,
    Fut: Future<Output = Result<Bytes, E>>,
{
    let plans = plan_ranges(ranges, max_gap, max_merged);
    let fetched: Vec<Vec<(usize, Bytes)>> = futures::stream::iter(plans)
        .map(|plan| {
            let fut = fetch(plan.range.clone());
            async move {
                let merged = fut.await?;
                Ok::<_, E>(slice_parts(&merged, &plan))
            }
        })
        .buffered(RANGE_CONCURRENCY)
        .try_collect()
        .await?;
    let mut out = vec![Bytes::new(); ranges.len()];
    for (i, b) in fetched.into_iter().flatten() {
        out[i] = b;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearby_ranges_merge_and_distant_ones_do_not() {
        let plans = plan_ranges(&[0..10, 20..30, 1000..1010], 15, 1 << 20);
        assert_eq!(plans.len(), 2);
        assert_eq!(plans[0].range, 0..30);
        assert_eq!(plans[1].range, 1000..1010);
    }

    #[test]
    fn a_merge_never_exceeds_the_cap_and_input_order_is_kept() {
        let plans = plan_ranges(&[50..60, 0..10, 20..30], u64::MAX, 40);
        assert_eq!(plans.len(), 2, "{plans:?}");
        assert_eq!(plans[0].range, 0..30);
        assert_eq!(plans[1].range, 50..60);
        assert_eq!(plans[0].parts, vec![(1, 0..10), (2, 20..30)]);
    }

    #[test]
    fn zero_length_and_overlapping_ranges() {
        let plans = plan_ranges(&[5..5, 0..10, 5..15], 0, 100);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].range, 0..15);
        let plans = plan_ranges(&[u64::MAX - 5..u64::MAX, 0..1], 1 << 20, u64::MAX);
        assert_eq!(plans.len(), 2, "extremes must not overflow");
    }

    #[tokio::test]
    async fn reassembled_bytes_equal_per_range_reads() {
        let data: Vec<u8> = (0..=255u8).cycle().take(5000).collect();
        let ranges = vec![300..400, 0..10, 390..450, 4000..4500, 20..20, 4400..4999];
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let got = get_coalesced::<_, _, std::convert::Infallible>(&ranges, 100, 1 << 20, |r| {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let b = Bytes::copy_from_slice(&data[r.start as usize..r.end as usize]);
            async move { Ok(b) }
        })
        .await
        .unwrap();
        for (r, b) in ranges.iter().zip(&got) {
            assert_eq!(&b[..], &data[r.start as usize..r.end as usize], "{r:?}");
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn the_first_error_wins() {
        let err = get_coalesced(&[0..10, 5000..5010], 0, 100, |r| async move {
            if r.start == 0 {
                Ok(Bytes::from(vec![0u8; 10]))
            } else {
                Err("boom")
            }
        })
        .await
        .unwrap_err();
        assert_eq!(err, "boom");
    }
}
