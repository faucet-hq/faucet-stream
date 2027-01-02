//! Short-lived, single-flight caches for display reads (#1190, SERVE-API-M5,
//! L10, L11).
//!
//! Rule: a value from here may back a *list or summary* view only. An action
//! that decides something (admission, launch, run, approve, a detail read)
//! reads the store directly. A rebuild that fails returns its error and keeps
//! no entry, so a failing store never looks healthy. One rebuild runs at a
//! time; everyone else awaits it and then sees the fresh entry.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Entry<T> {
    at: Instant,
    generation: u64,
    value: Arc<T>,
}

/// One cached value with a time to live and a caller-supplied generation: a
/// bump of the generation makes the entry stale at once (a local write).
pub struct ReadCache<T> {
    ttl: Duration,
    slot: tokio::sync::Mutex<Slot<T>>,
}

struct Slot<T> {
    entry: Option<Entry<T>>,
    /// When the last bounded rebuild failed or timed out; callers queued
    /// behind it within [`FAILURE_MEMORY`] answer at once instead of each
    /// starting another rebuild against a store that is not answering.
    failed_at: Option<Instant>,
}

/// How long a failed bounded rebuild is remembered.
const FAILURE_MEMORY: Duration = Duration::from_secs(2);

impl<T> ReadCache<T> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            slot: tokio::sync::Mutex::new(Slot {
                entry: None,
                failed_at: None,
            }),
        }
    }

    /// The cached value when it is younger than the TTL and of this
    /// generation, else the result of `build` (which is then cached).
    pub async fn get<F, Fut, E>(&self, generation: u64, build: F) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let mut slot = self.slot.lock().await;
        if let Some(e) = slot.entry.as_ref()
            && e.generation == generation
            && e.at.elapsed() < self.ttl
        {
            return Ok(e.value.clone());
        }
        let value = Arc::new(build().await?);
        slot.entry = Some(Entry {
            at: Instant::now(),
            generation,
            value: value.clone(),
        });
        Ok(value)
    }

    /// [`get`](Self::get) with the rebuild bounded by `limit`: a store that
    /// hangs answers `on_timeout()` instead of holding every poller of the
    /// key behind one stuck build, and the callers queued behind a failed
    /// rebuild answer the same way for [`FAILURE_MEMORY`] without rebuilding.
    /// Nothing stale is ever returned: an expired entry is not served.
    pub async fn get_within<F, Fut, E>(
        &self,
        generation: u64,
        limit: Duration,
        on_timeout: impl FnOnce() -> E,
        build: F,
    ) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let mut slot = self.slot.lock().await;
        if let Some(e) = slot.entry.as_ref()
            && e.generation == generation
            && e.at.elapsed() < self.ttl
        {
            return Ok(e.value.clone());
        }
        if slot.failed_at.is_some_and(|f| f.elapsed() < FAILURE_MEMORY) {
            return Err(on_timeout());
        }
        match tokio::time::timeout(limit, build()).await {
            Ok(Ok(value)) => {
                let value = Arc::new(value);
                slot.failed_at = None;
                slot.entry = Some(Entry {
                    at: Instant::now(),
                    generation,
                    value: value.clone(),
                });
                Ok(value)
            }
            Ok(Err(e)) => {
                slot.failed_at = Some(Instant::now());
                Err(e)
            }
            Err(_) => {
                slot.failed_at = Some(Instant::now());
                Err(on_timeout())
            }
        }
    }
}

/// A keyed cache's per-key cache and when it was last used.
type KeyedEntry<T> = (Arc<ReadCache<T>>, Instant);

/// [`ReadCache`] per key, bounded: past `max_keys` the least recently used
/// key is evicted, so a hostile key space cannot grow it and cannot flush the
/// keys real pollers are using.
pub struct KeyedReadCache<K, T> {
    ttl: Duration,
    max_keys: usize,
    map: std::sync::Mutex<HashMap<K, KeyedEntry<T>>>,
}

impl<K: Hash + Eq + Clone, T> KeyedReadCache<K, T> {
    pub fn new(ttl: Duration, max_keys: usize) -> Self {
        Self {
            ttl,
            max_keys,
            map: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn cache_for(&self, key: K) -> Arc<ReadCache<T>> {
        let mut map = self.map.lock().unwrap_or_else(|p| p.into_inner());
        if !map.contains_key(&key) && map.len() >= self.max_keys {
            let oldest = map
                .iter()
                .min_by_key(|(_, (_, used))| *used)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                map.remove(&k);
            }
        }
        let entry = map
            .entry(key)
            .or_insert_with(|| (Arc::new(ReadCache::new(self.ttl)), Instant::now()));
        entry.1 = Instant::now();
        entry.0.clone()
    }

    pub async fn get<F, Fut, E>(&self, key: K, generation: u64, build: F) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.cache_for(key).get(generation, build).await
    }

    /// [`ReadCache::get_within`] for one key.
    pub async fn get_within<F, Fut, E>(
        &self,
        key: K,
        generation: u64,
        limit: Duration,
        on_timeout: impl FnOnce() -> E,
        build: F,
    ) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.cache_for(key)
            .get_within(generation, limit, on_timeout, build)
            .await
    }
}

/// How long a display read may rebuild before it answers "unavailable".
pub const BUILD_LIMIT: Duration = Duration::from_secs(8);

/// The caches one server keeps.
pub struct Caches {
    #[cfg(feature = "templates")]
    pub templates: ReadCache<Vec<crate::serve::history::templates::TemplateSummary>>,
    /// The composed compatibility index, keyed by a digest of every input.
    #[cfg(feature = "templates")]
    pub matrix: KeyedReadCache<String, serde_json::Value>,
    /// The policy summary's two catalog/registry scans, per policy content.
    pub policy_summary: KeyedReadCache<String, serde_json::Value>,
    /// The overview's re-authorisation attention group, per tenant scope.
    #[cfg(feature = "tenants")]
    pub reauth: KeyedReadCache<
        String,
        Option<
            crate::serve::handlers::overview::AttentionGroup<
                crate::serve::handlers::overview::ReauthConnection,
            >,
        >,
    >,
    pub nav_counts: KeyedReadCache<String, serde_json::Value>,
    /// The overview's failing-template-tests group.
    #[cfg(feature = "templates")]
    pub failing_templates: ReadCache<
        Option<
            crate::serve::handlers::overview::AttentionGroup<
                crate::serve::handlers::overview::FailingTemplate,
            >,
        >,
    >,
    /// The composed tenant list (connections and active runs per tenant), per
    /// scope.
    #[cfg(feature = "tenants")]
    pub tenant_views: KeyedReadCache<String, serde_json::Value>,
    /// The newest launches across templates, per limit.
    #[cfg(feature = "templates")]
    pub launches: KeyedReadCache<usize, serde_json::Value>,
}

impl Default for Caches {
    fn default() -> Self {
        Self {
            #[cfg(feature = "templates")]
            templates: ReadCache::new(Duration::from_secs(5)),
            #[cfg(feature = "templates")]
            matrix: KeyedReadCache::new(Duration::from_secs(3600), 4),
            policy_summary: KeyedReadCache::new(Duration::from_secs(30), 16),
            #[cfg(feature = "tenants")]
            reauth: KeyedReadCache::new(Duration::from_secs(10), 256),
            nav_counts: KeyedReadCache::new(Duration::from_secs(5), 256),
            #[cfg(feature = "templates")]
            failing_templates: ReadCache::new(Duration::from_secs(10)),
            #[cfg(feature = "tenants")]
            tenant_views: KeyedReadCache::new(Duration::from_secs(5), 64),
            #[cfg(feature = "templates")]
            launches: KeyedReadCache::new(Duration::from_secs(5), 16),
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time directly
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn caches_within_ttl_and_rebuilds_on_generation() {
        let c: ReadCache<u32> = ReadCache::new(Duration::from_secs(60));
        let n = AtomicUsize::new(0);
        let build = || async { Ok::<_, ()>(n.fetch_add(1, Ordering::SeqCst) as u32) };
        assert_eq!(*c.get(0, build).await.unwrap(), 0);
        assert_eq!(*c.get(0, build).await.unwrap(), 0);
        assert_eq!(*c.get(1, build).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn expires_and_never_caches_an_error() {
        let c: ReadCache<u32> = ReadCache::new(Duration::from_millis(10));
        assert!(c.get(0, || async { Err::<u32, _>("x") }).await.is_err());
        assert_eq!(*c.get(0, || async { Ok::<_, &str>(7) }).await.unwrap(), 7);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(*c.get(0, || async { Ok::<_, &str>(8) }).await.unwrap(), 8);
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_build() {
        let c = Arc::new(ReadCache::<u32>::new(Duration::from_secs(60)));
        let n = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (c, n) = (c.clone(), n.clone());
            tasks.push(tokio::spawn(async move {
                c.get(0, || async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok::<_, ()>(n.fetch_add(1, Ordering::SeqCst) as u32)
                })
                .await
                .unwrap();
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_hung_rebuild_times_out_and_queued_callers_answer_at_once() {
        let c = Arc::new(ReadCache::<u32>::new(Duration::from_secs(60)));
        let hung = async {
            c.get_within(
                0,
                Duration::from_millis(50),
                || "timeout",
                || async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok::<_, &str>(1)
                },
            )
            .await
        };
        assert_eq!(hung.await.unwrap_err(), "timeout");
        // The next caller does not start another rebuild behind the failure.
        let built = AtomicUsize::new(0);
        let again = c
            .get_within(
                0,
                Duration::from_millis(50),
                || "timeout",
                || async {
                    built.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, &str>(2)
                },
            )
            .await;
        assert_eq!(again.unwrap_err(), "timeout");
        assert_eq!(built.load(Ordering::SeqCst), 0);
        // After the failure memory passes, a working store is read again.
        tokio::time::sleep(FAILURE_MEMORY + Duration::from_millis(50)).await;
        let ok = c
            .get_within(
                0,
                Duration::from_millis(50),
                || "timeout",
                || async { Ok::<_, &str>(3) },
            )
            .await
            .unwrap();
        assert_eq!(*ok, 3);
    }

    #[tokio::test]
    async fn the_keyed_cache_evicts_the_least_recently_used_key() {
        let c: KeyedReadCache<String, u32> = KeyedReadCache::new(Duration::from_secs(60), 2);
        for (k, v) in [("a", 1), ("b", 2)] {
            c.get(k.into(), 0, || async { Ok::<_, ()>(v) })
                .await
                .unwrap();
        }
        // "a" is used again, so the new key evicts "b", not "a".
        c.get("a".into(), 0, || async { Ok::<_, ()>(9) })
            .await
            .unwrap();
        c.get("c".into(), 0, || async { Ok::<_, ()>(3) })
            .await
            .unwrap();
        assert_eq!(
            *c.get("a".into(), 0, || async { Ok::<_, ()>(9) })
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            *c.get("b".into(), 0, || async { Ok::<_, ()>(7) })
                .await
                .unwrap(),
            7
        );
    }

    #[tokio::test]
    async fn keyed_cache_is_per_key_and_bounded() {
        let c: KeyedReadCache<String, u32> = KeyedReadCache::new(Duration::from_secs(60), 2);
        let a = c
            .get("a".into(), 0, || async { Ok::<_, ()>(1) })
            .await
            .unwrap();
        let b = c
            .get("b".into(), 0, || async { Ok::<_, ()>(2) })
            .await
            .unwrap();
        assert_eq!((*a, *b), (1, 2));
        // a third key clears the map; "a" rebuilds
        c.get("c".into(), 0, || async { Ok::<_, ()>(3) })
            .await
            .unwrap();
        let a2 = c
            .get("a".into(), 0, || async { Ok::<_, ()>(9) })
            .await
            .unwrap();
        assert_eq!(*a2, 9);
    }
}
