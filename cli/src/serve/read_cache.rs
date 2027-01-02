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
    slot: tokio::sync::Mutex<Option<Entry<T>>>,
}

impl<T> ReadCache<T> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            slot: tokio::sync::Mutex::new(None),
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
        if let Some(e) = slot.as_ref()
            && e.generation == generation
            && e.at.elapsed() < self.ttl
        {
            return Ok(e.value.clone());
        }
        *slot = None;
        let value = Arc::new(build().await?);
        *slot = Some(Entry {
            at: Instant::now(),
            generation,
            value: value.clone(),
        });
        Ok(value)
    }
}

/// [`ReadCache`] per key, bounded: past `max_keys` the whole map is dropped
/// (a poll refills it), so a hostile key space cannot grow it.
pub struct KeyedReadCache<K, T> {
    ttl: Duration,
    max_keys: usize,
    map: std::sync::Mutex<HashMap<K, Arc<ReadCache<T>>>>,
}

impl<K: Hash + Eq + Clone, T> KeyedReadCache<K, T> {
    pub fn new(ttl: Duration, max_keys: usize) -> Self {
        Self {
            ttl,
            max_keys,
            map: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub async fn get<F, Fut, E>(&self, key: K, generation: u64, build: F) -> Result<Arc<T>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let cache = {
            let mut map = self.map.lock().unwrap_or_else(|p| p.into_inner());
            if !map.contains_key(&key) && map.len() >= self.max_keys {
                map.clear();
            }
            map.entry(key)
                .or_insert_with(|| Arc::new(ReadCache::new(self.ttl)))
                .clone()
        };
        cache.get(generation, build).await
    }
}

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
    pub attention: KeyedReadCache<String, serde_json::Value>,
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
            attention: KeyedReadCache::new(Duration::from_secs(10), 256),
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
