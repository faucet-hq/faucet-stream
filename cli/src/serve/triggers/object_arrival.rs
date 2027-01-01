//! `object_arrival` trigger: incremental S3/GCS prefix listing. The pure
//! `Cursor` decides which listed objects are new; the watcher (Task 13) does IO.

use super::context::TriggerEvent;
use super::enqueue::{self, FireOutcome};
use super::spec::{ArrivalMode, StartAt, StoreSpec};
use super::watcher::Watcher;
use crate::serve::state::ServerState;
use async_trait::async_trait;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use std::sync::Arc;
use std::time::Duration;

/// One listed object, decoupled from `object_store::ObjectMeta` so the cursor is
/// pure and testable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub last_modified: chrono::DateTime<chrono::Utc>,
    pub size: u64,
    pub etag: Option<String>,
}

/// Which listed objects are new. Remembers every object fired within
/// `lookback` of the newest one (by key, ETag and `last_modified`), so an
/// object that becomes listable after a newer one fired — a multipart upload
/// carries its start time, a slow writer an earlier one — is still fired
/// once, while an object already fired never is again. A rewritten object
/// (new ETag or time) is new.
#[derive(Debug)]
pub struct Cursor {
    /// `start_at: now`: objects last modified at or before this were there
    /// before the watcher started.
    floor: Option<chrono::DateTime<chrono::Utc>>,
    /// The newest `last_modified` fired.
    watermark: Option<chrono::DateTime<chrono::Utc>>,
    lookback: chrono::Duration,
    /// Fired objects within the window, by identity.
    seen: std::collections::HashMap<String, chrono::DateTime<chrono::Utc>>,
}

/// The default look-back window: 24 hours.
pub const DEFAULT_LOOKBACK: Duration = Duration::from_secs(86_400);

impl Default for Cursor {
    fn default() -> Self {
        Self {
            floor: None,
            watermark: None,
            lookback: chrono::Duration::from_std(DEFAULT_LOOKBACK).unwrap_or_default(),
            seen: std::collections::HashMap::new(),
        }
    }
}

fn identity(o: &ListedObject) -> String {
    let mut out = String::new();
    identity_into(&mut out, &o.key, o.last_modified, o.etag.as_deref());
    out
}

/// The identity text of an object, written into `out` (cleared first) so a
/// listing probes every object without allocating one.
fn identity_into(
    out: &mut String,
    key: &str,
    last_modified: chrono::DateTime<chrono::Utc>,
    etag: Option<&str>,
) {
    use std::fmt::Write as _;
    out.clear();
    let _ = write!(
        out,
        "{}\u{0}{}\u{0}{}",
        key,
        last_modified.timestamp_nanos_opt().unwrap_or_default(),
        etag.unwrap_or("")
    );
}

impl Cursor {
    /// Seed for `start_at: now` — ignore everything at/below `now`.
    pub fn starting_now(now: chrono::DateTime<chrono::Utc>) -> Self {
        Self {
            floor: Some(now),
            ..Self::default()
        }
    }

    /// Seed for `start_at: beginning` — emit every existing object once.
    pub fn starting_beginning() -> Self {
        Self::default()
    }

    /// The same cursor remembering fired objects for `lookback` behind the
    /// newest one.
    pub fn with_lookback(mut self, lookback: Duration) -> Self {
        self.lookback = chrono::Duration::from_std(lookback).unwrap_or(chrono::Duration::MAX);
        self
    }

    /// The oldest `last_modified` still considered: the watermark minus the
    /// look-back window.
    fn horizon(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.watermark.map(|w| {
            w.checked_sub_signed(self.lookback)
                .unwrap_or(chrono::DateTime::<chrono::Utc>::MIN_UTC)
        })
    }

    /// Return the listed objects not yet fired: after the start floor,
    /// within the look-back window, and not remembered. Does NOT record them
    /// — call [`Cursor::commit`] after a successful fire so a dropped fire is
    /// retried.
    pub fn new_objects(&self, listing: &[ListedObject]) -> Vec<ListedObject> {
        listing.iter().filter(|o| self.is_new(o)).cloned().collect()
    }

    /// Whether `o` is newer than the floor, within the look-back window, and
    /// not remembered — the per-object test behind [`Cursor::new_objects`].
    pub fn is_new(&self, o: &ListedObject) -> bool {
        self.floor.is_none_or(|f| o.last_modified > f)
            && self.horizon().is_none_or(|h| o.last_modified >= h)
            && !self.seen.contains_key(&identity(o))
    }

    /// [`Cursor::is_new`] for an object given by its parts, probing with the
    /// caller's scratch buffer: a listing of millions of objects allocates
    /// nothing per object (#1190, SERVE-AUTO-L13).
    fn is_new_parts(
        &self,
        key: &str,
        last_modified: chrono::DateTime<chrono::Utc>,
        etag: Option<&str>,
        scratch: &mut String,
    ) -> bool {
        if !(self.floor.is_none_or(|f| last_modified > f)
            && self.horizon().is_none_or(|h| last_modified >= h))
        {
            return false;
        }
        identity_into(scratch, key, last_modified, etag);
        !self.seen.contains_key(scratch.as_str())
    }

    /// Whether `o` is newer than every object fired so far.
    pub fn is_newest(&self, o: &ListedObject) -> bool {
        self.watermark.is_none_or(|w| o.last_modified > w)
    }

    /// Record `o` as fired, and forget objects that fell out of the window.
    pub fn commit(&mut self, o: &ListedObject) {
        self.record(o);
        self.prune();
    }

    /// Record `o` as fired without forgetting anything: a poll records every
    /// object it fired, then calls [`Cursor::prune`] once, so a large batch
    /// costs one scan of the remembered objects rather than one per object
    /// (#1168 R428).
    pub fn record(&mut self, o: &ListedObject) {
        if self.is_newest(o) {
            self.watermark = Some(o.last_modified);
        }
        self.seen.insert(identity(o), o.last_modified);
    }

    /// Forget fired objects that fell out of the look-back window.
    pub fn prune(&mut self) {
        if let Some(h) = self.horizon() {
            self.seen.retain(|_, lm| *lm >= h);
        }
    }
}

/// The durable form of a [`Cursor`], kept in the history's settings store
/// so a restart resumes where the watcher stopped.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct StoredCursor {
    /// The listing this cursor belongs to; a changed bucket or prefix starts
    /// over.
    bucket: String,
    #[serde(default)]
    prefix: Option<String>,
    #[serde(default)]
    floor: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    watermark: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    seen: Vec<(String, chrono::DateTime<chrono::Utc>)>,
}

impl Cursor {
    fn to_stored(&self, bucket: &str, prefix: Option<&str>) -> StoredCursor {
        let mut seen: Vec<_> = self.seen.iter().map(|(k, t)| (k.clone(), *t)).collect();
        seen.sort();
        StoredCursor {
            bucket: bucket.to_string(),
            prefix: prefix.map(str::to_string),
            floor: self.floor,
            watermark: self.watermark,
            seen,
        }
    }

    /// Take the fired state from `stored`, keeping this cursor's look-back.
    fn restore(&mut self, stored: StoredCursor) {
        self.floor = stored.floor;
        self.watermark = stored.watermark;
        self.seen = stored.seen.into_iter().collect();
    }
}

/// The settings-store key of a trigger's cursor.
fn cursor_key(trigger: &str) -> String {
    format!("trigger_cursor:{trigger}")
}

/// A stable digest of a batch's objects, so two batches with the same newest
/// time but different objects get different idempotency keys.
fn batch_digest(objects: &[ListedObject]) -> String {
    use sha2::Digest as _;
    let mut ids: Vec<String> = objects.iter().map(identity).collect();
    ids.sort();
    let mut h = sha2::Sha256::new();
    for id in &ids {
        h.update(id.as_bytes());
        h.update(b"\n");
    }
    h.finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Return type of [`ObjectArrivalWatcher::build_store`]: the constructed
/// store, the bucket name, and an optional key prefix.
type StoreTriple = (Arc<dyn ObjectStore>, String, Option<String>);

pub struct ObjectArrivalWatcher {
    name: String,
    store: Arc<dyn ObjectStore>,
    bucket: String,
    prefix: Option<String>,
    mode: ArrivalMode,
    poll: Duration,
    cursor: Cursor,
    /// Whether the stored cursor has been read, and a fresh one stored
    /// (once, before the first fire).
    resumed: bool,
    /// The last cursor write failed: every poll retries it, an empty one too.
    unsaved: bool,
    /// The cursor holds fired objects a write has not stored yet (`per_object`
    /// saves are coalesced, see [`SAVE_EVERY`]).
    dirty: bool,
    /// When the cursor was last stored.
    saved_at: Option<std::time::Instant>,
    compiled: Arc<super::compiled::CompiledTrigger>,
    /// Limit on the whole poll (`poll_timeout_secs`); `None` = unbounded.
    poll_timeout: Option<Duration>,
    /// Longest wait for the next listing page before the poll fails.
    page_timeout: Duration,
    /// The same store, listed page by page so a key object_store cannot
    /// read is skipped rather than failing the listing.
    pager: Option<Arc<dyn PaginatedListStore>>,
    /// `max_objects_per_poll`; `None` = the mode's default.
    max_objects: Option<u64>,
    /// Consecutive polls every live member advertised `trigger_keys_v2`.
    v2_observations: u32,
}

/// A `per_object` cursor is stored at most this often (#1190, SERVE-AUTO-L13).
/// A crash before the next write re-fires what fired since, under the same
/// deterministic idempotency keys, so the claim table answers with the
/// original runs: a replay, not a duplicate.
const SAVE_EVERY: Duration = Duration::from_secs(20);

/// A poll that fired more objects than this stores the cursor at once.
const SAVE_BURST: usize = 1_000;

/// Polls in a row every member must advertise the version-2 key capability
/// before it is adopted (and recorded for good).
const KEY_V2_OBSERVATIONS: u32 = 3;

/// Default most new objects one `per_object` poll holds: the oldest fire, the
/// rest wait for later polls (#1168, CORE-R22).
pub const DEFAULT_MAX_OBJECTS_PER_OBJECT: usize = 10_000;

/// Default ceiling of a `batch` poll, which must not fire part of a batch:
/// finding more fails the poll.
pub const DEFAULT_MAX_OBJECTS_PER_BATCH: usize = 1_000_000;

/// The shortest whole-listing deadline: a large prefix takes as long as it
/// takes while pages keep arriving, but not forever.
const MIN_LISTING_DEADLINE: Duration = Duration::from_secs(600);

/// An object ordered by `(last_modified, key)`, oldest first.
struct ByAge(ListedObject);

impl PartialEq for ByAge {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for ByAge {}
impl PartialOrd for ByAge {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ByAge {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .last_modified
            .cmp(&other.0.last_modified)
            .then_with(|| self.0.key.cmp(&other.0.key))
    }
}

/// The new objects one listing keeps, bounded. `per_object` keeps the oldest
/// `cap` (a max-heap evicts the newest), so what fires is always the oldest
/// and the watermark never passes an object still waiting; `batch` keeps all
/// and fails past `cap`, because a batch run covers every new object or none.
struct Candidates {
    batch: bool,
    cap: usize,
    held: std::collections::BinaryHeap<ByAge>,
    seen: usize,
    capped: bool,
    /// The scratch text identities are probed with.
    scratch: String,
}

impl Candidates {
    fn new(batch: bool, cap: usize) -> Self {
        Self {
            batch,
            cap: cap.max(1),
            held: std::collections::BinaryHeap::new(),
            seen: 0,
            capped: false,
            scratch: String::new(),
        }
    }

    fn push(&mut self, o: ListedObject) -> Result<(), String> {
        self.seen += 1;
        if self.batch && self.seen > self.cap {
            return Err(format!(
                "listing objects: more than {} new objects in one poll; a batch run covers every \
                 new object, so it is not split: raise max_objects_per_poll or use \
                 mode: per_object",
                self.cap
            ));
        }
        self.held.push(ByAge(o));
        if self.held.len() > self.cap {
            self.held.pop();
            self.capped = true;
        }
        Ok(())
    }

    fn into_sorted(self) -> (Vec<ListedObject>, bool) {
        let capped = self.capped;
        (
            self.held
                .into_sorted_vec()
                .into_iter()
                .map(|b| b.0)
                .collect(),
            capped,
        )
    }
}

/// Keys asked for per listing page.
const LIST_PAGE: usize = 1000;

/// Unreadable keys skipped in one poll before it gives up.
const MAX_UNREADABLE_KEYS: usize = 1000;

/// The key a listing error names when object_store cannot read it (an empty,
/// `.` or `..` segment, or a control character).
fn unreadable_key(e: &object_store::Error) -> Option<&str> {
    use object_store::path::Error as PathError;
    match e {
        object_store::Error::InvalidPath {
            source: PathError::EmptySegment { path } | PathError::BadSegment { path, .. },
        } => Some(path),
        _ => None,
    }
}

impl ObjectArrivalWatcher {
    /// Build the object_store client for the configured store.
    pub fn build_store(store: &StoreSpec) -> Result<StoreTriple, String> {
        Self::build_paged_store(store).map(|(triple, _)| triple)
    }

    /// [`Self::build_store`], with the same client as a page-by-page lister.
    pub fn build_paged_store(
        store: &StoreSpec,
    ) -> Result<(StoreTriple, Arc<dyn PaginatedListStore>), String> {
        match store {
            StoreSpec::S3 {
                bucket,
                prefix,
                region,
                endpoint,
            } => {
                let mut b = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
                if let Some(r) = region {
                    b = b.with_region(r);
                }
                if let Some(e) = endpoint {
                    b = b.with_endpoint(e).with_allow_http(true);
                }
                let s = Arc::new(b.build().map_err(|e| format!("building S3 client: {e}"))?);
                Ok(((s.clone(), bucket.clone(), prefix.clone()), s))
            }
            StoreSpec::Gcs { bucket, prefix } => {
                let s = Arc::new(
                    object_store::gcp::GoogleCloudStorageBuilder::from_env()
                        .with_bucket_name(bucket)
                        .build()
                        .map_err(|e| format!("building GCS client: {e}"))?,
                );
                Ok(((s.clone(), bucket.clone(), prefix.clone()), s))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        compiled: Arc<super::compiled::CompiledTrigger>,
        store: Arc<dyn ObjectStore>,
        bucket: String,
        prefix: Option<String>,
        mode: ArrivalMode,
        poll: Duration,
        start_at: StartAt,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Self {
        let cursor = match start_at {
            StartAt::Now => Cursor::starting_now(now),
            StartAt::Beginning => Cursor::starting_beginning(),
        };
        Self {
            name: compiled.name().to_string(),
            store,
            bucket,
            prefix,
            mode,
            poll,
            cursor,
            resumed: false,
            unsaved: false,
            dirty: false,
            saved_at: None,
            compiled,
            poll_timeout: None,
            page_timeout: super::watcher::default_poll_timeout(poll),
            pager: None,
            max_objects: None,
            v2_observations: 0,
        }
    }

    /// The key shape new events use. Once every live member has advertised
    /// the capability for [`KEY_V2_OBSERVATIONS`] polls in a row, the decision
    /// is stored for the trigger (a ratchet shared by every replica, read at
    /// each poll), so a later capability flap cannot move events back to the
    /// original keys; until then the original keys are used (#1168, CORE-R21).
    async fn key_version(&mut self, state: &ServerState) -> u8 {
        let history = state.history();
        let key = format!("trigger_keyv:{}", self.name);
        if matches!(history.meta_get(&key).await, Ok(Some(v)) if v == "2") {
            return 2;
        }
        match crate::runtime::server::members_have(
            state,
            crate::serve::history::CAP_TRIGGER_KEYS_V2,
        )
        .await
        {
            Ok(true) => self.v2_observations += 1,
            _ => self.v2_observations = 0,
        }
        if self.v2_observations >= KEY_V2_OBSERVATIONS && history.meta_put(&key, "2").await.is_ok()
        {
            return 2;
        }
        1
    }

    /// Bound the new objects one poll holds (`max_objects_per_poll`).
    #[must_use]
    pub fn with_max_objects(mut self, limit: Option<u64>) -> Self {
        self.max_objects = limit;
        self
    }

    /// How many new objects one poll may hold, by mode.
    fn object_cap(&self) -> usize {
        match (self.max_objects, self.mode) {
            (Some(n), _) => usize::try_from(n).unwrap_or(usize::MAX),
            (None, ArrivalMode::PerObject) => DEFAULT_MAX_OBJECTS_PER_OBJECT,
            (None, ArrivalMode::Batch) => DEFAULT_MAX_OBJECTS_PER_BATCH,
        }
    }

    /// The longest a whole listing may take: `poll_timeout_secs` when set,
    /// else the larger of the page limit and ten minutes.
    fn listing_deadline(&self) -> Duration {
        self.poll_timeout
            .unwrap_or_else(|| self.page_timeout.max(MIN_LISTING_DEADLINE))
    }

    /// List through `pager` (the same store, page by page).
    #[must_use]
    pub fn with_pager(mut self, pager: Arc<dyn PaginatedListStore>) -> Self {
        self.pager = Some(pager);
        self
    }

    /// Bound the whole poll (`poll_timeout_secs`); without it only each
    /// listing page is bounded.
    #[must_use]
    pub fn with_poll_timeout(mut self, limit: Option<Duration>) -> Self {
        self.poll_timeout = limit;
        self
    }

    /// Override how long the watcher waits for the next listing page.
    #[must_use]
    pub fn with_page_timeout(mut self, limit: Duration) -> Self {
        self.page_timeout = limit;
        self
    }

    /// Resume from the cursor a previous process stored, so objects that
    /// arrived while the server was down are still fired (`start_at: now`
    /// applies to the first start only) and fired ones are not fired again.
    ///
    /// A fresh cursor is stored before anything fires: until its start floor
    /// is durable a restart would take a later one and skip the objects that
    /// arrived in between, so a failed write fails the poll and the next poll
    /// tries again, keeping the floor taken at construction (#1168 R424).
    async fn resume(&mut self, state: &ServerState) -> Result<(), String> {
        if self.resumed {
            return Ok(());
        }
        let stored = state
            .history()
            .meta_get(&cursor_key(&self.name))
            .await
            .map_err(|e| format!("reading the stored cursor: {e}"))?;
        match stored.and_then(|s| serde_json::from_str::<StoredCursor>(&s).ok()) {
            Some(c) if c.bucket == self.bucket && c.prefix == self.prefix => self.cursor.restore(c),
            _ => {
                if !self.save(state).await {
                    return Err(
                        "storing the new cursor failed; nothing fires until its start is durable"
                            .into(),
                    );
                }
            }
        }
        self.resumed = true;
        Ok(())
    }

    /// Store the cursor; `false` when the write failed. A failure is logged
    /// and remembered, so every later poll retries it: the cursor is still
    /// held in memory, and a restart before the next good write re-fires
    /// (replay-safe through the idempotency keys) rather than skips.
    async fn save(&mut self, state: &ServerState) -> bool {
        let stored = self.cursor.to_stored(&self.bucket, self.prefix.as_deref());
        let Ok(text) = serde_json::to_string(&stored) else {
            return false;
        };
        match state
            .history()
            .meta_put(&cursor_key(&self.name), &text)
            .await
        {
            Ok(()) => {
                self.unsaved = false;
                self.dirty = false;
                self.saved_at = Some(std::time::Instant::now());
                true
            }
            Err(e) => {
                tracing::warn!(trigger = %self.name, error = %e, "could not store the object_arrival cursor");
                self.unsaved = true;
                false
            }
        }
    }

    /// Whether the last write is old enough for another.
    fn save_due(&self) -> bool {
        self.saved_at.is_none_or(|t| t.elapsed() >= SAVE_EVERY)
    }

    /// Whether this poll's cursor write may wait for [`SAVE_EVERY`]: only a
    /// `per_object` poll that fired a modest number of objects with no
    /// problem, on a server whose idempotency claims outlive several write
    /// intervals (so the replay after a crash is always answered).
    fn may_defer_save(&self, fired: usize, problem: bool, state: &ServerState) -> bool {
        matches!(self.mode, ArrivalMode::PerObject)
            && !problem
            && fired <= SAVE_BURST
            && state.idempotency_retention() > SAVE_EVERY * 4
    }

    /// Remember fired objects for `lookback` behind the newest one, so a
    /// late-visible object is still fired (default [`DEFAULT_LOOKBACK`]).
    pub fn with_lookback(mut self, lookback: Duration) -> Self {
        self.cursor = std::mem::take(&mut self.cursor).with_lookback(lookback);
        self
    }

    /// List the prefix, keeping only the objects the cursor has not fired:
    /// memory follows the new objects, not the size of the prefix.
    async fn list_new(&self) -> Result<Vec<ListedObject>, String> {
        let deadline = self.listing_deadline();
        let mut keep = Candidates::new(matches!(self.mode, ArrivalMode::Batch), self.object_cap());
        let listed = tokio::time::timeout(deadline, self.collect_new(&mut keep)).await;
        match listed {
            Err(_) => {
                super::metrics::listing_timeout(&self.name);
                return Err(format!(
                    "listing objects: the listing did not finish within {}s; raise \
                     poll_timeout_secs if the prefix is that large",
                    deadline.as_secs()
                ));
            }
            Ok(Err(e)) => {
                if e.contains("max_objects_per_poll") {
                    super::metrics::listing_capped(&self.name);
                }
                return Err(e);
            }
            Ok(Ok(())) => {}
        }
        let (objects, capped) = keep.into_sorted();
        if capped {
            super::metrics::listing_capped(&self.name);
            tracing::info!(
                trigger = %self.name,
                cap = self.object_cap(),
                "more new objects than one poll holds: the oldest fire now, the rest on later polls"
            );
        }
        Ok(objects)
    }

    async fn collect_new(&self, keep: &mut Candidates) -> Result<(), String> {
        if let Some(pager) = &self.pager {
            return self.list_paged(pager.as_ref(), keep).await;
        }
        let prefix_path = self.prefix.as_deref().map(faucet_core::object_path);
        let mut stream = self.store.list(prefix_path.as_ref());
        // Bound each wait for the store: a large prefix takes as long as it
        // takes while pages keep arriving (the whole listing has its own,
        // longer, deadline).
        loop {
            let next = tokio::time::timeout(self.page_timeout, stream.next())
                .await
                .map_err(|_| {
                    format!(
                        "listing objects: no response from the store within {}s",
                        self.page_timeout.as_secs()
                    )
                })?;
            let Some(meta) = next else { break };
            let meta = meta.map_err(|e| match unreadable_key(&e) {
                Some(key) => format!(
                    "listing objects: the store lists key {key:?}, which cannot be read as an \
                     object path; nothing in the prefix fires until it is removed"
                ),
                None => format!("listing objects: {e}"),
            })?;
            self.keep_if_new(meta, keep)?;
        }
        Ok(())
    }

    fn keep_if_new(
        &self,
        meta: object_store::ObjectMeta,
        keep: &mut Candidates,
    ) -> Result<(), String> {
        let key = meta.location.as_ref();
        if !self.cursor.is_new_parts(
            key,
            meta.last_modified,
            meta.e_tag.as_deref(),
            &mut keep.scratch,
        ) {
            return Ok(());
        }
        keep.push(ListedObject {
            key: key.to_string(),
            last_modified: meta.last_modified,
            size: meta.size,
            etag: meta.e_tag,
        })
    }

    /// [`Self::list_new`] page by page. A page holding a key object_store
    /// cannot read is asked for again in smaller pages until that key stands
    /// alone; it is then skipped (counted and logged) and the listing resumes
    /// right after it, so every other object in the prefix is still seen.
    async fn list_paged(
        &self,
        pager: &dyn PaginatedListStore,
        keep: &mut Candidates,
    ) -> Result<(), String> {
        let prefix = self
            .prefix
            .as_deref()
            .map(faucet_core::object_path)
            .filter(|p| !p.as_ref().is_empty())
            .map(|p| format!("{}/", p.as_ref()));
        let mut offset: Option<String> = None;
        let mut token: Option<String> = None;
        // Every continuation token this listing was given: a store that hands
        // one back (on any page, current or earlier) is in a pagination fault
        // and would loop; the poll fails and the cursor stays (#1168,
        // CORE-R22).
        let mut tokens_seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut size = LIST_PAGE;
        let mut skipped = 0usize;
        loop {
            let opts = PaginatedListOptions {
                offset: offset.clone(),
                max_keys: Some(size),
                page_token: token.clone(),
                ..Default::default()
            };
            let page = tokio::time::timeout(
                self.page_timeout,
                pager.list_paginated(prefix.as_deref(), opts),
            )
            .await
            .map_err(|_| {
                format!(
                    "listing objects: no response from the store within {}s",
                    self.page_timeout.as_secs()
                )
            })?;
            match page {
                Ok(page) => {
                    for meta in page.result.objects {
                        self.keep_if_new(meta, keep)?;
                    }
                    match page.page_token {
                        Some(t) => {
                            if !tokens_seen.insert(t.clone()) {
                                return Err("listing objects: the store repeated a page token \
                                     (pagination fault); nothing fires and the cursor is unchanged"
                                    .into());
                            }
                            token = Some(t);
                        }
                        None => return Ok(()),
                    }
                }
                Err(e) => {
                    let Some(key) = unreadable_key(&e) else {
                        return Err(format!("listing objects: {e}"));
                    };
                    if size > 1 {
                        size /= 2;
                        continue;
                    }
                    skipped += 1;
                    super::metrics::error(&self.name, "object_arrival");
                    tracing::warn!(
                        trigger = %self.name,
                        key = ?key,
                        "object skipped: its key cannot be read as an object path"
                    );
                    if skipped > MAX_UNREADABLE_KEYS {
                        return Err(format!(
                            "listing objects: more than {MAX_UNREADABLE_KEYS} keys in the prefix \
                             cannot be read as object paths (the last: {key:?})"
                        ));
                    }
                    offset = Some(key.to_string());
                    token = None;
                    tokens_seen.clear();
                    size = LIST_PAGE;
                }
            }
        }
    }
}

#[async_trait]
impl Watcher for ObjectArrivalWatcher {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "object_arrival"
    }

    fn poll_interval(&self) -> Duration {
        self.poll
    }

    fn poll_timeout(&self) -> Option<Duration> {
        self.poll_timeout
    }

    async fn stopped(&mut self, state: &ServerState) {
        if self.dirty {
            self.save(state).await;
        }
    }

    async fn poll(&mut self, state: &ServerState) -> Result<bool, super::watcher::PollError> {
        self.resume(state).await?;
        if self.unsaved || (self.dirty && self.save_due()) {
            self.save(state).await;
        }
        let mut new = self.list_new().await?;
        if new.is_empty() {
            return Ok(false);
        }
        // Deterministic order: oldest first so the watermark advances monotonically.
        new.sort_by(|a, b| {
            a.last_modified
                .cmp(&b.last_modified)
                .then(a.key.cmp(&b.key))
        });
        let fired_at = chrono::Utc::now().to_rfc3339();
        // The key shape every live member understands; a mixed cluster keeps
        // the original one until the rollout is done (#1168, CORE-R21).
        let key_v = self.key_version(state).await;
        let mut fired = false;
        let fired_count = new.len();
        // A fire a retry cannot fix (a config that does not load for this
        // object) is skipped past and reported, so one bad object cannot
        // stall the prefix (#789 SERVE-21); a transient one stops the poll
        // and is retried. Either way the poll reports the error, so the
        // supervisor backs off and marks the watcher unhealthy.
        let mut problem: Option<String> = None;

        match self.mode {
            ArrivalMode::PerObject => {
                for o in new {
                    let event = TriggerEvent::Object {
                        bucket: self.bucket.clone(),
                        key: o.key.clone(),
                        size: o.size,
                        last_modified: o.last_modified.to_rfc3339(),
                        etag: o.etag.clone(),
                        key_v,
                    };
                    match enqueue::fire(state, &self.compiled, event, &fired_at).await {
                        outcome if outcome.committed() => {
                            self.cursor.record(&o);
                            fired = true;
                        }
                        FireOutcome::Failed(e) | FireOutcome::Refused(e) => {
                            tracing::error!(
                                trigger = self.compiled.name(),
                                object = %o.key,
                                error = %e,
                                "object skipped: its run cannot start"
                            );
                            self.cursor.record(&o);
                            problem = Some(format!("object '{}' skipped: {e}", o.key));
                        }
                        FireOutcome::Error(e) => {
                            problem = Some(format!("object '{}': {e}", o.key));
                            break;
                        }
                        _ => break, // dropped (backpressure): retry next poll
                    }
                }
            }
            ArrivalMode::Batch => {
                let newest = new.iter().map(|o| o.last_modified).max().unwrap();
                // A batch holding a newer object than any fired keys on that
                // time (unique, it only grows); a batch of late objects only
                // shares its newest time with an earlier batch, so it also
                // keys on what it holds.
                let watermark = if key_v >= 2 || new.iter().any(|o| self.cursor.is_newest(o)) {
                    newest.to_rfc3339()
                } else {
                    format!("{}:late:{}", newest.to_rfc3339(), batch_digest(&new))
                };
                let event = TriggerEvent::ObjectBatch {
                    bucket: self.bucket.clone(),
                    count: new.len(),
                    watermark,
                    digest: batch_digest(&new),
                    key_v,
                };
                match enqueue::fire(state, &self.compiled, event, &fired_at).await {
                    outcome if outcome.committed() => {
                        for o in &new {
                            self.cursor.record(o);
                        }
                        fired = true;
                    }
                    FireOutcome::Failed(e) | FireOutcome::Refused(e) => {
                        tracing::error!(
                            trigger = self.compiled.name(),
                            objects = new.len(),
                            error = %e,
                            "batch skipped: its run cannot start"
                        );
                        for o in &new {
                            self.cursor.record(o);
                        }
                        problem = Some(format!("batch of {} skipped: {e}", new.len()));
                    }
                    FireOutcome::Error(e) => problem = Some(e),
                    _ => {} // dropped: cursor unchanged, retry next poll
                }
            }
        }
        if fired || problem.is_some() {
            self.cursor.prune();
            if self.may_defer_save(fired_count, problem.is_some(), state) && !self.save_due() {
                self.dirty = true;
            } else {
                self.save(state).await;
            }
        }
        match problem {
            Some(e) => Err(super::watcher::PollError::fired(e)),
            None => Ok(fired),
        }
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    use chrono::TimeZone;

    fn obj(key: &str, secs: i64) -> ListedObject {
        ListedObject {
            key: key.into(),
            last_modified: chrono::Utc.timestamp_opt(secs, 0).unwrap(),
            size: 1,
            etag: None,
        }
    }

    #[test]
    fn listed_objects_order_by_age_then_key() {
        let (a, b, c) = (obj("a", 5), obj("b", 5), obj("a", 9));
        assert!(ByAge(a.clone()) == ByAge(a.clone()));
        assert!(ByAge(a.clone()) != ByAge(b.clone()));
        assert_eq!(
            ByAge(a.clone()).partial_cmp(&ByAge(b.clone())),
            Some(std::cmp::Ordering::Less)
        );
        assert!(ByAge(c) > ByAge(b));
    }

    #[test]
    fn starting_now_ignores_existing() {
        let now = chrono::Utc.timestamp_opt(1000, 0).unwrap();
        let c = Cursor::starting_now(now);
        // Existing object at t=900 is older → not new.
        assert!(c.new_objects(&[obj("a", 900)]).is_empty());
        // Newer object at t=1100 → new.
        assert_eq!(c.new_objects(&[obj("b", 1100)]).len(), 1);
    }

    #[test]
    fn starting_beginning_emits_all_then_commits() {
        let mut c = Cursor::starting_beginning();
        let listing = vec![obj("a", 100), obj("b", 200)];
        let new = c.new_objects(&listing);
        assert_eq!(new.len(), 2);
        for o in &new {
            c.commit(o);
        }
        // After commit, none are new.
        assert!(c.new_objects(&listing).is_empty());
    }

    /// Recording a batch and pruning once leaves the cursor exactly as
    /// committing each object did, including what falls out of the window.
    #[test]
    fn recording_a_batch_then_pruning_once_matches_committing_each() {
        let lookback = Duration::from_secs(1_000);
        let batch: Vec<ListedObject> = (0..5_000).map(|i| obj(&format!("k{i}"), i)).collect();
        let mut each = Cursor::starting_beginning().with_lookback(lookback);
        for o in &batch {
            each.commit(o);
        }
        let mut once = Cursor::starting_beginning().with_lookback(lookback);
        for o in &batch {
            once.record(o);
        }
        assert_eq!(
            once.seen.len(),
            5_000,
            "nothing is forgotten before the prune"
        );
        once.prune();
        assert_eq!(once.watermark, each.watermark);
        assert_eq!(once.seen, each.seen);
        assert_eq!(once.seen.len(), 1_001, "only the look-back window is kept");
        assert!(once.new_objects(&batch[4_000..]).is_empty());
    }

    #[test]
    fn is_new_is_the_per_object_form_of_new_objects() {
        let mut c = Cursor::starting_beginning();
        let (a, b) = (obj("a", 100), obj("b", 200));
        c.commit(&a);
        assert!(!c.is_new(&a));
        assert!(c.is_new(&b));
        assert_eq!(c.new_objects(&[a, b.clone()]), vec![b]);
    }

    #[test]
    fn handles_ties_at_watermark() {
        let mut c = Cursor::starting_beginning();
        let a = obj("a", 100);
        c.commit(&c.new_objects(std::slice::from_ref(&a))[0].clone());
        // A second object at the SAME timestamp is still new (unseen key).
        let b = obj("b", 100);
        let new = c.new_objects(&[a.clone(), b.clone()]);
        assert_eq!(new, vec![b.clone()]);
        c.commit(&b);
        assert!(c.new_objects(&[a, b]).is_empty());
    }

    /// A multipart upload started before a small object that fired, and
    /// listed only after it, carries the older time: it is still fired, once.
    #[test]
    fn a_late_visible_object_is_fired_once() {
        let mut c = Cursor::starting_beginning();
        let small = obj("small", 610);
        c.commit(&small);
        let big = obj("big", 600);
        assert_eq!(
            c.new_objects(&[small.clone(), big.clone()]),
            vec![big.clone()]
        );
        c.commit(&big);
        assert!(c.new_objects(&[small.clone(), big.clone()]).is_empty());
        assert!(!c.is_newest(&big));
        // Rewritten in place (new ETag): new again.
        let mut rewritten = big.clone();
        rewritten.etag = Some("v2".into());
        assert_eq!(c.new_objects(&[rewritten.clone()]), vec![rewritten]);
    }

    #[test]
    fn objects_older_than_the_lookback_are_ignored_and_forgotten() {
        let mut c = Cursor::starting_beginning().with_lookback(Duration::from_secs(100));
        c.commit(&obj("a", 1000));
        assert!(c.new_objects(&[obj("old", 899)]).is_empty());
        assert_eq!(c.new_objects(&[obj("edge", 900)]).len(), 1);
        c.commit(&obj("b", 1200));
        assert!(!c.seen.contains_key(&identity(&obj("a", 1000))), "pruned");
        assert!(
            c.new_objects(&[obj("a", 1000)]).is_empty(),
            "outside the window"
        );
        let mut huge = Cursor::starting_beginning().with_lookback(Duration::MAX);
        huge.commit(&obj("a", 1000));
        assert_eq!(huge.new_objects(&[obj("ancient", 1)]).len(), 1);
    }

    #[test]
    fn late_batches_key_on_their_objects() {
        let a = vec![obj("a", 1), obj("b", 2)];
        let b = vec![obj("c", 2)];
        assert_ne!(batch_digest(&a), batch_digest(&b));
        let mut swapped = a.clone();
        swapped.reverse();
        assert_eq!(batch_digest(&a), batch_digest(&swapped), "order-free");
    }

    #[test]
    fn dropped_fire_is_retried_until_committed() {
        let mut c = Cursor::starting_beginning();
        let a = obj("a", 100);
        // new_objects without commit → still new next time (simulating a drop).
        assert_eq!(c.new_objects(std::slice::from_ref(&a)).len(), 1);
        assert_eq!(c.new_objects(std::slice::from_ref(&a)).len(), 1);
        c.commit(&a);
        assert!(c.new_objects(&[a]).is_empty());
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // the scripted store paces its own pages
mod listing_tests {
    use super::*;
    use crate::serve::triggers::spec::{RunTemplate, TriggerKind, TriggerSpec};

    /// A ListObjectsV2 endpoint over a fixed key set: honours `prefix`,
    /// `start-after`, `continuation-token` (the last key returned) and
    /// `max-keys`.
    struct FakeS3 {
        keys: Vec<&'static str>,
    }

    impl wiremock::Respond for FakeS3 {
        fn respond(&self, req: &wiremock::Request) -> wiremock::ResponseTemplate {
            let q: std::collections::HashMap<String, String> =
                req.url.query_pairs().into_owned().collect();
            let after = q
                .get("continuation-token")
                .or_else(|| q.get("start-after"))
                .cloned()
                .unwrap_or_default();
            let prefix = q.get("prefix").cloned().unwrap_or_default();
            let max: usize = q
                .get("max-keys")
                .and_then(|m| m.parse().ok())
                .unwrap_or(1000);
            let mut keys: Vec<&str> = self
                .keys
                .iter()
                .copied()
                .filter(|k| k.starts_with(prefix.as_str()) && *k > after.as_str())
                .collect();
            keys.sort_unstable();
            let more = keys.len() > max;
            keys.truncate(max);
            let mut xml =
                String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
            for k in &keys {
                xml.push_str(&format!(
                    "<Contents><Key>{k}</Key><Size>1</Size>\
                     <LastModified>2026-11-11T00:00:00.000Z</LastModified></Contents>"
                ));
            }
            if more {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    keys.last().unwrap()
                ));
            }
            xml.push_str("</ListBucketResult>");
            wiremock::ResponseTemplate::new(200).set_body_string(xml)
        }
    }

    /// The first start's floor must be durable before the watcher counts as
    /// started: a failed write fails the poll, and the retry stores the floor
    /// taken at construction, not a later one a restart would take (R424).
    #[tokio::test]
    async fn a_new_cursor_is_stored_before_the_watcher_starts() {
        use crate::serve::history::RunHistory as _;
        let history = Arc::new(crate::serve::test_support::Flaky {
            inner: Arc::new(crate::serve::history::memory::MemoryHistory::new(
                Duration::from_secs(60),
            )),
            down: Default::default(),
            writes_down: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        });
        let config = crate::serve::test_support::test_config();
        let state = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let floor = chrono::Utc::now() - chrono::Duration::hours(1);
        let mut watcher = ObjectArrivalWatcher::new(
            compiled(),
            Arc::new(object_store::memory::InMemory::new()),
            "b".into(),
            None,
            ArrivalMode::PerObject,
            Duration::from_secs(30),
            StartAt::Now,
            floor,
        );
        let err = watcher.poll(&state).await.unwrap_err();
        assert!(
            err.message.contains("storing the new cursor failed"),
            "{err}"
        );
        assert!(!watcher.resumed);
        assert!(
            history
                .meta_get(&cursor_key("drop"))
                .await
                .unwrap()
                .is_none()
        );

        history
            .writes_down
            .store(false, std::sync::atomic::Ordering::Release);
        assert!(!watcher.poll(&state).await.unwrap());
        assert!(watcher.resumed && !watcher.unsaved);
        let stored: StoredCursor = serde_json::from_str(
            &history
                .meta_get(&cursor_key("drop"))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(stored.floor, Some(floor), "the floor taken at construction");
    }

    /// PR #1194 review (AUTO-L13): a `per_object` cursor write waits for
    /// [`SAVE_EVERY`] after a modest poll, is never deferred for a batch, a
    /// burst, a problem or short idempotency retention, and a stopping watcher
    /// stores what it held back.
    #[tokio::test]
    async fn per_object_cursor_writes_are_coalesced_and_flushed_on_stop() {
        use crate::serve::history::RunHistory as _;
        let history = Arc::new(crate::serve::history::memory::MemoryHistory::new(
            Duration::from_secs(60),
        ));
        let mut config = crate::serve::test_support::test_config();
        config.idempotency_retention = Duration::from_secs(86_400);
        let state = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let mut watcher = ObjectArrivalWatcher::new(
            compiled(),
            Arc::new(object_store::memory::InMemory::new()),
            "b".into(),
            None,
            ArrivalMode::PerObject,
            Duration::from_secs(30),
            StartAt::Beginning,
            chrono::Utc::now(),
        );
        assert!(watcher.save_due(), "nothing stored yet");
        assert!(watcher.may_defer_save(1, false, &state));
        assert!(
            !watcher.may_defer_save(SAVE_BURST + 1, false, &state),
            "a burst"
        );
        assert!(!watcher.may_defer_save(1, true, &state), "a problem");
        let mut short = config.clone();
        short.idempotency_retention = Duration::from_secs(30);
        let short_state = ServerState::new(
            &short,
            None,
            tokio_util::sync::CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        assert!(
            !watcher.may_defer_save(1, false, &short_state),
            "claims must outlive several write intervals"
        );
        watcher.mode = ArrivalMode::Batch;
        assert!(
            !watcher.may_defer_save(1, false, &state),
            "batch saves each fire"
        );
        watcher.mode = ArrivalMode::PerObject;

        assert!(watcher.save(&state).await);
        assert!(!watcher.save_due(), "just stored");
        // A fired object that has not been stored yet is flushed on stop.
        watcher.cursor.record(&ListedObject {
            key: "a".into(),
            last_modified: chrono::Utc::now(),
            size: 1,
            etag: None,
        });
        watcher.dirty = true;
        watcher.stopped(&state).await;
        assert!(!watcher.dirty);
        let stored: StoredCursor = serde_json::from_str(
            &history
                .meta_get(&cursor_key("drop"))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(stored.seen.len(), 1);
    }

    /// PR #1194 review (AUTO-L13): probing by parts agrees with the per-object
    /// test for fired, unfired and rewritten objects.
    #[test]
    fn probing_by_parts_agrees_with_is_new() {
        use chrono::TimeZone;
        let mut c = Cursor::starting_beginning();
        let at = chrono::Utc.timestamp_opt(1_000, 0).unwrap();
        let fired = ListedObject {
            key: "k".into(),
            last_modified: at,
            size: 1,
            etag: Some("e1".into()),
        };
        c.commit(&fired);
        let mut scratch = String::new();
        for (etag, when) in [
            (Some("e1"), at),
            (Some("e2"), at),
            (None, at),
            (Some("e1"), at + chrono::Duration::seconds(1)),
        ] {
            let o = ListedObject {
                key: "k".into(),
                last_modified: when,
                size: 1,
                etag: etag.map(str::to_string),
            };
            assert_eq!(
                c.is_new_parts("k", when, etag, &mut scratch),
                c.is_new(&o),
                "{etag:?} {when}"
            );
        }
        assert!(!c.is_new_parts("k", at, Some("e1"), &mut scratch), "fired");
        assert!(c.is_new_parts("other", at, Some("e1"), &mut scratch));
    }

    fn compiled() -> Arc<super::super::compiled::CompiledTrigger> {
        Arc::new(super::super::compiled::CompiledTrigger {
            spec: TriggerSpec {
                name: "drop".into(),
                enabled: true,
                config: None,
                template: None,
                tenants: None,
                run: RunTemplate {
                    name: None,
                    labels: Default::default(),
                    timeout_secs: None,
                    selection: None,
                    depends_on: None,
                    pool: None,
                },
                kind: TriggerKind::Webhook {
                    methods: vec!["POST".into()],
                    dedupe_header: None,
                    debounce_secs: 0,
                    content_types: super::super::spec::default_webhook_content_types(),
                },
            },
            webhook_path: None,
        })
    }

    #[tokio::test]
    async fn an_unreadable_key_is_skipped_and_the_rest_still_fire() {
        let server = wiremock::MockServer::start().await;
        let mut keys = vec!["in//empty.csv", "in/b/./c.csv", "in/d.csv", "out/x.csv"];
        keys.extend([
            "in/a0.csv",
            "in/a1.csv",
            "in/a2.csv",
            "in/a3.csv",
            "in/a4.csv",
        ]);
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .and(wiremock::matchers::path("/b"))
            .respond_with(FakeS3 { keys })
            .mount(&server)
            .await;
        let s3 = Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name("b")
                .with_region("us-east-1")
                .with_access_key_id("k")
                .with_secret_access_key("s")
                .with_endpoint(server.uri())
                .with_allow_http(true)
                .build()
                .unwrap(),
        );
        let watcher = |pager: bool| {
            let w = ObjectArrivalWatcher::new(
                compiled(),
                s3.clone(),
                "b".into(),
                Some("in".into()),
                ArrivalMode::PerObject,
                Duration::from_secs(30),
                StartAt::Beginning,
                chrono::Utc::now(),
            );
            if pager { w.with_pager(s3.clone()) } else { w }
        };
        let listed: Vec<String> = watcher(true)
            .list_new()
            .await
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect();
        assert_eq!(
            listed,
            [
                "in/a0.csv",
                "in/a1.csv",
                "in/a2.csv",
                "in/a3.csv",
                "in/a4.csv",
                "in/d.csv"
            ]
        );
        // A store listed only as a stream reports the key it cannot read.
        let err = watcher(false).list_new().await.unwrap_err();
        assert!(err.contains("in//empty.csv"), "{err}");
    }

    /// A pager that answers from a script of `(objects, next token)` pages,
    /// in order, repeating the last page when the script runs out.
    struct Scripted {
        pages: Vec<(Vec<ListedObject>, Option<String>)>,
        calls: std::sync::atomic::AtomicUsize,
        delay: Option<Duration>,
    }

    #[async_trait]
    impl PaginatedListStore for Scripted {
        async fn list_paginated(
            &self,
            _prefix: Option<&str>,
            _opts: PaginatedListOptions,
        ) -> object_store::Result<object_store::list::PaginatedListResult> {
            let i = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(d) = self.delay {
                tokio::time::sleep(d).await;
            }
            let (objects, token) = self.pages[i.min(self.pages.len() - 1)].clone();
            Ok(object_store::list::PaginatedListResult {
                result: object_store::ListResult {
                    common_prefixes: Vec::new(),
                    objects: objects
                        .into_iter()
                        .map(|o| object_store::ObjectMeta {
                            location: object_store::path::Path::from(o.key),
                            last_modified: o.last_modified,
                            size: o.size,
                            e_tag: o.etag,
                            version: None,
                        })
                        .collect(),
                },
                page_token: token,
            })
        }
    }

    fn listed(key: &str, secs: i64) -> ListedObject {
        ListedObject {
            key: key.into(),
            last_modified: chrono::Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
            size: 1,
            etag: None,
        }
    }

    use chrono::TimeZone;

    fn watcher_over(
        pages: Vec<(Vec<ListedObject>, Option<String>)>,
        mode: ArrivalMode,
    ) -> ObjectArrivalWatcher {
        let pager = Arc::new(Scripted {
            pages,
            calls: Default::default(),
            delay: None,
        });
        ObjectArrivalWatcher::new(
            compiled(),
            Arc::new(object_store::memory::InMemory::new()),
            "b".into(),
            Some("in".into()),
            mode,
            Duration::from_secs(30),
            StartAt::Beginning,
            chrono::Utc::now(),
        )
        .with_pager(pager)
    }

    /// #1168 CORE-R22: a store that hands a page token back, on a page with
    /// objects or an empty one, or cycles A-B-A, fails the listing with a typed
    /// error instead of looping.
    #[tokio::test]
    async fn a_repeated_page_token_fails_the_listing() {
        let page = |key: &str, token: &str| (vec![listed(key, 1)], Some(token.to_string()));
        let same = watcher_over(
            vec![page("in/a", "t1"), page("in/b", "t1")],
            ArrivalMode::PerObject,
        );
        let err = same.list_new().await.unwrap_err();
        assert!(err.contains("repeated a page token"), "{err}");
        let cycle = watcher_over(
            vec![page("in/a", "A"), page("in/b", "B"), page("in/c", "A")],
            ArrivalMode::PerObject,
        );
        let err = cycle.list_new().await.unwrap_err();
        assert!(err.contains("repeated a page token"), "{err}");
        let empty = watcher_over(
            vec![page("in/a", "t1"), (Vec::new(), Some("t1".into()))],
            ArrivalMode::PerObject,
        );
        assert!(empty.list_new().await.is_err());
        let ends = watcher_over(
            vec![page("in/a", "t1"), (vec![listed("in/b", 2)], None)],
            ArrivalMode::PerObject,
        );
        assert_eq!(ends.list_new().await.unwrap().len(), 2);
    }

    /// A listing that never finishes fails at its whole-poll deadline.
    #[tokio::test(start_paused = true)]
    async fn a_listing_that_outlives_its_deadline_fails() {
        let pager = Arc::new(Scripted {
            pages: vec![(vec![listed("in/a", 1)], Some("t".into()))],
            calls: Default::default(),
            delay: Some(Duration::from_secs(1)),
        });
        let mut w = ObjectArrivalWatcher::new(
            compiled(),
            Arc::new(object_store::memory::InMemory::new()),
            "b".into(),
            None,
            ArrivalMode::PerObject,
            Duration::from_secs(30),
            StartAt::Beginning,
            chrono::Utc::now(),
        )
        .with_pager(pager.clone())
        .with_poll_timeout(Some(Duration::from_secs(5)));
        // Distinct tokens each page, so only the deadline can stop it.
        w.pager = Some(Arc::new(Endless(Default::default())));
        let err = w.list_new().await.unwrap_err();
        assert!(err.contains("did not finish within 5s"), "{err}");
    }

    struct Endless(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl PaginatedListStore for Endless {
        async fn list_paginated(
            &self,
            _prefix: Option<&str>,
            _opts: PaginatedListOptions,
        ) -> object_store::Result<object_store::list::PaginatedListResult> {
            let i = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(object_store::list::PaginatedListResult {
                result: object_store::ListResult {
                    common_prefixes: Vec::new(),
                    objects: Vec::new(),
                },
                page_token: Some(format!("t{i}")),
            })
        }
    }

    /// In `per_object` mode a backlog beyond the cap is drained oldest first
    /// over successive polls, never holding more than the cap.
    #[tokio::test]
    async fn a_per_object_backlog_beyond_the_cap_drains_oldest_first() {
        let objects: Vec<ListedObject> = (0..25)
            .rev()
            .map(|i| listed(&format!("in/{i:02}"), i))
            .collect();
        let mut w =
            watcher_over(vec![(objects, None)], ArrivalMode::PerObject).with_max_objects(Some(10));
        let first = w.list_new().await.unwrap();
        let keys: Vec<_> = first.iter().map(|o| o.key.clone()).collect();
        assert_eq!(keys.len(), 10);
        assert_eq!(keys[0], "in/00");
        assert_eq!(keys[9], "in/09", "the oldest ten, in order");
        for o in &first {
            w.cursor.record(o);
        }
        let second: Vec<_> = w
            .list_new()
            .await
            .unwrap()
            .iter()
            .map(|o| o.key.clone())
            .collect();
        assert_eq!(second[0], "in/10", "the next oldest follow");
        assert_eq!(second.len(), 10);
    }

    /// A batch never splits: past the ceiling the poll fails with the cursor
    /// untouched.
    #[tokio::test]
    async fn a_batch_over_the_ceiling_fails_loudly() {
        let objects: Vec<ListedObject> = (0..6).map(|i| listed(&format!("in/{i}"), i)).collect();
        let w = watcher_over(vec![(objects.clone(), None)], ArrivalMode::Batch)
            .with_max_objects(Some(5));
        let err = w.list_new().await.unwrap_err();
        assert!(err.contains("max_objects_per_poll"), "{err}");
        let ok = watcher_over(vec![(objects, None)], ArrivalMode::Batch).with_max_objects(Some(6));
        assert_eq!(ok.list_new().await.unwrap().len(), 6);
        assert_eq!(ok.object_cap(), 6,);
        let defaults = watcher_over(vec![(Vec::new(), None)], ArrivalMode::Batch);
        assert_eq!(defaults.object_cap(), DEFAULT_MAX_OBJECTS_PER_BATCH);
        let defaults = watcher_over(vec![(Vec::new(), None)], ArrivalMode::PerObject);
        assert_eq!(defaults.object_cap(), DEFAULT_MAX_OBJECTS_PER_OBJECT);
    }
}
