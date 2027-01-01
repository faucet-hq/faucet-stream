//! [`AzureBackend`]: the shared file writer's storage on an Azure Blob
//! container (#777, #886), over the Azure Blob [`ObjectClient`].
//!
//! A blob up to [`PART_BYTES`] is one `Put Blob`; a larger one is uploaded
//! as blocks (up to `concurrency` in flight) and committed with one
//! `Put Block List`, which is what makes it visible — a failed upload is
//! aborted and leaves nothing behind.

use async_trait::async_trait;
use faucet_common_file::write::{
    BoxFuture, MultipartClient, MultipartUpload, NameTemplate, ObjectClient, RemoteBackend,
};
use faucet_core::CallExt as _;
use faucet_core::FaucetError;
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::observability::RoundtripRecorder;
use futures::StreamExt;
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Block size for large blobs; also the single-`put` limit.
pub const PART_BYTES: usize = 8 * 1024 * 1024;

struct AzureObjects {
    store: Arc<dyn ObjectStore>,
    /// Lists by a raw key prefix, a page per request, when the store has it.
    paginated: Option<Arc<dyn PaginatedListStore>>,
    container: String,
    part_bytes: usize,
    concurrency: usize,
    roundtrips: Arc<faucet_core::observability::RecorderSlot>,
    /// The run's call context (#880) every request runs through, once.
    calls: Arc<faucet_core::CallSlot>,
    /// The prefixes already checked for blobs under the encoded name
    /// ([`Self::warn_about_legacy_names`]): per output, bounded.
    legacy_checked: Mutex<HashSet<String>>,
}

/// The most prefixes one output checks for blobs under the encoded name: a
/// dated prefix per run would otherwise grow the set for the life of the sink.
const MAX_LEGACY_CHECKS: usize = 256;

fn err(what: &str, key: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("azure {what} error for key '{key}': {e}"))
}

/// The directory part of a key prefix: `object_store` lists whole path
/// segments, so `a/b-` lists `a/` and is filtered client-side.
fn list_root(prefix: &str) -> Option<ObjectPath> {
    prefix
        .rfind('/')
        .map(|i| faucet_core::object_path(&prefix[..i]))
        .filter(|p| !p.as_ref().is_empty())
}

impl AzureObjects {
    /// List the keys starting with `prefix` server-side (`prefix=` on List
    /// Blobs), one request per page, rather than every blob under its
    /// directory.
    async fn list_by_prefix(
        &self,
        store: &dyn PaginatedListStore,
        prefix: &str,
    ) -> Result<Vec<String>, FaucetError> {
        let raw = (!prefix.is_empty()).then_some(prefix);
        let mut keys = Vec::new();
        let mut token = None;
        let mut seen = HashSet::new();
        loop {
            self.roundtrips.record("list");
            let opts = PaginatedListOptions {
                page_token: token.take(),
                ..Default::default()
            };
            let page = store
                .list_paginated(raw, opts)
                .within(&self.calls, "list")
                .await?
                .map_err(|e| err("list", prefix, e))?;
            token = page.page_token.filter(|next| !next.is_empty());
            if let Some(next) = &token
                && !seen.insert(next.clone())
            {
                return Err(err("list", prefix, "repeated continuation token"));
            }
            keys.extend(
                page.result
                    .objects
                    .into_iter()
                    .map(|m| m.location.to_string())
                    .filter(|k| k.starts_with(prefix)),
            );
            if token.is_none() {
                return Ok(keys);
            }
        }
    }

    /// One listing by exactly `prefix`.
    async fn list_raw(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        if let Some(paginated) = &self.paginated {
            return self.list_by_prefix(paginated.as_ref(), prefix).await;
        }
        let root = list_root(prefix);
        self.roundtrips.record("list");
        let mut listing = self.store.list(root.as_ref());
        let mut keys = Vec::new();
        while let Some(meta) = listing.next().within(&self.calls, "list").await? {
            let meta = meta.map_err(|e| err("list", prefix, e))?;
            let key = meta.location.to_string();
            if key.starts_with(prefix) {
                keys.push(key);
            }
        }
        Ok(keys)
    }

    /// Releases before the raw-key fix wrote and listed blobs under the
    /// *percent-encoded* name (`a#b` was stored as `a%23b`). Those blobs are
    /// invisible to a listing by the raw prefix: numbered-part discovery,
    /// `if_exists: error` and overwrite cleanup do not see them. Look once per
    /// prefix and say so, naming what was found.
    async fn warn_about_legacy_names(&self, prefix: &str) {
        let legacy = ObjectPath::from(prefix).as_ref().to_string();
        // `Path::from` also drops surrounding slashes: only a changed
        // *character* means an older release stored the name encoded.
        if legacy == prefix.trim_matches('/') {
            return;
        }
        let first = self
            .legacy_checked
            .lock()
            .map(|mut seen| seen.len() < MAX_LEGACY_CHECKS && seen.insert(prefix.to_string()))
            .unwrap_or(false);
        if !first {
            return;
        }
        match self.list_raw(&legacy).await {
            Ok(found) if !found.is_empty() => tracing::warn!(
                container = %self.container,
                prefix,
                legacy_prefix = %legacy,
                count = found.len(),
                first = %found[0],
                "azure sink: blobs written by an older release under the percent-encoded name \
                 exist; they are no longer seen as this output's files (part numbering, \
                 `if_exists: error` and overwrite cleanup ignore them). Rename or remove them"
            ),
            Ok(_) => {}
            Err(e) => tracing::debug!(error = %e, "azure sink: legacy-name check skipped"),
        }
    }
}

#[async_trait]
impl ObjectClient for AzureObjects {
    fn describe(&self, key: &str) -> String {
        format!("az://{}/{key}", self.container)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let keys = self.list_raw(prefix).await?;
        self.warn_about_legacy_names(prefix).await;
        Ok(keys)
    }

    async fn exists(&self, key: &str) -> Result<bool, FaucetError> {
        self.roundtrips.record("head");
        match self
            .store
            .head(&faucet_core::object_path(key))
            .within(&self.calls, "head")
            .await?
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(err("head", key, e)),
        }
    }

    async fn download(&self, key: &str, to: &Path) -> Result<(), FaucetError> {
        use tokio::io::AsyncWriteExt as _;
        self.roundtrips.record("get");
        let got = self
            .store
            .get(&faucet_core::object_path(key))
            .within(&self.calls, "get")
            .await?
            .map_err(|e| err("get", key, e))?;
        let mut stream = got.into_stream();
        let mut file = tokio::fs::File::create(to)
            .await
            .map_err(|e| err("create local copy", key, e))?;
        while let Some(chunk) = stream.next().within(&self.calls, "get").await? {
            let chunk = chunk.map_err(|e| err("download", key, e))?;
            file.write_all(&chunk)
                .await
                .map_err(|e| err("download", key, e))?;
        }
        file.flush().await.map_err(|e| err("download", key, e))
    }

    fn supports_create_new(&self) -> bool {
        true
    }

    async fn create_new(&self, key: &str, bytes: &[u8]) -> Result<bool, FaucetError> {
        self.roundtrips.record("claim");
        let opts = object_store::PutOptions {
            mode: object_store::PutMode::Create,
            ..Default::default()
        };
        match self
            .store
            .put_opts(
                &faucet_core::object_path(key),
                bytes::Bytes::from(bytes.to_vec()).into(),
                opts,
            )
            .within(&self.calls, "claim")
            .await?
        {
            Ok(_) => Ok(true),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => Ok(false),
            Err(e) => Err(err("create object", key, e)),
        }
    }

    async fn upload(&self, from: &Path, key: &str) -> Result<(), FaucetError> {
        use tokio::io::AsyncReadExt as _;
        let path = faucet_core::object_path(key);
        let len = tokio::fs::metadata(from)
            .await
            .map_err(|e| err("stat local file", key, e))?
            .len() as usize;
        if len <= self.part_bytes {
            let body = tokio::fs::read(from)
                .await
                .map_err(|e| err("read local file", key, e))?;
            self.roundtrips.record("put");
            self.store
                .put(&path, bytes::Bytes::from(body).into())
                .within(&self.calls, "put")
                .await?
                .map_err(|e| err("put object", key, e))?;
            return Ok(());
        }
        let mut file = tokio::fs::File::open(from)
            .await
            .map_err(|e| err("open local file", key, e))?;
        let upload = self
            .store
            .put_multipart(&path)
            .within(&self.calls, "put")
            .await?
            .map_err(|e| err("start multipart", key, e))?;
        let mut writer = object_store::WriteMultipart::new_with_chunk_size(upload, self.part_bytes);
        let mut result = Ok(());
        let mut sent = 0;
        while sent < len {
            match writer
                .wait_for_capacity(self.concurrency.max(1))
                .within(&self.calls, "put")
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    result = Err(err("put part", key, e));
                    break;
                }
                Err(spent) => {
                    result = Err(spent);
                    break;
                }
            }
            let mut part = vec![0u8; self.part_bytes.min(len - sent)];
            if let Err(e) = file.read_exact(&mut part).await {
                result = Err(err("read local file", key, e));
                break;
            }
            sent += part.len();
            self.roundtrips.record("put");
            writer.put(bytes::Bytes::from(part));
        }
        if result.is_ok() {
            self.roundtrips.record("put");
            return match writer.finish().within(&self.calls, "put").await? {
                Ok(_) => Ok(()),
                Err(e) => Err(err("complete multipart", key, e)),
            };
        }
        let _ = writer.abort().await;
        result
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        self.roundtrips.record("delete");
        match self
            .store
            .delete(&faucet_core::object_path(key))
            .within(&self.calls, "delete")
            .await?
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(err("delete", key, e)),
        }
    }

    async fn rename(&self, from: &str, to: &str) -> Result<(), FaucetError> {
        self.roundtrips.record("copy");
        self.store
            .copy(
                &faucet_core::object_path(from),
                &faucet_core::object_path(to),
            )
            .within(&self.calls, "copy")
            .await?
            .map_err(|e| err("copy", to, e))?;
        self.delete(from).await
    }

    fn set_roundtrip_recorder(&self, recorder: Arc<RoundtripRecorder>) {
        self.roundtrips.install(recorder.clone());
        self.calls.install_recorder(recorder);
    }

    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    /// A non-mutating listing of the container's first blob: the account
    /// and container are reachable and the credentials work.
    async fn check(&self, ctx: &CheckContext) -> Result<Option<CheckReport>, FaucetError> {
        let started = std::time::Instant::now();
        let listed = tokio::time::timeout(ctx.timeout, async {
            let mut listing = self.store.list(None);
            listing.next().within(&self.calls, "list").await
        })
        .await;
        let probe = match listed {
            Ok(Err(e)) => Probe::fail("auth", started.elapsed(), e.to_string()),
            Ok(Ok(None | Some(Ok(_)))) => Probe::pass("auth", started.elapsed()),
            Ok(Ok(Some(Err(e)))) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                e.to_string(),
                "check account, container, credentials, and network",
            ),
            Err(_) => Probe::fail("network", started.elapsed(), "timed out"),
        };
        Ok(Some(CheckReport::single(probe)))
    }
}

/// Azure block uploads for blobs written in parts (#783).
struct AzureBlocks {
    store: Arc<dyn ObjectStore>,
    part_bytes: usize,
    roundtrips: Arc<faucet_core::observability::RecorderSlot>,
    calls: Arc<faucet_core::CallSlot>,
}

fn azure_err(what: &str, key: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("azure {what} error for key '{key}': {e}"))
}

#[faucet_core::async_trait]
impl MultipartClient for AzureBlocks {
    fn part_size(&self) -> usize {
        self.part_bytes
    }

    async fn start(&self, key: &str) -> Result<Box<dyn MultipartUpload>, FaucetError> {
        let upload = faucet_core::CallExt::within(
            self.store.put_multipart(&faucet_core::object_path(key)),
            &self.calls,
            "put",
        )
        .await?
        .map_err(|e| azure_err("start multipart", key, e))?;
        Ok(Box::new(AzureUpload {
            key: key.to_string(),
            upload: Arc::new(Mutex::new(upload)),
            roundtrips: self.roundtrips.clone(),
            calls: self.calls.clone(),
        }))
    }
}

struct AzureUpload {
    key: String,
    upload: Arc<Mutex<Box<dyn object_store::MultipartUpload>>>,
    roundtrips: Arc<faucet_core::observability::RecorderSlot>,
    calls: Arc<faucet_core::CallSlot>,
}

impl MultipartUpload for AzureUpload {
    fn put_part(&self, _number: u32, body: Vec<u8>) -> BoxFuture<Result<(), FaucetError>> {
        self.roundtrips.record("put");
        let part = self
            .upload
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .put_part(bytes::Bytes::from(body).into());
        let key = self.key.clone();
        let calls = self.calls.clone();
        Box::pin(async move {
            faucet_core::CallExt::within(part, &calls, "put")
                .await?
                .map_err(|e| azure_err("put part", &key, e))
        })
    }

    fn complete(self: Box<Self>) -> BoxFuture<Result<(), FaucetError>> {
        self.roundtrips.record("put");
        Box::pin(async move {
            let mut upload = Arc::try_unwrap(self.upload)
                .map_err(|_| azure_err("complete multipart", &self.key, "a part is still open"))?
                .into_inner()
                .unwrap_or_else(|p| p.into_inner());
            faucet_core::CallExt::within(upload.complete(), &self.calls, "put")
                .await?
                .map(|_| ())
                .map_err(|e| azure_err("complete multipart", &self.key, e))
        })
    }

    fn abort(self: Box<Self>) -> BoxFuture<Result<(), FaucetError>> {
        Box::pin(async move {
            let Ok(upload) = Arc::try_unwrap(self.upload) else {
                return Ok(());
            };
            let mut upload = upload.into_inner().unwrap_or_else(|p| p.into_inner());
            faucet_core::CallExt::within(upload.abort(), &self.calls, "abort")
                .await?
                .map_err(|e| azure_err("abort multipart", &self.key, e))
        })
    }
}

/// A [`StorageBackend`](faucet_common_file::write::StorageBackend) on an
/// Azure Blob container (or ADLS Gen2 filesystem).
///
/// A blob up to [`PART_BYTES`] is one `Put Blob`; a larger one is uploaded as
/// blocks and committed with one `Put Block List`, which is what makes it
/// visible. Line formats go up block by block while they are written. A
/// move into place is a server-side copy and a delete.
///
/// Every request runs through the run's call context (#880) and reports to
/// its round-trip recorder; the preflight probe lists the container.
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
pub struct AzureBackend {
    remote: RemoteBackend,
    objects: Arc<AzureObjects>,
}

faucet_common_file::delegate_storage_backend!(AzureBackend, remote);

impl AzureBackend {
    /// Start building a backend on `container` through `store`
    /// ([`build_store`](crate::build_store)).
    pub fn builder(
        store: Arc<dyn ObjectStore>,
        container: impl Into<String>,
    ) -> AzureBackendBuilder {
        AzureBackendBuilder {
            store,
            paginated: None,
            container: container.into(),
            concurrency: 1,
            part_bytes: PART_BYTES,
            scratch_dir: None,
        }
    }

    /// Start building a backend on an Azure store
    /// ([`build_azure`](crate::build_azure)): keys are listed by their exact
    /// prefix on the server, a page per request.
    pub fn builder_for(
        store: Arc<object_store::azure::MicrosoftAzure>,
        container: impl Into<String>,
    ) -> AzureBackendBuilder {
        Self::builder(store.clone(), container).paginated_list(store)
    }

    /// The object store.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.objects.store
    }

    /// The container.
    pub fn container(&self) -> &str {
        &self.objects.container
    }

    /// The generic remote backend this one is built on.
    pub fn remote(&self) -> &RemoteBackend {
        &self.remote
    }
}

impl std::fmt::Debug for AzureBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureBackend")
            .field("container", &self.objects.container)
            .field("base", &self.remote.base())
            .finish()
    }
}

/// Builds an [`AzureBackend`].
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
#[must_use]
pub struct AzureBackendBuilder {
    store: Arc<dyn ObjectStore>,
    paginated: Option<Arc<dyn PaginatedListStore>>,
    container: String,
    concurrency: usize,
    part_bytes: usize,
    scratch_dir: Option<PathBuf>,
}

impl AzureBackendBuilder {
    /// List keys through `store` by their exact prefix, a page per request,
    /// instead of walking the store's directory listing and filtering it.
    pub fn paginated_list(mut self, store: Arc<dyn PaginatedListStore>) -> Self {
        self.paginated = Some(store);
        self
    }

    /// Blobs (and blocks of one blob) uploaded at once. Default 1.
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n;
        self
    }

    /// The block size, and the largest blob sent as one `Put Blob`. Default
    /// [`PART_BYTES`].
    pub fn part_size(mut self, bytes: usize) -> Self {
        self.part_bytes = bytes.max(1);
        self
    }

    /// Where files are built before they are uploaded. Default: the system
    /// temporary directory.
    pub fn scratch_dir(mut self, dir: Option<&Path>) -> Self {
        self.scratch_dir = dir.map(Path::to_path_buf);
        self
    }

    /// The backend for keys `base` + a name `template` produces.
    pub fn build(
        self,
        base: impl Into<String>,
        template: &NameTemplate,
    ) -> Result<AzureBackend, FaucetError> {
        let roundtrips = Arc::new(faucet_core::observability::RecorderSlot::new());
        let calls = Arc::new(faucet_core::CallSlot::new(
            faucet_core::CallContext::new()
                .without_timeout()
                .with_roundtrip_metering(false),
        ));
        let objects = Arc::new(AzureObjects {
            store: self.store.clone(),
            paginated: self.paginated,
            container: self.container,
            part_bytes: self.part_bytes,
            concurrency: self.concurrency,
            roundtrips: roundtrips.clone(),
            calls: calls.clone(),
            legacy_checked: Mutex::default(),
        });
        let remote =
            RemoteBackend::new(objects.clone(), base, template, self.scratch_dir.as_deref())?
                .with_upload_concurrency(self.concurrency)
                .with_multipart(Arc::new(AzureBlocks {
                    store: self.store,
                    part_bytes: self.part_bytes,
                    roundtrips,
                    calls,
                }));
        Ok(AzureBackend { remote, objects })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn the_backend_streams_blocks_and_probes_the_container() {
        use faucet_common_file::write::{Area, StorageBackend};
        let template = NameTemplate::from_path(
            "x.jsonl",
            faucet_core::FileFormat::JsonLines,
            faucet_core::Compression::None,
            false,
        )
        .unwrap()
        .1;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let backend = AzureBackend::builder(store.clone(), "c")
            .concurrency(2)
            .part_size(4)
            .scratch_dir(None)
            .build("pre/", &template)
            .unwrap();
        assert_eq!(backend.container(), "c");
        assert_eq!(
            backend.describe(Area::Destination, "x.jsonl"),
            "az://c/pre/x.jsonl"
        );
        assert_eq!(backend.part_size(), Some(4));
        assert_eq!(backend.remote().upload_concurrency(), 2);
        assert!(Arc::ptr_eq(backend.store(), &store));
        assert!(format!("{backend:?}").contains("AzureBackend"));
        backend.set_call_context(faucet_core::CallContext::new());
        backend.set_roundtrip_recorder(Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Sink,
                "p",
                "r",
                "azure-blob",
            ),
        ));
        let mut stream = backend
            .open_stream(Area::Destination, "x.jsonl")
            .await
            .unwrap();
        stream.put(b"0123".to_vec()).await.unwrap();
        stream.put(b"45".to_vec()).await.unwrap();
        stream.finish().await.unwrap();
        assert!(backend.exists(Area::Destination, "x.jsonl").await.unwrap());
        let report = backend
            .check(&CheckContext::default())
            .await
            .unwrap()
            .expect("a probe");
        assert_eq!(report.failed_count(), 0, "{report:?}");
    }

    type ListPage = (&'static [&'static str], Option<&'static str>);

    struct ListPages {
        requests: Mutex<Vec<(Option<String>, Option<String>)>>,
        pages: &'static [ListPage],
    }

    impl ListPages {
        fn new(pages: &'static [ListPage]) -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
                pages,
            }
        }
    }

    #[async_trait]
    impl PaginatedListStore for ListPages {
        async fn list_paginated(
            &self,
            prefix: Option<&str>,
            opts: PaginatedListOptions,
        ) -> object_store::Result<object_store::list::PaginatedListResult> {
            let mut requests = self.requests.lock().unwrap();
            let (keys, next) = self.pages[requests.len()];
            requests.push((prefix.map(str::to_string), opts.page_token));
            let meta = |k: &str| object_store::ObjectMeta {
                location: faucet_core::object_path(k),
                last_modified: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
                size: 1,
                e_tag: None,
                version: None,
            };
            Ok(object_store::list::PaginatedListResult {
                result: object_store::ListResult {
                    common_prefixes: Vec::new(),
                    objects: keys.iter().copied().map(meta).collect(),
                },
                page_token: next.map(str::to_string),
            })
        }
    }

    #[tokio::test]
    async fn a_paginated_store_lists_by_the_exact_prefix_page_by_page() {
        let pages = Arc::new(ListPages::new(&[
            (&["exports-1.jsonl"], Some("t2")),
            (&["exports-2.jsonl"], None),
        ]));
        let objects = AzureObjects {
            store: Arc::new(object_store::memory::InMemory::new()),
            paginated: Some(pages.clone()),
            container: "c".into(),
            part_bytes: 4,
            concurrency: 1,
            roundtrips: Arc::new(faucet_core::observability::RecorderSlot::new()),
            calls: Arc::new(faucet_core::CallSlot::default()),
            legacy_checked: Mutex::default(),
        };
        let keys = objects.list("exports-").await.unwrap();
        assert_eq!(keys, ["exports-1.jsonl", "exports-2.jsonl"]);
        assert_eq!(
            *pages.requests.lock().unwrap(),
            [
                (Some("exports-".to_string()), None),
                (Some("exports-".to_string()), Some("t2".to_string()))
            ],
            "the root-level prefix goes to the server, not the whole container"
        );
        pages.requests.lock().unwrap().clear();
        objects.list("").await.unwrap();
        assert_eq!(pages.requests.lock().unwrap()[0].0, None);
    }

    #[tokio::test]
    async fn explicit_listing_keeps_paging_after_filtering_and_ends_at_an_empty_marker() {
        let pages = ListPages::new(&[
            (&["other.jsonl"], Some("next")),
            (&["exports-1.jsonl"], Some("")),
        ]);
        let objects = objects(Arc::new(object_store::memory::InMemory::new()), 4);
        assert_eq!(
            objects.list_by_prefix(&pages, "exports-").await.unwrap(),
            ["exports-1.jsonl"]
        );
        let requests = pages.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].1.as_deref(), Some("next"));
    }

    #[tokio::test]
    async fn explicit_listing_returns_an_error_instead_of_keys_when_a_marker_repeats() {
        let adjacent: &[ListPage] = &[
            (&["exports-1.jsonl"], Some("opaque-a")),
            (&["exports-2.jsonl"], Some("opaque-a")),
        ];
        let earlier: &[ListPage] = &[
            (&["exports-1.jsonl"], Some("opaque-a")),
            (&[], Some("opaque-b")),
            (&["exports-2.jsonl"], Some("opaque-a")),
        ];
        let objects = objects(Arc::new(object_store::memory::InMemory::new()), 4);
        for fixture in [adjacent, earlier] {
            let pages = ListPages::new(fixture);
            let error = objects
                .list_by_prefix(&pages, "exports-")
                .await
                .unwrap_err();
            assert!(matches!(&error, FaucetError::Sink(_)));
            assert!(
                error.to_string().contains("repeated continuation token"),
                "{error}"
            );
            assert!(!error.to_string().contains("opaque-a"), "{error}");
            assert_eq!(pages.requests.lock().unwrap().len(), fixture.len());
        }
    }

    #[test]
    fn list_roots_are_whole_segments() {
        assert_eq!(list_root("a/b-").unwrap().as_ref(), "a");
        assert_eq!(list_root("a/b/").unwrap().as_ref(), "a/b");
        assert!(list_root("plain").is_none());
        assert!(list_root("/").is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn round_trips_against_an_in_memory_store() {
        let objects = AzureObjects {
            store: Arc::new(object_store::memory::InMemory::new()),
            paginated: None,
            container: "c".into(),
            part_bytes: 4,
            concurrency: 2,
            roundtrips: Arc::new(faucet_core::observability::RecorderSlot::new()),
            calls: Arc::new(faucet_core::CallSlot::default()),
            legacy_checked: Mutex::default(),
        };
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::write(&src, b"0123456789").unwrap();
        objects.upload(&src, "p/a-1").await.unwrap();
        std::fs::write(&src, b"xy").unwrap();
        objects.upload(&src, "p/b").await.unwrap();
        assert!(objects.exists("p/a-1").await.unwrap());
        assert!(!objects.exists("p/zz").await.unwrap());
        let mut keys = objects.list("p/a").await.unwrap();
        keys.sort();
        assert_eq!(keys, ["p/a-1"]);
        let out = dir.path().join("out");
        objects.download("p/a-1", &out).await.unwrap();
        assert_eq!(std::fs::read(&out).unwrap(), b"0123456789");
        objects.rename("p/b", "p/c").await.unwrap();
        assert!(!objects.exists("p/b").await.unwrap());
        objects.delete("p/c").await.unwrap();
        objects.delete("p/c").await.unwrap();
        assert_eq!(objects.describe("k"), "az://c/k");
        assert!(objects.download("p/none", &out).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn every_call_is_counted_as_a_round_trip() {
        use faucet_core::observability::{RoundtripRecorder, RoundtripSide};
        let meter = Arc::new(faucet_core::UsageMeter::new());
        let objects = objects(Arc::new(object_store::memory::InMemory::new()), 4);
        objects.roundtrips.install(Arc::new(
            RoundtripRecorder::new(RoundtripSide::Sink, "p", "", "azure-blob")
                .with_meter(meter.clone()),
        ));
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::write(&src, b"0123456789").unwrap();
        objects.upload(&src, "p/big").await.unwrap();
        std::fs::write(&src, b"xy").unwrap();
        objects.upload(&src, "p/small").await.unwrap();
        objects.exists("p/small").await.unwrap();
        objects.list("p/").await.unwrap();
        objects
            .download("p/small", &dir.path().join("o"))
            .await
            .unwrap();
        objects.rename("p/small", "p/moved").await.unwrap();
        let ops = meter.snapshot().sink_roundtrips;
        assert_eq!(
            ops["put"], 5,
            "three blocks, the block list and one Put Blob: {ops:?}"
        );
        assert_eq!(ops["head"], 1);
        assert_eq!(ops["list"], 1);
        assert_eq!(ops["get"], 1);
        assert_eq!(ops["copy"], 1);
        assert_eq!(ops["delete"], 1);
    }

    /// FILES-M1: a key with `%`, `#` or `[` is stored, found and listed under
    /// the name it was configured with, not its percent-encoding.
    #[tokio::test]
    async fn special_characters_in_keys_and_prefixes_are_not_encoded() {
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let objects = objects(mem.clone(), 4);
        for key in ["out/a%b#c[1]-00001.jsonl", "out/a%b#c[1]-00002.jsonl"] {
            mem.put(&faucet_core::object_path(key), b"{}".to_vec().into())
                .await
                .unwrap();
            assert!(objects.exists(key).await.unwrap(), "{key}");
        }
        let mut keys = objects.list("out/a%b#c[1]-").await.unwrap();
        keys.sort();
        assert_eq!(
            keys,
            ["out/a%b#c[1]-00001.jsonl", "out/a%b#c[1]-00002.jsonl"]
        );
        objects.delete("out/a%b#c[1]-00001.jsonl").await.unwrap();
        assert!(!objects.exists("out/a%b#c[1]-00001.jsonl").await.unwrap());
    }

    /// FILES-L1: blobs an older release wrote under the encoded name are not
    /// part of the raw listing (and are only warned about, once).
    #[tokio::test]
    async fn blobs_under_the_legacy_encoded_name_are_not_listed_as_this_output() {
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let objects = objects(mem.clone(), 4);
        // What the old release stored for the key `leg/a#b-1.jsonl`.
        mem.put(&ObjectPath::from("leg/a#b-1.jsonl"), b"{}".to_vec().into())
            .await
            .unwrap();
        assert_eq!(
            ObjectPath::from("leg/a#b-1.jsonl").as_ref(),
            "leg/a%23b-1.jsonl"
        );
        assert!(objects.list("leg/a#b-").await.unwrap().is_empty());
        // A second listing does not look again and still returns nothing.
        assert!(objects.list("leg/a#b-").await.unwrap().is_empty());
        // A prefix with nothing to encode never makes the extra listing.
        assert!(objects.list("plain/").await.unwrap().is_empty());
    }

    /// What a captured subscriber wrote.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Captured {
            self.clone()
        }
    }

    /// FILES-L1 (PR #1194 review B1-6): the listing of a prefix with special
    /// characters looks once under the encoded name, says so when it finds
    /// blobs there, and a second listing neither looks again nor warns again.
    #[tokio::test]
    async fn legacy_blobs_are_warned_about_once_per_prefix() {
        let pages = Arc::new(ListPages::new(&[
            (&[], None),
            (&["leg/a%23b-1.jsonl"], None),
            (&[], None),
        ]));
        let objects = AzureObjects {
            store: Arc::new(object_store::memory::InMemory::new()),
            paginated: Some(pages.clone()),
            container: "c".into(),
            part_bytes: 4,
            concurrency: 1,
            roundtrips: Arc::new(faucet_core::observability::RecorderSlot::new()),
            calls: Arc::new(faucet_core::CallSlot::default()),
            legacy_checked: Mutex::default(),
        };
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        assert!(objects.list("leg/a#b-").await.unwrap().is_empty());
        assert!(objects.list("leg/a#b-").await.unwrap().is_empty());
        let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert_eq!(log.matches("WARN").count(), 1, "{log}");
        assert!(log.contains("leg/a%23b-1.jsonl"), "{log}");
        assert!(log.contains("percent-encoded"), "{log}");
        let prefixes: Vec<Option<String>> = pages
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _)| p.clone())
            .collect();
        assert_eq!(
            prefixes,
            [
                Some("leg/a#b-".to_string()),
                Some("leg/a%23b-".to_string()),
                Some("leg/a#b-".to_string()),
            ],
            "the second listing does not look under the encoded name again"
        );
    }

    fn objects(store: Arc<dyn ObjectStore>, part_bytes: usize) -> AzureObjects {
        AzureObjects {
            store,
            paginated: None,
            container: "c".into(),
            part_bytes,
            concurrency: 1,
            roundtrips: Arc::new(faucet_core::observability::RecorderSlot::new()),
            calls: Arc::new(faucet_core::CallSlot::default()),
            legacy_checked: Mutex::default(),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_file_failures_name_the_step_and_the_key() {
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let whole = objects(mem.clone(), 1 << 20);
        let parts = objects(mem, 1);
        let dir = tempfile::tempdir().unwrap();
        let e = whole.upload(&dir.path().join("missing"), "k").await;
        assert!(
            e.unwrap_err()
                .to_string()
                .contains("azure stat local file error for key 'k'")
        );
        let e = whole.upload(dir.path(), "k").await.unwrap_err().to_string();
        assert!(e.contains("azure read local file error for key 'k'"), "{e}");
        let e = parts.upload(dir.path(), "k").await.unwrap_err().to_string();
        assert!(e.contains("azure read local file error for key 'k'"), "{e}");
        assert!(
            !parts.exists("k").await.unwrap(),
            "an aborted upload publishes nothing"
        );

        let src = dir.path().join("src");
        std::fs::write(&src, b"ab").unwrap();
        whole.upload(&src, "o").await.unwrap();
        let e = whole
            .download("o", &dir.path().join("no/such/file"))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("azure create local copy error for key 'o'"),
            "{e}"
        );
        let e = whole.rename("absent", "to").await.unwrap_err().to_string();
        assert!(e.contains("azure copy error for key 'to'"), "{e}");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&src, std::fs::Permissions::from_mode(0o000)).unwrap();
            if std::fs::File::open(&src).is_err() {
                let e = parts.upload(&src, "p").await.unwrap_err().to_string();
                assert!(e.contains("azure open local file error for key 'p'"), "{e}");
            }
        }
    }

    #[tokio::test]
    async fn create_new_creates_only_when_absent() {
        let mem: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let o = objects(mem, 1 << 20);
        assert!(o.supports_create_new());
        assert!(o.create_new("lock-1", b"a").await.unwrap());
        assert!(!o.create_new("lock-1", b"b").await.unwrap());
        let dir = tempfile::tempdir().unwrap();
        let to = dir.path().join("got");
        o.download("lock-1", &to).await.unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), b"a", "the first body stays");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn store_failures_name_the_call_and_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("f"), b"").unwrap();
        let fs: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&root).unwrap());
        let src = dir.path().join("src");
        std::fs::write(&src, b"abc").unwrap();
        let e = objects(fs.clone(), 1 << 20)
            .upload(&src, "f/x")
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("azure put object error for key 'f/x'"), "{e}");
        let e = objects(fs, 1)
            .upload(&src, "f/y")
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("error for key 'f/y'"), "{e}");
    }
}
