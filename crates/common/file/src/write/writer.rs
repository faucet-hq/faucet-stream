//! [`WriteSettings`] and [`FileWriter`]: the part of a file sink that does not
//! depend on where files are stored.

use super::backend::{Area, SideCreate, StorageBackend};
use super::encode::{Closed, Ctx, Failure, OpenFile, PublishedFile, remove_fetched};
use super::layout::{NameTemplate, OLD_ROLE, is_scratch_name, tmp_path};
use super::lock::{Acquired, ExecutionFence, LockGuard, Purpose};
use super::options::{FileWriteMode, IfExists, JsonLinesOptions, ParquetCodec, ParquetOptions};
use faucet_core::{Compression, FaucetError, FileFormat, FormatOptions};
use futures::stream::{self, StreamExt};
use serde_json::Value;
use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The marker file that says an overwrite run's swap area exists.
pub const SWAP_MARKER: &str = ".faucet-swap";
/// The manifest persisted before moving an overwrite run's files into place.
pub const COMMIT_MARKER: &str = ".faucet-commit";
const COMMIT_HEADER: &str = "#faucet-commit ";
const MANIFEST_HEADER: &str = "#faucet-commit-v1";
/// A manifest that records `replaced`; an older release reads neither header
/// as a marker it knows how to finish and refuses it by name.
const MANIFEST_HEADER_V2: &str = "#faucet-commit-v2";
const COMPLETION_RECEIPT: &str = "overwrite-receipt";
/// Side file `moving-<seq>`: the names a commit started moving into place.
const MOVING_PREFIX: &str = "moving-";
/// How long a peer's commit marker is treated as live.
pub const COMMIT_LEASE: std::time::Duration = std::time::Duration::from_secs(60 * 60);
/// Files moved or deleted at once when an overwrite run's files are moved
/// into place.
const SWAP_CONCURRENCY: usize = 8;
const LEGACY_CLAIM_PREFIX: &str = "claim-";
const APPEND_CLAIM_PREFIX: &str = "append-claim-";
const NAME_CLAIM_PREFIX: &str = "name-claim-";
/// Part numbers a numbered append tries before it gives up.
const MAX_CLAIM_TRIES: u32 = 10_000;
/// Age past which a claim whose part was never published (its writer
/// crashed) is pruned.
const CLAIM_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

/// Everything the writer needs to know about the output, independent of
/// storage. Build it from a sink config with
/// [`WriteConfig`](super::WriteConfig) and check it with
/// [`validate`](Self::validate).
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
#[derive(Debug, Clone)]
pub struct WriteSettings {
    /// The resolved format.
    pub format: FileFormat,
    /// The resolved compression codec.
    pub codec: Compression,
    /// Per-format encoder options (CSV, Excel, XML, Avro).
    pub opts: FormatOptions,
    /// Parquet options.
    pub parquet: ParquetOptions,
    /// The Parquet codec when `parquet.compression` is unset.
    pub default_parquet_codec: ParquetCodec,
    /// JSON Lines options.
    pub json_lines: JsonLinesOptions,
    /// What happens when a file the run writes already exists.
    pub if_exists: IfExists,
    /// `overwrite` writes the output into a swap area and moves it into place
    /// when the run succeeds.
    pub write_mode: FileWriteMode,
    /// Roll to a new file after this many records.
    pub max_records_per_file: Option<usize>,
    /// Roll to a new file after about this many bytes.
    pub max_bytes_per_file: Option<usize>,
    /// Encrypt the output at rest.
    #[cfg(feature = "encryption")]
    pub encryption: Option<faucet_core::EncryptionSpec>,
    /// Close the open file at every [`flush`](FileWriter::flush) and start
    /// the next part, instead of keeping it open to extend later. For remote
    /// stores, where extending a published object means uploading it whole
    /// again. Only takes effect with a numbered (`{part}`) template.
    pub object_per_flush: bool,
    /// Close the open file at the end of every batch write, so each
    /// `write_batch` call becomes its own file(s). The object-store sinks'
    /// `batch_size: 0` ("no re-chunking") for Parquet. Only takes effect with
    /// a numbered (`{part}`) template.
    pub object_per_write: bool,
    /// At the end of a successful `if_exists: replace` run, delete this
    /// template's files the run did not write (parts left by a longer
    /// earlier run). Off for a template whose names are unique to the run,
    /// where there is nothing to find and listing would only cost requests.
    pub prune_stale: bool,
}

impl WriteSettings {
    /// Settings for `format` with `codec` and every other option at its
    /// default.
    pub fn new(format: FileFormat, codec: Compression) -> Self {
        Self {
            format,
            codec,
            opts: FormatOptions::default(),
            parquet: ParquetOptions::default(),
            default_parquet_codec: ParquetCodec::Snappy,
            json_lines: JsonLinesOptions::default(),
            if_exists: IfExists::default(),
            write_mode: FileWriteMode::default(),
            max_records_per_file: None,
            max_bytes_per_file: None,
            #[cfg(feature = "encryption")]
            encryption: None,
            object_per_flush: false,
            object_per_write: false,
            prune_stale: true,
        }
    }

    /// Whether a rollover cap is set.
    pub fn rolls_over(&self) -> bool {
        self.max_records_per_file.is_some() || self.max_bytes_per_file.is_some()
    }

    /// Whether encryption is configured.
    pub fn encrypted(&self) -> bool {
        #[cfg(feature = "encryption")]
        return self.encryption.is_some();
        #[cfg(not(feature = "encryption"))]
        false
    }

    /// Whether the format writes one record per line, so an encrypted file
    /// seals each line rather than the whole file.
    pub fn line_based(&self) -> bool {
        matches!(self.format, FileFormat::JsonLines | FileFormat::RawText)
    }

    /// The Parquet codec the output is written with.
    pub fn parquet_codec(&self) -> ParquetCodec {
        self.parquet.codec_or(self.default_parquet_codec)
    }

    /// What a failed batch write leaves behind (#737): a page lands in a
    /// scratch file and becomes visible only when a flush publishes it, so a
    /// failed write never exposes part of a page — but a page can span a
    /// rollover, and files closed by an earlier rollover stay.
    pub fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        if self.rolls_over() {
            faucet_core::BatchAtomicity::BestEffort
        } else {
            faucet_core::BatchAtomicity::Atomic
        }
    }

    /// Refuse every combination that would otherwise fail mid-run.
    pub fn validate(&self) -> Result<(), FaucetError> {
        let format = self.format;
        require_feature(format)?;
        if format == FileFormat::Orc {
            return Err(FaucetError::Config(
                "file sink: `orc` is read-only — there is no ORC writer; write Parquet for a \
                 columnar output"
                    .into(),
            ));
        }
        if matches!(self.max_records_per_file, Some(0)) {
            return Err(FaucetError::Config(
                "file sink: `max_records_per_file` must be at least 1".into(),
            ));
        }
        if matches!(self.max_bytes_per_file, Some(0)) {
            return Err(FaucetError::Config(
                "file sink: `max_bytes_per_file` must be at least 1".into(),
            ));
        }
        if self.write_mode == FileWriteMode::Overwrite && self.if_exists != IfExists::Replace {
            return Err(FaucetError::Config(
                "file sink: `write_mode: overwrite` replaces the whole output set, so \
                 `if_exists` must be `replace`"
                    .into(),
            ));
        }
        if format == FileFormat::Csv {
            self.opts.csv.validate()?;
        }
        if format == FileFormat::Parquet {
            super::options::validate_parquet(&self.parquet)
                .map_err(|e| FaucetError::Config(format!("file sink: {}", config_text(e))))?;
        }
        #[cfg(feature = "encryption")]
        if let Some(spec) = &self.encryption {
            faucet_core::CompiledEncryption::compile(spec)?;
        }
        if format == FileFormat::Avro
            && let Some(schema) = &self.opts.avro.schema
        {
            validate_avro_schema(schema)?;
        }
        Ok(())
    }

    /// [`validate`](Self::validate), plus the checks that depend on the
    /// output's names: `if_exists: append` to a whole-document format is
    /// refused unless the template is numbered (each run then adds new
    /// parts).
    pub fn validate_for(&self, template: &NameTemplate) -> Result<(), FaucetError> {
        self.validate()?;
        if self.if_exists == IfExists::Append
            && !crate::appendable(self.format)
            && !template.numbered()
        {
            return Err(FaucetError::Config(format!(
                "file sink: `if_exists: append` cannot add to a {} file without rewriting it — \
                 use JSON Lines, CSV or raw text, `if_exists: replace`, or a `{{part}}` template \
                 (or a rollover cap) so each run adds new files",
                self.format.as_str()
            )));
        }
        if self.format == FileFormat::Csv
            && !self.opts.csv.has_headers
            && self.if_exists == IfExists::Append
            && !template.numbered()
        {
            return Err(FaucetError::Config(
                "file sink: `if_exists: append` cannot add to a CSV file without a header row \
                 (`csv.has_headers: false`): nothing records the order of its columns, so new \
                 rows could land under other columns — keep the header, use \
                 `if_exists: replace`, or a `{part}` template so each run adds new files"
                    .into(),
            ));
        }
        Ok(())
    }
}

fn config_text(e: FaucetError) -> String {
    match e {
        FaucetError::Config(m) => m,
        other => other.to_string(),
    }
}

fn require_feature(format: FileFormat) -> Result<(), FaucetError> {
    let (feature, built) = match format {
        FileFormat::Csv => ("file-format-csv", cfg!(feature = "file-format-csv")),
        FileFormat::Xml => ("file-format-xml", cfg!(feature = "file-format-xml")),
        FileFormat::Xlsx => ("file-format-excel", cfg!(feature = "file-format-excel")),
        FileFormat::Avro => ("file-format-avro", cfg!(feature = "file-format-avro")),
        FileFormat::Parquet => ("file-format-parquet", cfg!(feature = "file-format-parquet")),
        _ => return Ok(()),
    };
    built
        .then_some(())
        .ok_or_else(|| missing_feature(format, feature))
}

fn missing_feature(format: FileFormat, feature: &str) -> FaucetError {
    FaucetError::Config(format!(
        "file sink: `{}` needs the `{feature}` build feature",
        format.as_str()
    ))
}

#[cfg(feature = "file-format-avro")]
fn validate_avro_schema(schema: &Value) -> Result<(), FaucetError> {
    faucet_core::file_format::avro::parse_schema(schema).map(|_| ())
}

#[cfg(not(feature = "file-format-avro"))]
fn validate_avro_schema(_: &Value) -> Result<(), FaucetError> {
    Ok(())
}

/// Run CPU-bound encoding from async code: `block_in_place` on a
/// multi-thread runtime, inline otherwise. Storage I/O never runs here.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

struct NameClaim {
    key: String,
    owner: String,
}

#[derive(Default)]
struct State {
    current: Option<OpenFile>,
    next_part: u64,
    /// Write calls so far; each record carries the call that wrote it.
    call: u64,
    /// Why the writer can no longer be used.
    poisoned: Option<String>,
    interrupted: bool,
    /// Whether a publish not yet settled carries data a caller was already
    /// told was written.
    pending_at_risk: bool,
    /// The output lock an append that cannot add to the stored object per
    /// flush holds until the writer is done.
    append_hold: Option<LockGuard>,
    execution: Option<ExecutionFence>,
    local_name_claims: Vec<NameClaim>,
    completed: bool,
}

impl State {
    fn check(&self) -> Result<(), FaucetError> {
        if self.interrupted {
            return Err(FaucetError::Sink(
                "file sink: a write or flush was interrupted; this writer cannot continue".into(),
            ));
        }
        if self.completed {
            return Err(FaucetError::Sink(
                "file sink: this writer already completed".into(),
            ));
        }
        match &self.poisoned {
            Some(why) => Err(FaucetError::Sink(why.clone())),
            None => Ok(()),
        }
    }

    fn poison(&mut self, what: &str, e: &FaucetError) {
        if self.poisoned.is_none() {
            self.poisoned = Some(format!(
                "file sink: records already reported as written were lost ({what}: {e}), so \
                 this run cannot continue — every later write and flush fails"
            ));
        }
    }
}

/// One output set: the open file, its part number, and the modes, over a
/// [`StorageBackend`].
///
/// A failure that loses records an earlier call reported as written — a
/// failed rollover, flush or background upload of a file that holds them —
/// poisons the writer: every later write and flush fails, so the run fails
/// and its bookmark never passes them.
///
/// **Experimental** (PRINCIPLES.md §3): this block's shape may change in a
/// minor release; any change is called out in the changelog.
pub struct FileWriter {
    settings: WriteSettings,
    template: NameTemplate,
    backend: Arc<dyn StorageBackend>,
    #[cfg(feature = "encryption")]
    encryption: Option<faucet_core::CompiledEncryption>,
    state: tokio::sync::Mutex<State>,
    outputs: faucet_core::LocalOutputLog,
    /// The overwrite run this writer belongs to (see
    /// [`join_overwrite_run`](Self::join_overwrite_run)).
    overwrite_run: std::sync::OnceLock<String>,
    /// The run's call context: lock waits end on its cancel and deadline.
    calls: std::sync::Mutex<faucet_core::io::CallContext>,
    #[cfg(test)]
    lock_timings: Option<super::lock::LockTimings>,
}

impl FileWriter {
    /// A writer for `template` files on `backend`. Validates `settings`.
    pub fn new(
        settings: WriteSettings,
        template: NameTemplate,
        backend: Arc<dyn StorageBackend>,
    ) -> Result<Self, FaucetError> {
        settings.validate_for(&template)?;
        Ok(Self {
            #[cfg(feature = "encryption")]
            encryption: settings
                .encryption
                .as_ref()
                .map(faucet_core::CompiledEncryption::compile)
                .transpose()?,
            settings,
            template,
            backend,
            state: tokio::sync::Mutex::new(State::default()),
            outputs: faucet_core::LocalOutputLog::new(),
            overwrite_run: std::sync::OnceLock::new(),
            calls: std::sync::Mutex::new(faucet_core::io::CallContext::new()),
            #[cfg(test)]
            lock_timings: None,
        })
    }

    /// Install the run's call context: waits for the output lock end when it
    /// is cancelled or its deadline passes.
    pub fn set_call_context(&self, ctx: faucet_core::io::CallContext) {
        *self.calls.lock().unwrap_or_else(|p| p.into_inner()) = ctx;
    }

    /// The name of this output in lock messages, and the key of its lock in
    /// this process.
    fn lock_label(&self) -> String {
        self.backend
            .describe(Area::Destination, &self.template.name)
    }

    #[cfg(test)]
    pub(crate) fn with_lock_timings(mut self, timings: super::lock::LockTimings) -> Self {
        self.lock_timings = Some(timings);
        self
    }

    fn lock_timings(&self) -> super::lock::LockTimings {
        #[cfg(test)]
        if let Some(t) = self.lock_timings {
            return t;
        }
        super::lock::timings()
    }

    async fn lock(
        &self,
        purpose: Purpose,
        wait: std::time::Duration,
    ) -> Result<Acquired, FaucetError> {
        let ctx = self.calls.lock().unwrap_or_else(|p| p.into_inner()).clone();
        super::lock::acquire_with(
            &self.backend,
            &self.lock_label(),
            purpose,
            wait,
            self.lock_timings(),
            &ctx,
        )
        .await
    }

    async fn acquire_execution(
        &self,
        wait: std::time::Duration,
    ) -> Result<Option<ExecutionFence>, FaucetError> {
        if !self.backend.requires_execution_fence() {
            return Ok(None);
        }
        let ctx = self.calls.lock().unwrap_or_else(|p| p.into_inner()).clone();
        let poll = self
            .lock_timings()
            .poll
            .min(std::time::Duration::from_millis(50));
        // `None`: the filesystem has no advisory locks (the backend warned and
        // stopped requiring the fence); callers fall back to the lease lock.
        ExecutionFence::acquire(&*self.backend, &self.lock_label(), wait, poll, &ctx).await
    }

    async fn writer_execution(
        &self,
        st: &mut State,
        needed: bool,
    ) -> Result<Option<ExecutionFence>, FaucetError> {
        if let Some(owner) = &st.execution {
            return Ok(Some(owner.clone()));
        }
        if !needed {
            return Ok(None);
        }
        let owner = self.acquire_execution(self.lock_timings().wait_max).await?;
        if !self.overwriting() && !self.rebases() {
            st.execution = owner.clone();
        }
        Ok(owner)
    }

    fn verify_execution(&self) -> Result<(), FaucetError> {
        #[cfg(unix)]
        if let Some(owner) = ExecutionFence::current()
            && let Some(path) = self
                .backend
                .local_path(Area::Destination, &self.template.name)
        {
            return owner.check_directory(
                path.parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new(".")),
            );
        }
        Ok(())
    }

    /// Whether an append adds to one shared line file per flush: the scratch
    /// file holds only this writer's new lines, and each publish appends them
    /// to the stored object under the output lock, so concurrent appenders
    /// interleave by flush and lose nothing.
    fn rebases(&self) -> bool {
        self.settings.if_exists == IfExists::Append
            && !self.template.numbered()
            && self.settings.line_based()
            && !self.settings.encrypted()
    }

    /// Join overwrite run `token`
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): every instance of
    /// one run (begin, writers, commit) stages in that run's own swap area
    /// (`.faucet-overwrite-<tag>.run-<token>`), so a concurrent overwrite run of
    /// the same output neither drops nor moves in the other's files. Call
    /// before the first write.
    pub fn join_overwrite_run(&self, token: &str) -> Result<(), FaucetError> {
        self.backend.join_overwrite_run(token)?;
        if self.overwrite_run.get_or_init(|| token.to_string()) != token {
            return Err(FaucetError::Config(
                "file sink: already joined another overwrite run".into(),
            ));
        }
        Ok(())
    }

    /// The settings the writer was built with.
    pub fn settings(&self) -> &WriteSettings {
        &self.settings
    }

    /// The file-name template.
    pub fn template(&self) -> &NameTemplate {
        &self.template
    }

    /// The storage backend.
    pub fn backend(&self) -> &Arc<dyn StorageBackend> {
        &self.backend
    }

    /// Local files this writer opened, for previews.
    pub fn local_outputs(&self) -> Vec<faucet_core::LocalOutput> {
        self.outputs.snapshot()
    }

    fn ctx(&self) -> Ctx<'_> {
        Ctx {
            format: self.settings.format,
            codec: self.settings.codec,
            opts: &self.settings.opts,
            parquet: &self.settings.parquet,
            parquet_codec: self.settings.parquet_codec(),
            json_lines: &self.settings.json_lines,
            #[cfg(feature = "encryption")]
            encryption: self.encryption.as_ref(),
        }
    }

    /// Whether the run writes into the swap area for an overwrite.
    pub fn overwriting(&self) -> bool {
        self.settings.write_mode == FileWriteMode::Overwrite
    }

    fn area(&self) -> Area {
        if self.overwriting() {
            Area::Swap
        } else {
            Area::Destination
        }
    }

    /// Whether a new file can go up in parts while it is written: a line
    /// format that is not sealed whole.
    fn can_stream(&self) -> bool {
        self.settings.line_based()
            && !(self.settings.encrypted() && self.settings.codec != Compression::None)
    }

    /// `(part, name)` of this template's files in `area`, by part.
    pub async fn existing(&self, area: Area) -> Result<Vec<(u64, String)>, FaucetError> {
        Ok(self.template.select(self.backend.list(area).await?))
    }

    async fn open_next(&self, st: &mut State, call: u64) -> Result<(), FaucetError> {
        let area = self.area();
        let append = self.settings.if_exists == IfExists::Append;
        if st.next_part == 0 {
            self.backend.prepare(Area::Destination).await?;
            if self.overwriting() {
                self.backend.prepare(Area::Swap).await?;
            }
            st.next_part = if append && self.template.numbered() {
                self.existing(area).await?.last().map_or(1, |(n, _)| n + 1)
            } else {
                1
            };
        }
        if append && self.template.numbered() {
            self.claim_part(st, area).await?;
        }
        let name = self.template.file_name(st.next_part);
        if self.settings.if_exists == IfExists::Error {
            let claim = self.claim_name(area, &name).await?;
            if st.execution.is_some() {
                st.local_name_claims.push(claim);
            }
        }
        let rebase = self.rebases();
        if append && !self.template.numbered() && !rebase && st.append_hold.is_none() {
            // Taken in fence mode too: a writer without the fence shares this
            // lock with the fenced ones.
            let wait = self.lock_timings().wait_max;
            match self.lock(Purpose::Append, wait).await? {
                Acquired::Held(g) => st.append_hold = Some(g),
                Acquired::Unsupported => {}
                Acquired::Busy => return Err(self.busy_error(wait, "nothing was written")),
            }
        }
        if rebase && let Some(dest) = self.backend.local_path(area, &name) {
            let label = self.backend.describe(area, &name);
            let lines = self.settings.codec == Compression::None;
            tokio::task::spawn_blocking(move || match dest.try_exists() {
                Ok(true) => super::encode::refuse_encrypted(&dest, &label, lines),
                _ => Ok(()),
            })
            .await
            .map_err(|e| {
                FaucetError::Sink(format!("file sink: a file-system task did not finish: {e}"))
            })??;
        }
        let exists = match self.settings.if_exists {
            IfExists::Replace => false,
            IfExists::Append if rebase => false,
            IfExists::Append | IfExists::Error => self.backend.exists(area, &name).await?,
        };
        if exists && self.settings.if_exists == IfExists::Error {
            self.release_pristine_local_claim(st).await?;
            return Err(FaucetError::Sink(format!(
                "file sink: '{}' already exists and `if_exists` is `error`",
                self.backend.describe(area, &name)
            )));
        }
        if let Some(path) = self.backend.local_path(Area::Destination, &name) {
            self.outputs.record_open_probing_with(path, !append);
        }
        let tmp = self.backend.scratch_path(area, &name);
        let label = self.backend.describe(area, &name);
        let existing = if exists && append {
            let to = tmp_path(&tmp, OLD_ROLE);
            self.backend.fetch(area, &name, &to).await?;
            Some(to)
        } else {
            None
        };
        let part_size = if self.can_stream() && existing.is_none() && !rebase {
            self.backend.part_size()
        } else {
            None
        };
        let ctx = self.ctx();
        let opened = blocking(|| {
            OpenFile::create(&ctx, area, name, label, tmp, existing.as_deref(), part_size)
        });
        if let Some(p) = &existing {
            remove_fetched(p);
        }
        let mut file = match opened {
            Ok(file) => file,
            Err(e) => {
                if self.settings.if_exists == IfExists::Error {
                    self.release_pristine_local_claim(st).await?;
                }
                return Err(e);
            }
        };
        file.first_call = call;
        file.rebase = rebase;
        st.current = Some(file);
        Ok(())
    }

    fn busy_error(&self, wait: std::time::Duration, outcome: &str) -> FaucetError {
        FaucetError::Sink(format!(
            "file sink: another run held '{}' for {}s; {outcome}",
            self.lock_label(),
            wait.as_secs()
        ))
    }

    fn claim_body() -> String {
        format!(
            "owner={} wall={}",
            uuid::Uuid::new_v4().simple(),
            unix_secs()
        )
    }

    /// A numbered append: claim the next part no other writer has, so two
    /// runs appending at once never publish the same name. A claimed number
    /// whose file already exists (a claim pruned after its part landed) is
    /// skipped too.
    async fn claim_part(&self, st: &mut State, area: Area) -> Result<(), FaucetError> {
        for _ in 0..MAX_CLAIM_TRIES {
            let name = self.template.file_name(st.next_part);
            if self.has_legacy_claim(&name).await? {
                st.next_part += 1;
                continue;
            }
            match self
                .backend
                .create_side_file(&format!("{APPEND_CLAIM_PREFIX}{name}"), &Self::claim_body())
                .await?
            {
                SideCreate::Unsupported => return Ok(()),
                SideCreate::Created if !self.backend.exists(area, &name).await? => return Ok(()),
                _ => st.next_part += 1,
            }
        }
        Err(FaucetError::Sink(format!(
            "file sink: no free part number for '{}' after {MAX_CLAIM_TRIES} tries",
            self.lock_label()
        )))
    }

    async fn has_legacy_claim(&self, name: &str) -> Result<bool, FaucetError> {
        Ok(self
            .backend
            .read_side_file(&format!("{LEGACY_CLAIM_PREFIX}{name}"))
            .await?
            .is_some())
    }

    async fn claim_name(&self, area: Area, name: &str) -> Result<NameClaim, FaucetError> {
        if self.has_legacy_claim(name).await? {
            return Err(FaucetError::Sink(format!(
                "file sink: '{}' has a legacy name claim; quiesce writers before clearing it",
                self.backend.describe(area, name)
            )));
        }
        let key = format!("{NAME_CLAIM_PREFIX}{name}");
        let owner = uuid::Uuid::new_v4().to_string();
        match self.backend.create_side_file(&key, &owner).await? {
            SideCreate::Created => Ok(NameClaim { key, owner }),
            SideCreate::Exists => Err(FaucetError::Sink(format!(
                "file sink: '{}' is reserved by another run and `if_exists` is `error`; quiesce writers before clearing an abandoned reservation",
                self.backend.describe(area, name)
            ))),
            SideCreate::Unsupported => Err(FaucetError::Sink(format!(
                "file sink: '{}' requires atomic name reservation with `if_exists: error`",
                self.backend.describe(area, name)
            ))),
        }
    }

    async fn release_local_name_claim(&self, claim: NameClaim) -> Result<(), FaucetError> {
        if !self.backend.requires_execution_fence() || ExecutionFence::current().is_none() {
            return Err(FaucetError::Sink(
                "file sink: releasing a name reservation requires the local execution fence".into(),
            ));
        }
        if self.backend.read_side_file(&claim.key).await?.as_deref() != Some(claim.owner.as_str()) {
            return Err(FaucetError::Sink(format!(
                "file sink: name reservation '{}' no longer belongs to this writer",
                claim.key
            )));
        }
        self.backend.delete_side_file(&claim.key).await
    }

    async fn release_pristine_local_claim(&self, st: &mut State) -> Result<(), FaucetError> {
        let Some(claim) = st.local_name_claims.pop() else {
            return Ok(());
        };
        let result = self.release_local_name_claim(claim).await;
        if let Err(e) = &result {
            st.poisoned.get_or_insert_with(|| {
                format!("file sink: a name reservation could not be released: {e}")
            });
        }
        result
    }

    /// Delete the part claims whose files landed, and those older than
    /// [`CLAIM_MAX_AGE`] (left by runs that crashed). Best effort.
    async fn prune_append_claims(&self) -> Result<(), FaucetError> {
        let claims = self.backend.list_side_files(APPEND_CLAIM_PREFIX).await?;
        if claims.is_empty() {
            return Ok(());
        }
        let landed: std::collections::HashSet<String> = self
            .backend
            .list(Area::Destination)
            .await?
            .into_iter()
            .collect();
        let now = unix_secs();
        for claim in claims {
            let Some(name) = claim.strip_prefix(APPEND_CLAIM_PREFIX) else {
                continue;
            };
            let gone = landed.contains(name)
                || self
                    .backend
                    .read_side_file(&claim)
                    .await?
                    .and_then(|b| claim_wall(&b))
                    .is_some_and(|w| now.saturating_sub(w) >= CLAIM_MAX_AGE.as_secs());
            if gone {
                self.backend.delete_side_file(&claim).await?;
            }
        }
        Ok(())
    }

    /// Publish a [`rebases`](Self::rebases) file: under the output lock, add
    /// this writer's new lines to the stored object (or create it).
    async fn publish_rebased(&self, f: &mut OpenFile) -> Result<(), FaucetError> {
        let target = Rebase {
            area: f.area,
            name: f.name.clone(),
            tmp: f.tmp.clone(),
            label: f.label.clone(),
            old: f.fetch_path(),
        };
        let wait = self.lock_timings().wait_max;
        let guard = match self.lock(Purpose::Append, wait).await? {
            Acquired::Held(g) => Some(g),
            Acquired::Unsupported => None,
            Acquired::Busy => {
                return Err(self.busy_error(wait, "nothing of this flush was published"));
            }
        };
        let result = fenced(guard.as_ref(), self.add_to_stored(target)).await;
        if let Some(g) = guard {
            g.release().await;
        }
        result
    }

    async fn add_to_stored(&self, f: Rebase) -> Result<(), FaucetError> {
        let format = self.settings.format;
        let pretty = self.settings.json_lines.pretty;
        let plain = self.settings.codec == Compression::None;
        let Rebase {
            area,
            name,
            tmp,
            label,
            old,
        } = f;
        if let Some(dest) = self.backend.local_path(area, &name)
            && self.ctx().appends_in_place()
        {
            if dest.exists() {
                return blocking(|| {
                    self.verify_execution()?;
                    super::encode::refuse_encrypted(&dest, &label, plain)?;
                    super::encode::prepare_plain_append(&dest, &label, format, pretty)?;
                    super::encode::append_published(&tmp, &dest, &label)?;
                    self.verify_execution()
                });
            }
            return self.backend.publish(&tmp, area, &name).await;
        }
        if !self.backend.exists(area, &name).await? {
            self.backend.publish(&tmp, area, &name).await?;
            return self.backend.settle().await;
        }
        self.backend.fetch(area, &name, &old).await?;
        let joined = async {
            blocking(|| super::encode::refuse_encrypted(&old, &label, plain))?;
            if plain {
                blocking(|| super::encode::prepare_plain_append(&old, &label, format, pretty))?;
            } else {
                let ctx = self.calls.lock().unwrap_or_else(|p| p.into_inner()).clone();
                ctx.with_roundtrip_metering(false)
                    .call_once(
                        "validate compressed append",
                        validate_compressed_append(&old, &label, self.settings.codec),
                    )
                    .await?;
            }
            blocking(|| {
                let mut out = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&old)
                    .map_err(|e| super::layout::io_err("opening", &old, e))?;
                let mut src = std::fs::File::open(&tmp)
                    .map_err(|e| super::layout::io_err("opening", &tmp, e))?;
                std::io::copy(&mut src, &mut out)
                    .map_err(|e| super::layout::io_err("appending to", &old, e))?;
                Ok::<_, FaucetError>(())
            })
        }
        .await;
        if let Err(e) = joined {
            remove_fetched(&old);
            return Err(e);
        }
        self.backend.publish(&old, area, &name).await?;
        self.backend.settle().await?;
        remove_fetched(&tmp);
        Ok(())
    }

    /// A local copy of the published file when the next write continues it.
    async fn existing_copy(&self, need: Existing) -> Result<Option<PathBuf>, FaucetError> {
        match need {
            Existing::Unneeded => Ok(None),
            Existing::Kept(prev) => Ok(Some(prev)),
            Existing::Fetch {
                area,
                name,
                label,
                to,
            } => self
                .fetch_published(area, &name, &label, to)
                .await
                .map(Some),
        }
    }

    async fn fetch_published(
        &self,
        area: Area,
        name: &str,
        label: &str,
        to: PathBuf,
    ) -> Result<PathBuf, FaucetError> {
        if !self.backend.exists(area, name).await? {
            return Err(FaucetError::Sink(format!(
                "file sink: '{label}' was published earlier in this run but is gone, so it \
                 cannot be continued"
            )));
        }
        self.backend.fetch(area, name, &to).await?;
        Ok(to)
    }

    /// Run one encoding step on the open file, then upload any full parts.
    async fn write_chunk(
        &self,
        st: &mut State,
        call: u64,
        op: impl FnOnce(&mut OpenFile, &Ctx<'_>, Option<&Path>) -> Result<(), Failure>,
    ) -> Result<(), FaucetError> {
        let need = Existing::of(st.current.as_ref().expect("a file is open"));
        if !matches!(need, Existing::Unneeded) {
            let cur = st.current.as_mut().expect("a file is open");
            if !cur.rewrite_warned {
                cur.rewrite_warned = true;
                tracing::warn!(
                    file = %cur.label,
                    "file sink: continuing this file after a flush rewrites it whole (its \
                     format or storage can not be appended to), so a long run with frequent \
                     flushes costs time and I/O that grow with the square of its size — add \
                     `{{part}}` to the path, or set max_records_per_file / max_bytes_per_file"
                );
            }
        }
        let existing = self.existing_copy(need).await?;
        st.interrupted = true;
        let cur = st.current.as_mut().expect("a file is open");
        let ctx = self.ctx();
        let result = blocking(|| op(cur, &ctx, existing.as_deref()));
        if let Some(p) = &existing {
            remove_fetched(p);
        }
        match result {
            Ok(()) => cur.has_accepted_rows = true,
            Err(Failure::Clean(e)) => {
                if !st.local_name_claims.is_empty() && !cur.has_accepted_rows {
                    st.current
                        .take()
                        .expect("a pristine file is open")
                        .discard();
                    self.release_pristine_local_claim(st).await?;
                }
                return Err(e);
            }
            Err(Failure::Dirty(e)) => return Err(self.lose(st, call, e).await),
        }
        let parts = cur.take_parts();
        if !parts.is_empty()
            && let Err(e) = self.put_parts(cur, parts).await
        {
            return Err(self.lose(st, call, e).await);
        }
        Ok(())
    }

    async fn put_parts(&self, f: &mut OpenFile, parts: Vec<Vec<u8>>) -> Result<(), FaucetError> {
        if f.stream.is_none() {
            f.stream = Some(self.backend.open_stream(f.area, &f.name).await?);
        }
        let stream = f.stream.as_mut().expect("opened above");
        for p in parts {
            stream.put(p).await?;
        }
        Ok(())
    }

    /// Publish `f` so it holds everything written so far. `keep` keeps a
    /// local copy to continue from.
    async fn publish_file(&self, f: &mut OpenFile, keep: bool) -> Result<(), FaucetError> {
        if !f.has_accepted_rows {
            return Ok(());
        }
        let ctx = self.ctx();
        match blocking(|| f.close(&ctx))? {
            Closed::Nothing => {
                if let Some(target) = &f.delta {
                    blocking(|| target.verify())?;
                }
            }
            Closed::File if f.rebase => self.publish_rebased(f).await?,
            Closed::File => match &mut f.delta {
                Some(dest) => blocking(|| {
                    self.verify_execution()?;
                    dest.append(&f.tmp, &f.label)?;
                    self.verify_execution()
                })?,
                None => {
                    if keep {
                        f.keep_copy();
                    }
                    let target = if ctx.appends_in_place() {
                        self.backend.local_path(f.area, &f.name)
                    } else {
                        None
                    };
                    let published = match target {
                        Some(path)
                            if f.area == Area::Destination
                                && ExecutionFence::current().is_some() =>
                        {
                            Some(blocking(|| PublishedFile::pin(&f.tmp, path))?)
                        }
                        Some(path) => Some(PublishedFile::Path(path)),
                        None => None,
                    };
                    self.backend.publish(&f.tmp, f.area, &f.name).await?;
                    if let Some(target) = &published {
                        blocking(|| target.verify())?;
                    }
                    f.delta = published;
                }
            },
            Closed::Parts(parts) if f.stream.is_none() && parts.len() <= 1 => {
                f.spill(parts.first().map_or(&[][..], Vec::as_slice))?;
                self.backend.publish(&f.tmp, f.area, &f.name).await?;
            }
            Closed::Parts(parts) => {
                self.put_parts(f, parts).await?;
                let stream = f.stream.take().expect("opened by put_parts");
                stream.finish().await?;
            }
        }
        f.mark_published(&ctx);
        Ok(())
    }

    /// Drop the open file after a failure, poisoning the writer when that
    /// loses data a caller was already told was written.
    async fn lose(&self, st: &mut State, call: u64, e: FaucetError) -> FaucetError {
        if let Some(mut f) = st.current.take() {
            if f.at_risk(call) || super::local::rename_outcome_uncertain(&e) {
                st.poison(&f.label, &e);
            } else if self.settings.if_exists == IfExists::Error {
                st.poisoned.get_or_insert_with(|| {
                    format!(
                        "file sink: a write to reserved output '{}' failed: {e}",
                        f.label
                    )
                });
            }
            if let Some(s) = f.stream.take() {
                s.abort().await;
            }
            f.discard();
            if self.template.numbered() {
                st.next_part += 1;
            }
        }
        e
    }

    fn cap_reached(&self, records: usize, bytes: usize) -> bool {
        self.settings
            .max_records_per_file
            .is_some_and(|m| records >= m)
            || self.settings.max_bytes_per_file.is_some_and(|m| bytes >= m)
    }

    /// Publish the open file and move to the next part.
    async fn roll(&self, st: &mut State, call: u64) -> Result<(), FaucetError> {
        if let Some(f) = st.current.as_mut() {
            let at_risk = f.at_risk(call);
            match self.publish_file(f, false).await {
                Ok(()) => {
                    st.pending_at_risk |= at_risk;
                    st.current.take().expect("published above").discard();
                }
                Err(e) => {
                    // The error may be an earlier file's background upload,
                    // reaped here; its records were already reported written.
                    if st.pending_at_risk {
                        st.poison("an earlier upload", &e);
                    }
                    return Err(self.lose(st, call, e).await);
                }
            }
        }
        st.next_part += 1;
        Ok(())
    }
}

impl FileWriter {
    /// Write `rows`, rolling to a new file whenever a cap is reached.
    pub async fn write_rows(&self, rows: &[Value]) -> Result<usize, FaucetError> {
        let mut st = self.state.lock().await;
        st.check()?;
        let owner = self.writer_execution(&mut st, !rows.is_empty()).await?;
        let result = execution_scope(owner.as_ref(), self.write_rows_inner(&mut st, rows)).await;
        st.interrupted = false;
        result
    }

    async fn write_rows_inner(&self, st: &mut State, rows: &[Value]) -> Result<usize, FaucetError> {
        st.call += 1;
        let call = st.call;
        let track_bytes = self.settings.max_bytes_per_file.is_some();
        let mut i = 0;
        while i < rows.len() {
            if st.current.is_none() {
                st.interrupted = true;
                self.open_next(st, call).await?;
            }
            let cur = st.current.as_ref().expect("opened above");
            let (mut records, mut bytes) = (cur.records, cur.bytes);
            let mut end = i;
            while end < rows.len() && !(records > 0 && self.cap_reached(records, bytes)) {
                if track_bytes {
                    bytes += estimate(&rows[end]);
                }
                records += 1;
                end += 1;
            }
            if end > i {
                let chunk = &rows[i..end];
                self.write_chunk(st, call, |f, ctx, existing| f.write(ctx, chunk, existing))
                    .await?;
                st.current.as_mut().expect("still open").bytes = bytes;
            }
            i = end;
            let cur = st.current.as_ref().expect("still open");
            if self.cap_reached(cur.records, cur.bytes) {
                self.roll(st, call).await?;
            }
        }
        self.end_of_write(st, call).await?;
        Ok(rows.len())
    }

    #[cfg(feature = "arrow")]
    pub(crate) fn accepts_scalar_batches(&self) -> bool {
        self.settings.format == FileFormat::Parquet
            && self.settings.parquet.schema.is_none()
            && self.settings.max_bytes_per_file.is_none()
            && self.settings.max_records_per_file.is_none()
    }

    /// Write an Arrow batch on the columnar path (Parquet). The byte cap
    /// counts the batch's in-memory Arrow size, shared evenly by its rows.
    #[cfg(feature = "file-format-parquet")]
    pub async fn write_batch(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        let mut st = self.state.lock().await;
        st.check()?;
        let owner = self
            .writer_execution(&mut st, batch.num_rows() != 0)
            .await?;
        let result = execution_scope(owner.as_ref(), self.write_batch_inner(&mut st, batch)).await;
        st.interrupted = false;
        result
    }

    #[cfg(feature = "file-format-parquet")]
    async fn write_batch_inner(
        &self,
        st: &mut State,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(0);
        }
        let per_row = batch.get_array_memory_size().div_ceil(rows);
        st.call += 1;
        let call = st.call;
        let mut offset = 0;
        while offset < rows {
            if st.current.is_none() {
                st.interrupted = true;
                self.open_next(st, call).await?;
            }
            let cur = st.current.as_ref().expect("opened above");
            let mut room = self
                .settings
                .max_records_per_file
                .map_or(rows - offset, |m| m.saturating_sub(cur.records).max(1));
            if let Some(max) = self.settings.max_bytes_per_file {
                room = room.min(
                    max.saturating_sub(cur.bytes)
                        .div_ceil(per_row.max(1))
                        .max(1),
                );
            }
            let len = room.min(rows - offset);
            let slice = batch.slice(offset, len);
            self.write_chunk(st, call, |f, ctx, existing| {
                f.write_batch(ctx, &slice, existing)
            })
            .await?;
            let cur = st.current.as_mut().expect("still open");
            if self.settings.max_bytes_per_file.is_some() {
                cur.bytes += per_row * len;
            }
            offset += len;
            if self.cap_reached(cur.records, cur.bytes) {
                self.roll(st, call).await?;
            }
        }
        self.end_of_write(st, call).await?;
        Ok(rows)
    }

    /// End of a batch write: close the file when each write is its own
    /// object, then wait for every upload the batch started, so a failed
    /// upload fails the batch that wrote it (and a DLQ receives the right
    /// rows) rather than a later one.
    async fn end_of_write(&self, st: &mut State, call: u64) -> Result<(), FaucetError> {
        if self.settings.object_per_write
            && self.template.numbered()
            && st.current.as_ref().is_some_and(|f| f.has_accepted_rows)
        {
            self.roll(st, call).await?;
        }
        st.interrupted = true;
        let settled = self.backend.settle().await;
        let at_risk = std::mem::take(&mut st.pending_at_risk);
        if let Err(e) = settled {
            if at_risk {
                st.poison("an upload", &e);
            } else if self.settings.if_exists == IfExists::Error {
                st.poisoned.get_or_insert_with(|| {
                    format!("file sink: settling a reserved output failed: {e}")
                });
            }
            return Err(e);
        }
        Ok(())
    }

    /// Publish the open file so it holds everything written so far, and wait
    /// until every file closed earlier has landed too. A failure poisons the
    /// writer: everything unpublished was already reported as written.
    pub async fn flush(&self) -> Result<(), FaucetError> {
        let mut st = self.state.lock().await;
        if st.completed
            && !st.pending_at_risk
            && !st
                .current
                .as_ref()
                .is_some_and(|f| f.has_accepted_rows && !f.published)
        {
            return Ok(());
        }
        st.check()?;
        let has_output = st.current.is_some();
        let owner = self.writer_execution(&mut st, has_output).await?;
        st.interrupted = true;
        let result = execution_scope(owner.as_ref(), self.flush_inner(&mut st)).await;
        st.interrupted = false;
        result
    }

    async fn flush_inner(&self, st: &mut State) -> Result<(), FaucetError> {
        let call = st.call + 1;
        if self.settings.object_per_flush && self.template.numbered() {
            if st.current.as_ref().is_some_and(|f| f.has_accepted_rows) {
                self.roll(st, call).await?;
            }
        } else if let Some(f) = st.current.as_mut() {
            let keep = self.backend.local_path(f.area, &f.name).is_none();
            if let Err(e) = self.publish_file(f, keep).await {
                if st.pending_at_risk {
                    st.poison("an earlier upload", &e);
                }
                return Err(self.lose(st, call, e).await);
            }
        }
        let settled = self.backend.settle().await;
        st.pending_at_risk = false;
        if let Err(e) = settled {
            st.poison("an upload", &e);
            return Err(e);
        }
        blocking(|| self.verify_execution())
    }

    /// End of a successful run: with `if_exists: replace`, delete this
    /// template's files the run did not write (parts left by a longer
    /// earlier run). Skipped when the template's names are unique to the run.
    pub async fn complete(&self) -> Result<(), FaucetError> {
        let mut st = self.state.lock().await;
        if st.completed {
            return Ok(());
        }
        st.check()?;
        let error_mode = self.settings.if_exists == IfExists::Error;
        if error_mode
            && st
                .current
                .as_ref()
                .is_some_and(|f| f.has_accepted_rows && !f.published)
        {
            return Err(FaucetError::Sink(
                "file sink: flush the reserved output before completing the writer".into(),
            ));
        }
        if error_mode || (self.backend.requires_execution_fence() && !self.overwriting()) {
            let needs_prune =
                self.settings.if_exists != IfExists::Replace || self.settings.prune_stale;
            let owner = match st.execution.take() {
                Some(owner) => Some(owner),
                None if needs_prune => self.acquire_execution(self.lock_timings().wait_max).await?,
                None => None,
            };
            st.interrupted = true;
            let result = execution_scope(owner.as_ref(), self.complete_inner(&mut st)).await;
            if result.is_ok() {
                st.completed = true;
                st.interrupted = false;
            }
            return result;
        }
        self.complete_inner(&mut st).await
    }

    async fn complete_inner(&self, st: &mut State) -> Result<(), FaucetError> {
        if let Some(g) = st.append_hold.take() {
            g.release().await;
        }
        match self.settings.if_exists {
            IfExists::Error => {
                self.backend.settle().await?;
                while let Some(claim) = st.local_name_claims.pop() {
                    self.release_local_name_claim(claim).await?;
                }
                return Ok(());
            }
            IfExists::Append => {
                self.backend.settle().await?;
                if self.template.numbered()
                    && let Err(e) = self.prune_append_claims().await
                {
                    tracing::warn!(error = %e, "file sink: could not prune part claims; they are pruned by a later run");
                }
                return Ok(());
            }
            IfExists::Replace => {}
        }
        if self.overwriting() || !self.settings.prune_stale {
            return Ok(());
        }
        let has_current_output = st.current.as_ref().is_some_and(|f| f.has_accepted_rows);
        let first_unwritten = match (st.next_part, has_current_output) {
            (0, _) => 1,
            (n, true) => n + 1,
            (n, false) => n,
        };
        self.backend.settle().await?;
        if let Some(target) = st.current.as_ref().and_then(|file| file.delta.as_ref()) {
            blocking(|| target.verify())?;
        }
        let stale: Vec<String> = self
            .existing(Area::Destination)
            .await?
            .into_iter()
            .filter(|(n, _)| *n >= first_unwritten)
            .map(|(_, name)| name)
            .collect();
        self.delete_all(Area::Destination, stale).await?;
        self.backend.sync_destination().await
    }

    /// `write_mode: overwrite`: finish an interrupted move of an earlier run,
    /// then start with an empty swap area.
    pub async fn begin_overwrite(&self) -> Result<(), FaucetError> {
        let wait = self.lock_timings().wait_max;
        if let Some(owner) = self.acquire_execution(wait).await? {
            // The fence excludes other fenced writers on this host; the lease
            // lock is also taken, so a writer without the fence (another
            // client of the same export, a filesystem that grants locks to
            // some clients only) always shares one lock with this one.
            return owner
                .scope(async {
                    self.backend.prepare(Area::Destination).await?;
                    let guard = match self.lock(Purpose::Commit, wait).await? {
                        Acquired::Held(g) => Some(g),
                        Acquired::Unsupported => None,
                        Acquired::Busy => {
                            return Err(self.busy_error(wait, "this overwrite run did not start"));
                        }
                    };
                    let result = self.begin_locked(guard.as_ref()).await;
                    if let Some(g) = guard {
                        g.release().await;
                    }
                    result
                })
                .await;
        }
        self.backend.prepare(Area::Destination).await?;
        let guard = match self.lock(Purpose::Commit, wait).await? {
            Acquired::Held(g) => Some(g),
            Acquired::Unsupported => None,
            Acquired::Busy => {
                return Err(self.busy_error(wait, "this overwrite run did not start"));
            }
        };
        let result = self.begin_locked(guard.as_ref()).await;
        if let Some(g) = guard {
            g.release().await;
        }
        result
    }

    /// Report (once per call, best effort) swap areas an earlier release left
    /// under this template's old lossy name. They are not recovered here.
    async fn warn_legacy_swap_areas(&self) {
        match self.backend.legacy_swap_areas().await {
            Ok(found) if !found.is_empty() => {
                let shown: Vec<&str> = found.iter().take(5).map(String::as_str).collect();
                tracing::warn!(
                    areas = %shown.join(", "),
                    "found overwrite swap area(s) from an earlier release under the old name; \
                     they are not recovered automatically (this may also be the area of another \
                     output whose template differs only in unsafe characters). A successful \
                     overwrite run replaces the whole output; delete them after checking"
                );
            }
            Ok(_) => {}
            Err(e) => tracing::debug!(error = %e, "listing legacy swap areas failed"),
        }
    }

    /// Finish an overwrite commit an earlier release left half done under its
    /// old swap-area name, when it provably belongs to this output.
    ///
    /// The earlier release named the area by a lossy tag, so another output of
    /// the same directory can share it. A commit marker there is adopted only
    /// when it parses and every file it names is one of this template's files
    /// (a zero-file marker proves nothing); any other marker is left alone
    /// with a warning (it is another output's, whose own writer recovers it).
    /// Recovery runs under the lock held on both names, and a failure stops
    /// this run before it changes anything.
    async fn adopt_legacy_commits(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        let Some(view) = self.backend.legacy_view() else {
            return Ok(());
        };
        let legacy = Self::new(self.settings.clone(), self.template.clone(), view)?;
        legacy.set_call_context(self.calls.lock().unwrap_or_else(|p| p.into_inner()).clone());
        let census = match legacy.commit_census().await {
            Ok(census) => census,
            Err(e) => {
                tracing::warn!(
                    output = %self.lock_label(),
                    error = %e,
                    "found overwrite commit metadata under the earlier release's swap-area name                      that does not belong to this output's files; it is left alone (it may be                      another output's, which recovers it itself)"
                );
                return Ok(());
            }
        };
        if census.markers.is_empty() {
            return Ok(());
        }
        if census
            .markers
            .iter()
            .any(|entry| entry.marker.names.is_empty())
        {
            tracing::warn!(
                output = %self.lock_label(),
                "found a zero-file overwrite commit under the earlier release's swap-area name; \
                 it cannot be tied to this output and is left alone"
            );
            return Ok(());
        }
        tracing::warn!(
            output = %self.lock_label(),
            "finishing an overwrite commit an earlier release left half done"
        );
        legacy.recover(census, g).await.map(|_| ())
    }

    async fn begin_locked(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        self.warn_legacy_swap_areas().await;
        self.adopt_legacy_commits(g).await?;
        let census = self.commit_census().await?;
        if census.completed_token(self.overwrite_run.get().map(String::as_str)) {
            self.cleanup_completed(&census, g).await?;
            return Err(overwrite_metadata("this overwrite run already completed"));
        }
        self.recover(census, g).await?;
        verify(g).await?;
        fenced(g, self.clear_swap()).await?;
        fenced(g, self.backend.prepare(Area::Swap)).await?;
        fenced(g, self.put_marker(SWAP_MARKER, "")).await
    }

    /// Publish the validated staged files, then remove stale output and staging.
    pub async fn commit_overwrite(&self) -> Result<(), FaucetError> {
        self.state.lock().await.check()?;
        let wait = self.lock_timings().wait_max;
        if let Some(owner) = self.acquire_execution(wait).await? {
            return owner
                .scope(async {
                    self.backend.settle().await?;
                    let guard = match self.lock(Purpose::Commit, wait).await? {
                        Acquired::Held(g) => Some(g),
                        Acquired::Unsupported => None,
                        Acquired::Busy => {
                            return Err(FaucetError::Sink(format!(
                                "file sink: another run is still committing '{}'; nothing was moved",
                                self.lock_label()
                            )));
                        }
                    };
                    let result = self.commit_locked(guard.as_ref()).await;
                    if let Some(g) = guard {
                        g.release().await;
                    }
                    result
                })
                .await;
        }
        self.backend.settle().await?;
        let guard = match self.lock(Purpose::Commit, wait).await? {
            Acquired::Held(g) => Some(g),
            Acquired::Unsupported => None,
            Acquired::Busy => {
                return Err(FaucetError::Sink(format!(
                    "file sink: another run is still committing '{}'; nothing was moved",
                    self.lock_label()
                )));
            }
        };
        let result = self.commit_locked(guard.as_ref()).await;
        if let Some(g) = guard {
            g.release().await;
        }
        result
    }

    async fn commit_locked(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        let census = self.commit_census().await?;
        if census.completed.as_ref().is_some_and(|entry| entry.own) {
            return self.cleanup_completed(&census, g).await;
        }
        let run = self.overwrite_run.get().map(String::as_str);
        if census.completed_token(run) {
            if self.backend.exists(Area::Swap, SWAP_MARKER).await? {
                return Err(overwrite_metadata(
                    "completed run has an unexpected swap marker",
                ));
            }
            return Ok(());
        }
        if census.markers.iter().any(|entry| entry.own) {
            return match self.recover(census, g).await? {
                OwnMove::Finished => Ok(()),
                OwnMove::Superseded => Err(overwrite_metadata(
                    "a later overwrite finished; this run's staged files were discarded",
                )),
                OwnMove::None => Err(overwrite_metadata("this run's commit is still pending")),
            };
        }
        if !self.backend.exists(Area::Swap, SWAP_MARKER).await? {
            return Err(FaucetError::Sink(format!(
                "file sink: overwrite swap area '{}' is missing, so there is nothing to move \
             into place; the destination is unchanged",
                self.backend.describe(Area::Swap, "")
            )));
        }
        let names = self.staged_names(None, true).await?;
        let seq = census.next_seq()?;
        // The names that already exist in the destination: for these an
        // old file of the same name is indistinguishable from the promoted one
        // once the staged copy is gone, so recovery needs more than "present".
        let existing: HashSet<String> = self
            .existing(Area::Destination)
            .await?
            .into_iter()
            .map(|(_, n)| n)
            .collect();
        let replaced = names
            .iter()
            .filter(|n| existing.contains(*n))
            .cloned()
            .collect();
        let marker = CommitMarker {
            seq,
            written: Some(unix_secs()),
            names,
            replaced: Some(replaced),
        };
        self.cleanup_completed(&census, g).await?;
        verify(g).await?;
        fenced(
            g,
            self.put_marker(COMMIT_MARKER, &marker.render(run, &self.template.name)?),
        )
        .await?;
        if let Err(error) = self.publish_and_record(run, true, &marker, g).await {
            self.release_marker(marker, g).await;
            return Err(error);
        }
        self.drop_commit_area(run, true, g).await
    }

    async fn release_marker(&self, mut marker: CommitMarker, g: Option<&LockGuard>) {
        marker.written = Some(0);
        let run = self.overwrite_run.get().map(String::as_str);
        let result = async {
            verify(g).await?;
            fenced(
                g,
                self.put_marker(COMMIT_MARKER, &marker.render(run, &self.template.name)?),
            )
            .await
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(error = %e, "file sink: could not release the overwrite commit marker");
        }
    }

    /// Discard this run's staging or recover a commit with intact staging.
    pub async fn abort_overwrite(&self) -> Result<(), FaucetError> {
        let wait = self.lock_timings().abort_wait;
        {
            let mut st = self.state.lock().await;
            // Drop the open file's scratch files and append hold first: a busy
            // fence must not leave them behind.
            self.discard_inner(&mut st).await;
            if let Some(owner) = self.acquire_execution(wait).await? {
                return owner
                    .scope(async {
                        let guard = match self.lock(Purpose::Commit, wait).await? {
                            Acquired::Held(g) => Some(g),
                            Acquired::Unsupported => None,
                            Acquired::Busy => {
                                return Err(self.busy_error(
                                    wait,
                                    "this overwrite run's staging was preserved",
                                ));
                            }
                        };
                        let result = self.abort_locked(guard.as_ref()).await;
                        if let Some(g) = guard {
                            g.release().await;
                        }
                        result
                    })
                    .await;
            }
        }
        let guard = match self.lock(Purpose::Commit, wait).await? {
            Acquired::Held(g) => Some(g),
            Acquired::Unsupported => None,
            Acquired::Busy => {
                return Err(self.busy_error(wait, "this overwrite run's staging was preserved"));
            }
        };
        let result = self.abort_locked(guard.as_ref()).await;
        if let Some(g) = guard {
            g.release().await;
        }
        result
    }

    async fn abort_locked(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        let census = match self.commit_census().await {
            Ok(census) => census,
            Err(error) => {
                // A census another run's metadata makes unreadable must not
                // keep this run's own staging forever: without a commit
                // marker of its own it holds nothing to recover, so clear it.
                let own = self.overwrite_run.get().map(String::as_str);
                // Only for metadata that is invalid (another run's marker or
                // ledger): a refused read or a store error is returned as it
                // is, and no further read is made.
                let invalid_metadata = error.to_string().contains("overwrite recovery:");
                if invalid_metadata && matches!(self.own_marker(own).await, Ok(None)) {
                    tracing::warn!(
                        error = %error,
                        "file sink: the overwrite commit state is unreadable; clearing only this run's staging"
                    );
                    verify(g).await?;
                    return fenced(g, async {
                        self.backend.cancel().await;
                        self.clear_swap().await
                    })
                    .await;
                }
                return Err(error);
            }
        };
        if self.recover(census, g).await? == OwnMove::None {
            verify(g).await?;
            fenced(g, async {
                self.backend.cancel().await;
                self.clear_swap().await
            })
            .await?;
        }
        Ok(())
    }

    /// Whether an overwrite swap area exists right now: this run's own; or,
    /// without a run token (the `faucet status` probe), the untokened area or
    /// any run's tokened one.
    pub async fn swap_area_exists(&self) -> Result<bool, FaucetError> {
        if self.backend.exists(Area::Swap, SWAP_MARKER).await?
            || self.backend.exists(Area::Swap, COMMIT_MARKER).await?
        {
            return Ok(true);
        }
        Ok(self.overwrite_run.get().is_none() && !self.backend.swap_runs().await?.is_empty())
    }

    /// Drop the open file's scratch files without publishing it.
    pub async fn discard(&self) {
        let mut st = self.state.lock().await;
        self.discard_inner(&mut st).await;
    }

    async fn discard_inner(&self, st: &mut State) {
        if let Some(mut f) = st.current.take() {
            if let Some(s) = f.stream.take() {
                s.abort().await;
            }
            f.discard();
        }
        if let Some(g) = st.append_hold.take() {
            g.release().await;
        }
        if st.execution.take().is_some() {
            st.interrupted = true;
        }
    }

    async fn put_marker(&self, name: &str, body: &str) -> Result<(), FaucetError> {
        self.verify_execution()?;
        let scratch = self.backend.scratch_path(Area::Swap, name);
        faucet_core::path_guard::check(&scratch)?;
        super::local::write_fresh(&scratch, body.as_bytes()).map_err(|e| {
            FaucetError::Sink(format!(
                "file sink: writing the overwrite marker '{}': {e}",
                scratch.display()
            ))
        })?;
        self.backend.publish(&scratch, Area::Swap, name).await?;
        self.backend.settle().await
    }

    async fn own_marker(&self, run: Option<&str>) -> Result<Option<String>, FaucetError> {
        let text = self
            .backend
            .read_swap_run_marker(run, COMMIT_MARKER)
            .await?;
        if text.is_some() || !self.backend.exists(Area::Swap, COMMIT_MARKER).await? {
            return Ok(text);
        }
        let to = self.backend.scratch_path(Area::Swap, COMMIT_MARKER);
        self.backend.fetch(Area::Swap, COMMIT_MARKER, &to).await?;
        let text = std::fs::read_to_string(&to);
        let _ = std::fs::remove_file(&to);
        text.map(Some)
            .map_err(|e| FaucetError::Sink(format!("file sink: reading the overwrite marker: {e}")))
    }

    fn staged_names<'a>(
        &'a self,
        run: Option<&'a str>,
        own: bool,
    ) -> impl Future<Output = Result<Vec<String>, FaucetError>> + Send + 'a {
        let listing = if own {
            self.backend.list(Area::Swap)
        } else {
            self.backend.list_swap_run(run)
        };
        async move {
            let mut names = listing.await?;
            // A scratch file left beside a marker by a crash between its
            // write and its rename is not staged output (the next prepare
            // sweeps it).
            names.retain(|name| {
                name != SWAP_MARKER && name != COMMIT_MARKER && !is_scratch_name(name)
            });
            validate_names(&self.template, &names)?;
            names.sort_unstable();
            Ok(names)
        }
    }

    async fn commit_census(&self) -> Result<CommitCensus, FaucetError> {
        let ledger = self
            .backend
            .read_commit_record()
            .await?
            .as_deref()
            .map(parse_ledger)
            .transpose()?;
        let mut receipt = self
            .backend
            .read_side_file(COMPLETION_RECEIPT)
            .await?
            .as_deref()
            .map(|text| CommitReceipt::parse(text, &self.template))
            .transpose()?
            .filter(|receipt| ledger.is_none_or(|seq| receipt.seq >= seq));
        let own = self.overwrite_run.get().map(String::as_str);
        let mut runs = vec![None];
        let mut tokens = HashSet::new();
        for token in self.backend.swap_runs().await? {
            if !faucet_core::idempotency::is_overwrite_run_token(&token)
                || !tokens.insert(token.clone())
            {
                return Err(overwrite_metadata(
                    "invalid or duplicate swap run in discovery",
                ));
            }
            runs.push(Some(token));
        }
        if let Some(token) = own
            && !tokens.contains(token)
        {
            runs.push(Some(token.to_owned()));
        }
        let now = unix_secs();
        let mut markers = Vec::new();
        let mut sequences = HashSet::new();
        let mut completed = None;
        for run in runs {
            let is_own = run.as_deref() == own;
            let text = if is_own {
                self.own_marker(own).await?
            } else {
                self.backend
                    .read_swap_run_marker(run.as_deref(), COMMIT_MARKER)
                    .await?
            };
            let Some(text) = text else { continue };
            let mut marker = CommitMarker::parse(&text, run.as_deref(), &self.template.name)?;
            validate_names(&self.template, &marker.names)?;
            if !sequences.insert(marker.seq) {
                return Err(overwrite_metadata("conflicting commit sequence"));
            }
            marker.names.sort_unstable();
            let run_identity = run.as_deref().unwrap_or("");
            if let Some(receipt) = &receipt
                && (receipt.seq == marker.seq || (run.is_some() && receipt.run == run_identity))
            {
                if receipt.run != run_identity
                    || receipt.seq != marker.seq
                    || receipt.names != marker.names
                {
                    return Err(overwrite_metadata(
                        "completion receipt does not match commit marker",
                    ));
                }
                completed = Some(CompletedCommit { run, own: is_own });
                continue;
            }
            if ledger == Some(marker.seq) {
                if receipt.is_some() {
                    return Err(overwrite_metadata("conflicting commit sequence"));
                }
                // The previous release recorded the ledger before it dropped
                // the area (the receipt came later), so a ledger at the
                // marker's sequence with no receipt is a finished commit:
                // adopt it, write the receipt and drop the area.
                receipt = Some(CommitReceipt {
                    version: 1,
                    seq: marker.seq,
                    run: run_identity.to_owned(),
                    template: self.template.name.clone(),
                    names: marker.names.clone(),
                });
                completed = Some(CompletedCommit { run, own: is_own });
                continue;
            }
            let live = !is_own && marker.owner_alive(now);
            // A marker an already-recorded newer commit superseded is only
            // dropped (its staging is irrelevant). Otherwise staging may hold
            // fewer files than the manifest (a promotion that stopped part
            // way moved some of them) but never a file the manifest does not
            // name; each name is then in staging or already in place.
            let superseded = receipt
                .as_ref()
                .map(|r| r.seq)
                .or(ledger)
                .is_some_and(|newest| newest > marker.seq);
            if !live && !superseded {
                let staged = self.staged_names(run.as_deref(), is_own).await?;
                if staged
                    .iter()
                    .any(|n| marker.names.binary_search(n).is_err())
                {
                    return Err(overwrite_metadata("manifest does not match staged files"));
                }
            }
            markers.push(PendingCommit {
                run,
                marker,
                own: is_own,
                live,
            });
        }
        markers.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.marker.seq));
        if completed.is_none() && receipt.as_ref().is_some_and(|r| Some(r.seq) != ledger) {
            return Err(overwrite_metadata(
                "completion receipt has no matching commit marker",
            ));
        }
        Ok(CommitCensus {
            ledger: receipt.as_ref().map(|r| r.seq).or(ledger),
            receipt,
            completed,
            markers,
        })
    }

    async fn cleanup_completed(
        &self,
        census: &CommitCensus,
        g: Option<&LockGuard>,
    ) -> Result<(), FaucetError> {
        if let Some((entry, receipt)) = census.completed.as_ref().zip(census.receipt.as_ref()) {
            self.record_completion(receipt, g).await?;
            self.drop_commit_area(entry.run.as_deref(), entry.own, g)
                .await?;
            self.drop_moving(receipt.seq, g).await;
        }
        Ok(())
    }

    async fn recover(
        &self,
        census: CommitCensus,
        g: Option<&LockGuard>,
    ) -> Result<OwnMove, FaucetError> {
        self.cleanup_completed(&census, g).await?;
        let mut last = census.ledger;
        let mut own = if census.completed.as_ref().is_some_and(|entry| entry.own) {
            OwnMove::Finished
        } else {
            OwnMove::None
        };
        let blocked_by_live = census.markers.first().is_some_and(|entry| entry.live);
        for entry in census.markers {
            if entry.live {
                continue;
            }
            let run = entry.run.as_deref();
            let seq = entry.marker.seq;
            if last.is_some_and(|seq_done| seq_done > seq) {
                self.drop_commit_area(run, entry.own, g).await?;
                self.drop_moving(seq, g).await;
                if entry.own {
                    own = OwnMove::Superseded;
                }
            } else if blocked_by_live {
                if entry.own {
                    return Err(overwrite_metadata("a newer overwrite is still pending"));
                }
            } else {
                self.publish_and_record(run, entry.own, &entry.marker, g)
                    .await?;
                self.drop_commit_area(run, entry.own, g).await?;
                last = Some(seq);
                if entry.own {
                    own = OwnMove::Finished;
                }
            }
        }
        Ok(own)
    }

    async fn publish_and_record(
        &self,
        run: Option<&str>,
        own: bool,
        marker: &CommitMarker,
        g: Option<&LockGuard>,
    ) -> Result<(), FaucetError> {
        let stale = self.unlisted_destination(&marker.names).await?;
        // Files a stopped promotion already moved are no longer staged: move
        // what is still staged, accept what is already in place, and refuse
        // only a name found in neither.
        let staged: HashSet<String> = self.staged_names(run, own).await?.into_iter().collect();
        let placed: HashSet<String> = if staged.len() == marker.names.len() {
            HashSet::new()
        } else {
            self.existing(Area::Destination)
                .await?
                .into_iter()
                .map(|(_, n)| n)
                .collect()
        };
        // A name that is not staged but is in the destination was moved by a
        // stopped promotion, unless it is one an old file of the same name
        // occupied before the commit: then it counts only if this commit
        // recorded that it started moving it (the `moving-<seq>` side file,
        // written before each batch), so an old file is never taken for the
        // new one.
        let mut moving: HashSet<String> = self.read_moving(marker.seq).await?;
        let replaced: HashSet<&str> = marker
            .replaced
            .iter()
            .flatten()
            .map(String::as_str)
            .collect();
        let ambiguous = |name: &String| {
            marker.replaced.is_some() && replaced.contains(name.as_str()) && !moving.contains(name)
        };
        if let Some(name) = marker
            .names
            .iter()
            .find(|n| !staged.contains(*n) && placed.contains(*n) && ambiguous(n))
        {
            return Err(overwrite_metadata(&format!(
                "'{name}' is no longer staged and an older file of that name is in the destination; \
                 it cannot be shown that the commit moved it"
            )));
        }
        verify(g).await?;
        let (staged, placed) = (&staged, &placed);
        let mut moves: Vec<Result<(), FaucetError>> = Vec::new();
        for (batch_index, batch) in marker.names.chunks(SWAP_CONCURRENCY).enumerate() {
            let to_move: Vec<&String> = batch.iter().filter(|n| staged.contains(*n)).collect();
            if !to_move.is_empty() && marker.replaced.is_some() {
                // One small file per batch (a JSON array, so any name
                // round-trips): the total written is linear in the files.
                moving.extend(to_move.iter().map(|n| (*n).clone()));
                let text = serde_json::to_string(&to_move)
                    .map_err(|_| overwrite_metadata("could not encode the moving record"))?;
                verify(g).await?;
                fenced(
                    g,
                    self.backend.write_side_file(
                        &format!("{MOVING_PREFIX}{}-{batch_index}", marker.seq),
                        &text,
                    ),
                )
                .await?;
            }
            let done = stream::iter(0..batch.len())
                .map(|index| async move {
                    let name = &batch[index];
                    if !staged.contains(name) {
                        return if placed.contains(name) {
                            Ok(())
                        } else {
                            Err(overwrite_metadata(
                                "a staged file is in neither the swap area nor the destination",
                            ))
                        };
                    }
                    let promoted = if own {
                        fenced(g, self.backend.promote(name)).await
                    } else {
                        fenced(g, self.backend.promote_from_swap_run(run, name)).await
                    };
                    match promoted {
                        Ok(()) => Ok(()),
                        // The move was recorded as started just above; an answer
                        // lost after it took effect leaves the staged file gone
                        // and the new one in place.
                        Err(e) if self.moved_despite_error(run, own, name).await => {
                            tracing::debug!(error = %e, "file sink: a promotion reported an error after taking effect");
                            Ok(())
                        }
                        Err(e) => Err(e),
                    }
                })
                .buffer_unordered(SWAP_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            moves.extend(done);
        }
        moves.into_iter().collect::<Result<Vec<()>, _>>()?;
        verify(g).await?;
        fenced(g, self.delete_all(Area::Destination, stale)).await?;
        verify(g).await?;
        fenced(g, self.backend.sync_destination()).await?;
        let receipt = CommitReceipt {
            version: 1,
            seq: marker.seq,
            run: run.unwrap_or("").to_owned(),
            template: self.template.name.clone(),
            names: marker.names.clone(),
        };
        self.record_completion(&receipt, g).await?;
        self.drop_moving(marker.seq, g).await;
        Ok(())
    }

    /// Whether `name` was moved although its promotion reported an error: it
    /// is no longer staged and is in the destination.
    async fn moved_despite_error(&self, run: Option<&str>, own: bool, name: &str) -> bool {
        let staged = if own {
            self.backend.exists(Area::Swap, name).await
        } else {
            self.backend
                .list_swap_run(run)
                .await
                .map(|names| names.iter().any(|n| n == name))
        };
        matches!(staged, Ok(false))
            && matches!(self.backend.exists(Area::Destination, name).await, Ok(true))
    }

    /// The names the commit of `seq` recorded as started moving.
    async fn read_moving(&self, seq: u128) -> Result<HashSet<String>, FaucetError> {
        let mut moving = HashSet::new();
        for file in self
            .backend
            .list_side_files(&format!("{MOVING_PREFIX}{seq}-"))
            .await?
        {
            if let Some(text) = self.backend.read_side_file(&file).await? {
                match serde_json::from_str::<Vec<String>>(&text) {
                    Ok(names) => moving.extend(names),
                    Err(_) => {
                        tracing::warn!(file = %file, "file sink: ignoring an unreadable moving record")
                    }
                }
            }
        }
        Ok(moving)
    }

    /// Delete the moving records of `seq` (best effort: they only matter while
    /// that commit is unfinished).
    async fn drop_moving(&self, seq: u128, g: Option<&LockGuard>) {
        let Ok(files) = self
            .backend
            .list_side_files(&format!("{MOVING_PREFIX}{seq}-"))
            .await
        else {
            return;
        };
        for file in files {
            let _ = fenced(g, self.backend.delete_side_file(&file)).await;
        }
    }

    async fn record_completion(
        &self,
        receipt: &CommitReceipt,
        g: Option<&LockGuard>,
    ) -> Result<(), FaucetError> {
        let text = serde_json::to_string(receipt)
            .map_err(|_| overwrite_metadata("could not encode completion receipt"))?;
        verify(g).await?;
        fenced(g, self.backend.write_side_file(COMPLETION_RECEIPT, &text)).await?;
        verify(g).await?;
        fenced(
            g,
            self.backend.write_commit_record(&receipt.seq.to_string()),
        )
        .await
    }

    async fn drop_commit_area(
        &self,
        run: Option<&str>,
        own: bool,
        g: Option<&LockGuard>,
    ) -> Result<(), FaucetError> {
        verify(g).await?;
        if own {
            fenced(g, self.clear_swap()).await?;
            verify(g).await?;
            fenced(g, self.backend.delete(Area::Swap, COMMIT_MARKER)).await
        } else {
            fenced(g, self.backend.drop_swap_run(run)).await
        }
    }

    async fn unlisted_destination(&self, names: &[String]) -> Result<Vec<String>, FaucetError> {
        let kept: HashSet<&str> = names.iter().map(String::as_str).collect();
        let stale = self
            .existing(Area::Destination)
            .await?
            .into_iter()
            .map(|(_, n)| n)
            .filter(|n| !kept.contains(n.as_str()))
            .collect();
        Ok(stale)
    }

    /// Delete everything in the swap area but the commit marker, the swap
    /// marker last.
    async fn clear_swap(&self) -> Result<(), FaucetError> {
        let files: Vec<String> = self
            .backend
            .list(Area::Swap)
            .await?
            .into_iter()
            .filter(|n| n != SWAP_MARKER && n != COMMIT_MARKER)
            .collect();
        self.delete_all(Area::Swap, files).await?;
        self.backend.delete(Area::Swap, SWAP_MARKER).await
    }

    async fn delete_all(&self, area: Area, names: Vec<String>) -> Result<(), FaucetError> {
        if names.is_empty() {
            return Ok(());
        }
        self.backend.delete_many(area, &names).await
    }
}

/// What [`FileWriter`]'s own interrupted commit came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnMove {
    /// No commit of this run had started.
    None,
    /// Its move into place was finished now.
    Finished,
    /// A later commit of the output finished first; the area was dropped.
    Superseded,
}

/// A parsed [`COMMIT_MARKER`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct CommitMarker {
    /// The commit's sequence; 0 for a marker an earlier release wrote.
    seq: u128,
    /// The Unix second it was written; `None` for an earlier release's.
    written: Option<u64>,
    /// The files the commit moves into place.
    names: Vec<String>,
    /// The subset that already existed in the destination when the marker was
    /// written; `None` for a marker an earlier release wrote.
    replaced: Option<Vec<String>>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct CommitManifest {
    run: String,
    template: String,
    seq: u128,
    written: u64,
    count: usize,
    names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replaced: Option<Vec<String>>,
}

struct PendingCommit {
    run: Option<String>,
    marker: CommitMarker,
    own: bool,
    live: bool,
}

struct CompletedCommit {
    run: Option<String>,
    own: bool,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct CommitReceipt {
    version: u8,
    seq: u128,
    run: String,
    template: String,
    names: Vec<String>,
}

impl CommitReceipt {
    fn parse(text: &str, template: &NameTemplate) -> Result<Self, FaucetError> {
        let receipt: Self = serde_json::from_str(text)
            .map_err(|_| overwrite_metadata("invalid completion receipt"))?;
        if receipt.version != 1
            || receipt.template != template.name
            || (!receipt.run.is_empty()
                && !faucet_core::idempotency::is_overwrite_run_token(&receipt.run))
        {
            return Err(overwrite_metadata("invalid completion receipt"));
        }
        validate_names(template, &receipt.names)?;
        if !receipt.names.is_sorted() {
            return Err(overwrite_metadata("unsorted completion receipt manifest"));
        }
        Ok(receipt)
    }
}

struct CommitCensus {
    ledger: Option<u128>,
    receipt: Option<CommitReceipt>,
    completed: Option<CompletedCommit>,
    markers: Vec<PendingCommit>,
}

impl CommitCensus {
    fn completed_token(&self, run: Option<&str>) -> bool {
        run.is_some()
            && self
                .receipt
                .as_ref()
                .is_some_and(|r| Some(r.run.as_str()) == run)
    }

    fn next_seq(&self) -> Result<u128, FaucetError> {
        let floor = self
            .markers
            .first()
            .map(|entry| entry.marker.seq)
            .max(self.ledger)
            .unwrap_or(0);
        let next = floor
            .checked_add(1)
            .ok_or_else(|| overwrite_metadata("commit sequence exhausted"))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        Ok(now.max(next))
    }
}

fn overwrite_metadata(reason: &str) -> FaucetError {
    FaucetError::Sink(format!("file sink: overwrite recovery: {reason}"))
}

fn decimal<T: std::str::FromStr + ToString>(text: &str) -> Option<T> {
    let value: T = text.parse().ok()?;
    (value.to_string() == text).then_some(value)
}

fn parse_ledger(text: &str) -> Result<u128, FaucetError> {
    decimal(text).ok_or_else(|| overwrite_metadata("invalid commit ledger"))
}

fn validate_names(template: &NameTemplate, names: &[String]) -> Result<(), FaucetError> {
    let mut seen = HashSet::new();
    for name in names {
        if name.contains(['/', '\\', '\0', ':'])
            || matches!(name.as_str(), "" | "." | ".." | SWAP_MARKER | COMMIT_MARKER)
            || template.part_of(name).is_none()
            || !seen.insert(name)
        {
            return Err(overwrite_metadata("invalid or duplicate staged filename"));
        }
    }
    Ok(())
}

impl CommitMarker {
    fn parse(text: &str, run: Option<&str>, template: &str) -> Result<Self, FaucetError> {
        let invalid = || overwrite_metadata("invalid commit marker");
        let (first, rest) = text.split_once('\n').unwrap_or((text, ""));
        if first == MANIFEST_HEADER || first == MANIFEST_HEADER_V2 {
            let body = rest.strip_suffix('\n').ok_or_else(invalid)?;
            if body.contains(['\r', '\n']) {
                return Err(invalid());
            }
            let manifest: CommitManifest = serde_json::from_str(body).map_err(|_| invalid())?;
            if manifest.count != manifest.names.len()
                || manifest.run != run.unwrap_or("")
                || manifest.template != template
            {
                return Err(invalid());
            }
            return Ok(Self {
                seq: manifest.seq,
                written: Some(manifest.written),
                names: manifest.names,
                replaced: manifest.replaced,
            });
        }
        let (seq, written, body) = if let Some(header) = first.strip_prefix(COMMIT_HEADER) {
            let (seq, written) = header.split_once(' ').ok_or_else(invalid)?;
            (
                decimal(seq).ok_or_else(invalid)?,
                Some(decimal(written).ok_or_else(invalid)?),
                rest,
            )
        } else if first.starts_with("#faucet-commit") {
            return Err(invalid());
        } else {
            if text.is_empty() {
                // A bare name list needs a name; only the headed form of the
                // previous release's zero-file overwrite has an empty body.
                return Err(invalid());
            }
            (0, None, text)
        };
        let mut names = Vec::new();
        // The previous release wrote the names joined by newlines, so a
        // zero-file overwrite has an empty body.
        for name in body.split('\n').filter(|_| !body.is_empty()) {
            if name.is_empty() || name.contains('\r') {
                return Err(invalid());
            }
            names.push(name.to_owned());
        }
        Ok(Self {
            seq,
            written,
            names,
            replaced: None,
        })
    }

    fn render(&self, run: Option<&str>, template: &str) -> Result<String, FaucetError> {
        let manifest = CommitManifest {
            run: run.unwrap_or("").to_owned(),
            template: template.to_owned(),
            seq: self.seq,
            written: self.written.unwrap_or(0),
            count: self.names.len(),
            names: self.names.clone(),
            replaced: self.replaced.clone(),
        };
        let body = serde_json::to_string(&manifest)
            .map_err(|_| overwrite_metadata("could not encode commit marker"))?;
        let header = if self.replaced.is_some() {
            MANIFEST_HEADER_V2
        } else {
            MANIFEST_HEADER
        };
        Ok(format!("{header}\n{body}\n"))
    }

    fn owner_alive(&self, now: u64) -> bool {
        self.written
            .is_some_and(|w| w != 0 && now.saturating_sub(w) < COMMIT_LEASE.as_secs())
    }
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// What the next write needs of the published file.
enum Existing {
    Unneeded,
    Kept(PathBuf),
    Fetch {
        area: Area,
        name: String,
        label: String,
        to: PathBuf,
    },
}

impl Existing {
    fn of(f: &OpenFile) -> Self {
        if !f.needs_existing() {
            return Self::Unneeded;
        }
        match &f.prev {
            Some(prev) if prev.exists() => Self::Kept(prev.clone()),
            _ => Self::Fetch {
                area: f.area,
                name: f.name.clone(),
                label: f.label.clone(),
                to: f.fetch_path(),
            },
        }
    }
}

impl Drop for FileWriter {
    fn drop(&mut self) {
        if let Some(mut f) = self.state.get_mut().current.take() {
            if let Some(s) = f.stream.take()
                && let Ok(h) = tokio::runtime::Handle::try_current()
            {
                h.spawn(s.abort());
            }
            f.discard();
        }
    }
}

/// Run `fut` within `g`'s hold (see [`LockGuard::fenced`]); without a lock,
/// as is.
async fn fenced<T>(
    g: Option<&LockGuard>,
    fut: impl std::future::Future<Output = Result<T, FaucetError>>,
) -> Result<T, FaucetError> {
    match g {
        Some(g) => g.fenced(fut).await,
        None => fut.await,
    }
}

/// [`LockGuard::verify`] before a destructive phase; nothing without a lock.
async fn execution_scope<T>(
    owner: Option<&ExecutionFence>,
    work: impl Future<Output = Result<T, FaucetError>>,
) -> Result<T, FaucetError> {
    match owner {
        Some(owner) => owner.scope(work).await,
        None => work.await,
    }
}

async fn verify(g: Option<&LockGuard>) -> Result<(), FaucetError> {
    match g {
        Some(g) => g.verify().await,
        None => Ok(()),
    }
}

/// Where a [`FileWriter::publish_rebased`] file is and goes.
struct Rebase {
    area: Area,
    name: String,
    tmp: PathBuf,
    label: String,
    old: PathBuf,
}

async fn validate_compressed_append(
    path: &Path,
    label: &str,
    codec: Compression,
) -> Result<(), FaucetError> {
    use tokio::io::{AsyncBufReadExt as _, BufReader};

    let invalid = |reason: &dyn std::fmt::Display| {
        FaucetError::Sink(format!(
            "file sink: cannot append to '{label}': invalid {codec:?} stream: {reason}"
        ))
    };
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| super::layout::io_err("opening", path, e))?;
    let mut raw = BufReader::with_capacity(faucet_core::file_format::READ_BUFFER_BYTES, file);
    if raw.fill_buf().await.map_err(|e| invalid(&e))?.is_empty() {
        return Err(invalid(&"no compressed member or frame"));
    }
    let mut decoded = faucet_core::compression::wrap_async_reader(raw, codec);
    let mut last = None;
    loop {
        let bytes = decoded.fill_buf().await.map_err(|e| invalid(&e))?;
        let Some(&byte) = bytes.last() else {
            break;
        };
        last = Some(byte);
        let len = bytes.len();
        decoded.consume(len);
        tokio::task::consume_budget().await;
    }
    if last.is_some_and(|byte| byte != b'\n') {
        return Err(FaucetError::Sink(format!(
            "file sink: cannot append to '{label}': the decoded stream has no final newline"
        )));
    }
    Ok(())
}

/// The `wall=` second a claim was written.
fn claim_wall(body: &str) -> Option<u64> {
    body.split_whitespace()
        .find_map(|f| f.strip_prefix("wall="))
        .and_then(|w| w.parse().ok())
}

struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn estimate(v: &Value) -> usize {
    json_len(v) + 1
}

/// The exact length of `v` as serde_json writes it, computed by walking the
/// value: no allocation and no second serializer pass. Only a float leaf is
/// measured by the real serializer (its shortest round-trip text has no
/// closed-form length), so the result equals `serde_json::to_vec(v).len()`.
fn json_len(v: &Value) -> usize {
    match v {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i64_len(i)
            } else if let Some(u) = n.as_u64() {
                digits(u)
            } else {
                let mut count = ByteCount(0);
                serde_json::to_writer(&mut count, n).map_or(0, |()| count.0)
            }
        }
        Value::String(s) => str_len(s),
        Value::Array(a) => 2 + a.iter().map(json_len).sum::<usize>() + a.len().saturating_sub(1),
        Value::Object(m) => {
            2 + m
                .iter()
                .map(|(k, v)| str_len(k) + 1 + json_len(v))
                .sum::<usize>()
                + m.len().saturating_sub(1)
        }
    }
}

fn digits(mut n: u64) -> usize {
    let mut d = 1;
    while n >= 10 {
        n /= 10;
        d += 1;
    }
    d
}

fn i64_len(i: i64) -> usize {
    digits(i.unsigned_abs()) + usize::from(i < 0)
}

/// A JSON string with its quotes, escaped as serde_json writes it.
fn str_len(s: &str) -> usize {
    2 + s
        .chars()
        .map(|c| match c {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
            c if (c as u32) < 0x20 => 6,
            c => c.len_utf8(),
        })
        .sum::<usize>()
}

#[cfg(test)]
#[path = "writer_tests.rs"]
mod tests;
