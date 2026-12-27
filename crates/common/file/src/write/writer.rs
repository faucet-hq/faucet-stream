//! [`WriteSettings`] and [`FileWriter`]: the part of a file sink that does not
//! depend on where files are stored.

use super::backend::{Area, SideCreate, StorageBackend};
use super::encode::{Closed, Ctx, Failure, OpenFile, remove_fetched};
use super::layout::{NameTemplate, OLD_ROLE, tmp_path};
use super::lock::{Acquired, LockGuard, Purpose};
use super::options::{FileWriteMode, IfExists, JsonLinesOptions, ParquetCodec, ParquetOptions};
use faucet_core::{Compression, FaucetError, FileFormat, FormatOptions};
use futures::stream::{self, StreamExt};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The marker file that says an overwrite run's swap area exists.
pub const SWAP_MARKER: &str = ".faucet-swap";
/// The marker file that says an overwrite run started moving its files into
/// place. It lists them, one name per line, so an interrupted move can be
/// finished.
pub const COMMIT_MARKER: &str = ".faucet-commit";
/// The first line of a [`COMMIT_MARKER`]: `#faucet-commit <seq> <written>`,
/// the commit's sequence (ordering commits of one output) and the Unix
/// second the marker was written (its owner's lease). A marker an earlier
/// release wrote has no such line.
const COMMIT_HEADER: &str = "#faucet-commit ";
/// How long after its commit marker was written another run may take over a
/// commit that has not finished: until then its owner counts as alive. An
/// owner still moving files after a takeover finishes without error, since
/// every move tolerates a file already moved.
pub const COMMIT_LEASE: std::time::Duration = std::time::Duration::from_secs(60 * 60);
/// Files moved or deleted at once when an overwrite run's files are moved
/// into place.
const SWAP_CONCURRENCY: usize = 8;
/// The side-file name prefix of a part claim: `claim-<file name>`.
const CLAIM_PREFIX: &str = "claim-";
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

#[derive(Default)]
struct State {
    current: Option<OpenFile>,
    next_part: u64,
    /// Write calls so far; each record carries the call that wrote it.
    call: u64,
    /// Why the writer can no longer be used.
    poisoned: Option<String>,
    /// Whether a publish not yet settled carries data a caller was already
    /// told was written.
    pending_at_risk: bool,
    /// The output lock an append that cannot add to the stored object per
    /// flush holds until the writer is done.
    append_hold: Option<LockGuard>,
}

impl State {
    fn check(&self) -> Result<(), FaucetError> {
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

    /// At a tokened begin: drop the untokened swap area (an earlier
    /// release's, or a run's without a token) and every tokened one another
    /// run abandoned ([`faucet_core::idempotency::overwrite_run_abandoned`]).
    /// A live run's area and this run's own are never touched. A move such an
    /// area recorded was finished first by
    /// [`finish_other_runs_moves`](Self::finish_other_runs_moves).
    async fn sweep_swap_areas(&self) -> Result<(), FaucetError> {
        let Some(own) = self.overwrite_run.get() else {
            return Ok(());
        };
        self.backend.drop_swap_run(None).await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        for token in self.backend.swap_runs().await? {
            if faucet_core::idempotency::overwrite_run_abandoned(&token, Some(own), now) {
                tracing::warn!(run = %token, "file sink: dropping an overwrite swap area an earlier run abandoned");
                self.backend.drop_swap_run(Some(&token)).await?;
            }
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
            self.claim_name(area, &name).await?;
        }
        let rebase = self.rebases();
        if append && !self.template.numbered() && !rebase && st.append_hold.is_none() {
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
            if let Err(e) = self
                .backend
                .delete_side_file(&format!("{CLAIM_PREFIX}{name}"))
                .await
            {
                tracing::warn!(error = %e, "file sink: could not drop the claim of a refused file; a later run prunes it");
            }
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
        let mut file = opened?;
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
            match self
                .backend
                .create_side_file(&format!("{CLAIM_PREFIX}{name}"), &Self::claim_body())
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

    /// `if_exists: error`: claim `name`, so of two runs that both find it
    /// absent only one writes it. A claim older than [`COMMIT_LEASE`] whose
    /// file never landed was left by a run that is gone, and is taken over.
    async fn claim_name(&self, area: Area, name: &str) -> Result<(), FaucetError> {
        let claim = format!("{CLAIM_PREFIX}{name}");
        if self
            .backend
            .create_side_file(&claim, &Self::claim_body())
            .await?
            != SideCreate::Exists
        {
            return Ok(());
        }
        let stale = self
            .backend
            .read_side_file(&claim)
            .await?
            .and_then(|b| claim_wall(&b))
            .is_none_or(|w| unix_secs().saturating_sub(w) >= COMMIT_LEASE.as_secs());
        if stale && !self.backend.exists(area, name).await? {
            return self
                .backend
                .write_side_file(&claim, &Self::claim_body())
                .await;
        }
        Err(FaucetError::Sink(format!(
            "file sink: '{}' is being written by another run and `if_exists` is `error`",
            self.backend.describe(area, name)
        )))
    }

    /// Delete the part claims whose files landed, and those older than
    /// [`CLAIM_MAX_AGE`] (left by runs that crashed). Best effort.
    async fn prune_claims(&self) -> Result<(), FaucetError> {
        let claims = self.backend.list_side_files(CLAIM_PREFIX).await?;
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
            let name = claim.strip_prefix(CLAIM_PREFIX).unwrap_or_default();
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
        let wait = self.lock_timings().wait_max;
        let guard = match self.lock(Purpose::Append, wait).await? {
            Acquired::Held(g) => Some(g),
            Acquired::Unsupported => None,
            Acquired::Busy => {
                return Err(self.busy_error(wait, "nothing of this flush was published"));
            }
        };
        let target = Rebase {
            area: f.area,
            name: f.name.clone(),
            tmp: f.tmp.clone(),
            label: f.label.clone(),
            old: f.fetch_path(),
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
                    super::encode::refuse_encrypted(&dest, &label, plain)?;
                    super::encode::prepare_plain_append(&dest, &label, format, pretty)?;
                    super::encode::append_published(&tmp, &dest, &label)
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
        let cur = st.current.as_mut().expect("a file is open");
        let ctx = self.ctx();
        let result = blocking(|| op(cur, &ctx, existing.as_deref()));
        if let Some(p) = &existing {
            remove_fetched(p);
        }
        match result {
            Ok(()) => cur.has_accepted_rows = true,
            Err(Failure::Clean(e)) => return Err(e),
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
            Closed::Nothing => {}
            Closed::File if f.rebase => self.publish_rebased(f).await?,
            Closed::File => match f.delta.clone() {
                Some(dest) => {
                    let (tmp, label) = (f.tmp.clone(), f.label.clone());
                    blocking(|| super::encode::append_published(&tmp, &dest, &label))?;
                }
                None => {
                    if keep {
                        f.keep_copy();
                    }
                    self.backend.publish(&f.tmp, f.area, &f.name).await?;
                    if ctx.appends_in_place() {
                        f.delta = self.backend.local_path(f.area, &f.name);
                    }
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
            if f.at_risk(call) {
                st.poison(&f.label, &e);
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
        if let Some(mut f) = st.current.take() {
            let at_risk = f.at_risk(call);
            match self.publish_file(&mut f, false).await {
                Ok(()) => {
                    st.pending_at_risk |= at_risk;
                    f.discard();
                }
                Err(e) => {
                    // The error may be an earlier file's background upload,
                    // reaped here; its records were already reported written.
                    if st.pending_at_risk {
                        st.poison("an earlier upload", &e);
                    }
                    st.current = Some(f);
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
        let mut guard = self.state.lock().await;
        let st = &mut *guard;
        st.check()?;
        st.call += 1;
        let call = st.call;
        let track_bytes = self.settings.max_bytes_per_file.is_some();
        let mut i = 0;
        while i < rows.len() {
            if st.current.is_none() {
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
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(0);
        }
        let per_row = batch.get_array_memory_size().div_ceil(rows);
        let mut guard = self.state.lock().await;
        let st = &mut *guard;
        st.check()?;
        st.call += 1;
        let call = st.call;
        let mut offset = 0;
        while offset < rows {
            if st.current.is_none() {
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
        let at_risk = std::mem::take(&mut st.pending_at_risk);
        if let Err(e) = self.backend.settle().await {
            if at_risk {
                st.poison("an upload", &e);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Publish the open file so it holds everything written so far, and wait
    /// until every file closed earlier has landed too. A failure poisons the
    /// writer: everything unpublished was already reported as written.
    pub async fn flush(&self) -> Result<(), FaucetError> {
        let mut guard = self.state.lock().await;
        let st = &mut *guard;
        st.check()?;
        let call = st.call + 1;
        if self.settings.object_per_flush && self.template.numbered() {
            if st.current.as_ref().is_some_and(|f| f.has_accepted_rows) {
                self.roll(st, call).await?;
            }
        } else if let Some(mut f) = st.current.take() {
            let keep = self.backend.local_path(f.area, &f.name).is_none();
            let published = self.publish_file(&mut f, keep).await;
            st.current = Some(f);
            if let Err(e) = published {
                if st.pending_at_risk {
                    st.poison("an earlier upload", &e);
                }
                return Err(self.lose(st, call, e).await);
            }
        }
        st.pending_at_risk = false;
        if let Err(e) = self.backend.settle().await {
            st.poison("an upload", &e);
            return Err(e);
        }
        Ok(())
    }

    /// End of a successful run: with `if_exists: replace`, delete this
    /// template's files the run did not write (parts left by a longer
    /// earlier run). Skipped when the template's names are unique to the run.
    pub async fn complete(&self) -> Result<(), FaucetError> {
        let hold = self.state.lock().await.append_hold.take();
        if let Some(g) = hold {
            g.release().await;
        }
        if self.settings.if_exists != IfExists::Replace {
            self.backend.settle().await?;
            if let Err(e) = self.prune_claims().await {
                tracing::warn!(error = %e, "file sink: could not prune part claims; they are pruned by a later run");
            }
            return Ok(());
        }
        if self.overwriting() || !self.settings.prune_stale {
            return Ok(());
        }
        let st = self.state.lock().await;
        let has_current_output = st.current.as_ref().is_some_and(|f| f.has_accepted_rows);
        let first_unwritten = match (st.next_part, has_current_output) {
            (0, _) => 1,
            (n, true) => n + 1,
            (n, false) => n,
        };
        drop(st);
        self.backend.settle().await?;
        let stale: Vec<String> = self
            .existing(Area::Destination)
            .await?
            .into_iter()
            .filter(|(n, _)| *n >= first_unwritten)
            .map(|(_, name)| name)
            .collect();
        self.delete_all(Area::Destination, stale).await
    }

    /// `write_mode: overwrite`: finish an interrupted move of an earlier run,
    /// then start with an empty swap area.
    pub async fn begin_overwrite(&self) -> Result<(), FaucetError> {
        self.backend.prepare(Area::Destination).await?;
        if self.needs_recovery().await? {
            let wait = self.lock_timings().wait_max;
            let guard = match self.lock(Purpose::Commit, wait).await? {
                Acquired::Held(g) => Some(g),
                Acquired::Unsupported => None,
                Acquired::Busy => {
                    return Err(self.busy_error(wait, "this overwrite run did not start"));
                }
            };
            let recovered = self.recover(guard.as_ref()).await;
            if let Some(g) = guard {
                g.release().await;
            }
            recovered?;
        }
        self.clear_swap().await?;
        self.sweep_swap_areas().await?;
        self.backend.prepare(Area::Swap).await?;
        self.put_marker(SWAP_MARKER, "").await
    }

    /// `write_mode: overwrite`: move every file in the swap area into place,
    /// delete this template's files the run did not write, and drop the swap
    /// area. The files to move are recorded first, so a move that stops
    /// half-way is finished by the next commit, abort or run — unless a later
    /// commit of the same output finished first, which the commit ledger
    /// records.
    pub async fn commit_overwrite(&self) -> Result<(), FaucetError> {
        self.backend.settle().await?;
        let wait = self.lock_timings().wait_max;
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

    /// Whether a begin or abort has a commit to finish or drop: this run's
    /// own, or one whose owner is gone. A live commit is left alone, so a
    /// begin does not wait behind it.
    async fn needs_recovery(&self) -> Result<bool, FaucetError> {
        if self.backend.exists(Area::Swap, COMMIT_MARKER).await? {
            return Ok(true);
        }
        let Some(own) = self.overwrite_run.get() else {
            return Ok(false);
        };
        let mut runs: Vec<Option<String>> = vec![None];
        runs.extend(
            self.backend
                .swap_runs()
                .await?
                .into_iter()
                .filter(|t| t != own)
                .map(Some),
        );
        let now = unix_secs();
        for run in runs {
            if let Some(text) = self
                .backend
                .read_swap_run_marker(run.as_deref(), COMMIT_MARKER)
                .await?
                && !CommitMarker::parse(&text).owner_alive(now)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Under the output lock: finish this run's interrupted move, then the
    /// commits other runs left. Every read is made after the lock is taken.
    async fn recover(&self, g: Option<&LockGuard>) -> Result<OwnMove, FaucetError> {
        let own = self.finish_interrupted_move(g).await?;
        self.finish_other_runs_moves(g).await?;
        Ok(own)
    }

    async fn commit_locked(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        match self.finish_interrupted_move(g).await? {
            OwnMove::None => {}
            OwnMove::Finished => return Ok(()),
            OwnMove::Superseded => {
                return Err(FaucetError::Sink(format!(
                    "file sink: this run's earlier commit into '{}' stopped half-way and a later \
                     overwrite of the same output finished since, so this run's files were \
                     discarded; the destination holds the later run's output",
                    self.backend.describe(Area::Destination, "")
                )));
            }
        }
        if !self.backend.exists(Area::Swap, SWAP_MARKER).await? {
            return Err(FaucetError::Sink(format!(
                "file sink: overwrite swap area '{}' is missing, so there is nothing to move \
                 into place; the destination is unchanged",
                self.backend.describe(Area::Swap, "")
            )));
        }
        let names: Vec<String> = self
            .existing(Area::Swap)
            .await?
            .into_iter()
            .map(|(_, n)| n)
            .collect();
        let seq = self.next_commit_seq().await?;
        let marker = CommitMarker {
            seq,
            written: Some(unix_secs()),
            names,
        };
        self.put_marker(COMMIT_MARKER, &marker.render()).await?;
        let result = self
            .move_into_place(marker.seq, marker.names.clone(), g)
            .await;
        if result.is_err() {
            self.release_marker(marker).await;
        }
        result
    }

    /// After this run's move into place failed: rewrite its commit marker
    /// without an owner, so the next run finishes the move at once instead
    /// of waiting out [`COMMIT_LEASE`]. Best effort: a failed rewrite only
    /// leaves the lease to expire.
    async fn release_marker(&self, mut marker: CommitMarker) {
        marker.written = Some(0);
        if let Err(e) = self.put_marker(COMMIT_MARKER, &marker.render()).await {
            tracing::warn!(error = %e, "file sink: could not release the overwrite commit marker");
        }
    }

    /// `write_mode: overwrite`: discard the open file and the swap area. A
    /// move into place that already started is finished instead, so the
    /// destination is never left half old, half new.
    pub async fn abort_overwrite(&self) -> Result<(), FaucetError> {
        self.discard().await;
        self.backend.cancel().await;
        if self.needs_recovery().await? {
            let guard = match self
                .lock(Purpose::Commit, self.lock_timings().abort_wait)
                .await?
            {
                Acquired::Held(g) => Some(g),
                Acquired::Unsupported => None,
                Acquired::Busy => {
                    tracing::info!(
                        output = %self.lock_label(),
                        "file sink: another run is committing this output; leaving the \
                         recovery of interrupted commits to the next run"
                    );
                    if self.backend.exists(Area::Swap, COMMIT_MARKER).await? {
                        return Ok(());
                    }
                    return self.clear_swap().await;
                }
            };
            let recovered = self.recover(guard.as_ref()).await;
            if let Some(g) = guard {
                g.release().await;
            }
            if recovered? != OwnMove::None {
                return Ok(());
            }
        }
        self.clear_swap().await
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
        if let Some(mut f) = st.current.take() {
            if let Some(s) = f.stream.take() {
                s.abort().await;
            }
            f.discard();
        }
        if let Some(g) = st.append_hold.take() {
            g.release().await;
        }
    }

    async fn put_marker(&self, name: &str, body: &str) -> Result<(), FaucetError> {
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

    /// The sequence of the last overwrite commit of this output that
    /// finished, from the commit ledger; `None` when none is recorded.
    async fn last_commit_seq(&self) -> Result<Option<u128>, FaucetError> {
        Ok(self
            .backend
            .read_commit_record()
            .await?
            .and_then(|t| t.trim().parse::<u128>().ok()))
    }

    /// Record that the commit with sequence `seq` finished, unless the ledger
    /// already holds a later one.
    async fn record_commit(&self, seq: u128, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        verify(g).await?;
        fenced(g, self.write_ledger(seq)).await
    }

    async fn write_ledger(&self, seq: u128) -> Result<(), FaucetError> {
        if self
            .last_commit_seq()
            .await?
            .is_some_and(|last| last >= seq)
        {
            return Ok(());
        }
        self.backend.write_commit_record(&seq.to_string()).await
    }

    /// The sequences of the commit markers other runs' swap areas hold (the
    /// untokened area's included).
    async fn other_commit_seqs(&self) -> Result<Vec<u128>, FaucetError> {
        let own = self.overwrite_run.get();
        let mut runs: Vec<Option<String>> = Vec::new();
        if own.is_some() {
            runs.push(None);
        }
        runs.extend(
            self.backend
                .swap_runs()
                .await?
                .into_iter()
                .filter(|t| Some(t) != own)
                .map(Some),
        );
        let mut seqs = Vec::new();
        for run in runs {
            if let Some(text) = self
                .backend
                .read_swap_run_marker(run.as_deref(), COMMIT_MARKER)
                .await?
            {
                seqs.push(CommitMarker::parse(&text).seq);
            }
        }
        Ok(seqs)
    }

    /// A sequence for a commit starting now: later than the last finished
    /// commit and than every commit marker another run left, and otherwise
    /// the wall clock in nanoseconds. So a commit that starts after another
    /// one stopped half-way always orders after it, whatever the clocks.
    async fn next_commit_seq(&self) -> Result<u128, FaucetError> {
        let floor = self
            .other_commit_seqs()
            .await?
            .into_iter()
            .chain(self.last_commit_seq().await?)
            .max()
            .unwrap_or(0);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        Ok(now.max(floor.saturating_add(1)))
    }

    /// At a tokened begin or abort: settle the commits other runs recorded
    /// ([`COMMIT_MARKER`] in their swap areas, or in the untokened area an
    /// earlier release used) and never finished. Only a commit whose owner is
    /// gone — its marker older than [`COMMIT_LEASE`], or one an earlier
    /// release wrote — is touched. Of those, the newest is finished when no
    /// later commit has finished since (the commit ledger) and no live commit
    /// is newer; every other one is dropped without moving its files, so the
    /// destination never goes back to an older run's output. A crashed
    /// commit would otherwise leave the destination part old, part new until
    /// the next successful overwrite, since every run stages in an area of
    /// its own.
    async fn finish_other_runs_moves(&self, g: Option<&LockGuard>) -> Result<(), FaucetError> {
        let Some(own) = self.overwrite_run.get() else {
            return Ok(());
        };
        let mut runs: Vec<Option<String>> = vec![None];
        runs.extend(
            self.backend
                .swap_runs()
                .await?
                .into_iter()
                .filter(|t| t != own)
                .map(Some),
        );
        let now = unix_secs();
        let mut gone: Vec<(Option<String>, CommitMarker)> = Vec::new();
        let mut newest_live: Option<u128> = None;
        for run in runs {
            let Some(text) = self
                .backend
                .read_swap_run_marker(run.as_deref(), COMMIT_MARKER)
                .await?
            else {
                continue;
            };
            let marker = CommitMarker::parse(&text);
            if marker.owner_alive(now) {
                newest_live = newest_live.max(Some(marker.seq));
            } else {
                gone.push((run, marker));
            }
        }
        gone.sort_by_key(|g| std::cmp::Reverse(g.1.seq));
        let last = self.last_commit_seq().await?;
        for (i, (run, marker)) in gone.into_iter().enumerate() {
            let run = run.as_deref();
            let newest = i == 0
                && last.is_none_or(|l| marker.seq > l)
                && newest_live.is_none_or(|l| marker.seq > l);
            if newest {
                tracing::warn!(
                    run = run.unwrap_or("untokened"),
                    files = marker.names.len(),
                    "file sink: finishing another overwrite run's move into place that stopped half-way"
                );
                let staged: std::collections::HashSet<String> =
                    self.backend.list_swap_run(run).await?.into_iter().collect();
                let to_move: Vec<String> = marker
                    .names
                    .iter()
                    .filter(|n| staged.contains(n.as_str()))
                    .cloned()
                    .collect();
                verify(g).await?;
                let moves = stream::iter(to_move)
                    .map(|name| async move {
                        fenced(g, self.backend.promote_from_swap_run(run, &name)).await
                    })
                    .buffer_unordered(SWAP_CONCURRENCY)
                    .collect::<Vec<_>>()
                    .await;
                moves.into_iter().collect::<Result<Vec<()>, _>>()?;
                verify(g).await?;
                fenced(g, self.delete_unlisted(&marker.names)).await?;
                self.record_commit(marker.seq, g).await?;
            } else {
                tracing::warn!(
                    run = run.unwrap_or("untokened"),
                    files = marker.names.len(),
                    "file sink: dropping another overwrite run's move into place that stopped \
                     half-way, since a later commit of this output replaced it"
                );
            }
            fenced(g, self.backend.drop_swap_run(run)).await?;
        }
        Ok(())
    }

    /// Finish the move this run's commit started, when its marker is there:
    /// [`OwnMove::Superseded`] (and the area dropped) when a later commit of
    /// the output has finished since.
    async fn finish_interrupted_move(&self, g: Option<&LockGuard>) -> Result<OwnMove, FaucetError> {
        if !self.backend.exists(Area::Swap, COMMIT_MARKER).await? {
            return Ok(OwnMove::None);
        }
        let to = self.backend.scratch_path(Area::Swap, COMMIT_MARKER);
        self.backend.fetch(Area::Swap, COMMIT_MARKER, &to).await?;
        let text = std::fs::read_to_string(&to);
        let _ = std::fs::remove_file(&to);
        let text = text.map_err(|e| {
            FaucetError::Sink(format!("file sink: reading the overwrite marker: {e}"))
        })?;
        let marker = CommitMarker::parse(&text);
        if self
            .last_commit_seq()
            .await?
            .is_some_and(|last| last > marker.seq)
        {
            tracing::warn!(
                area = %self.backend.describe(Area::Swap, ""),
                "file sink: dropping this run's overwrite that stopped while moving its files into \
                 place, since a later commit of this output finished"
            );
            self.clear_swap().await?;
            self.backend.delete(Area::Swap, COMMIT_MARKER).await?;
            return Ok(OwnMove::Superseded);
        }
        tracing::warn!(
            area = %self.backend.describe(Area::Swap, ""),
            files = marker.names.len(),
            "file sink: finishing an overwrite that stopped while moving its files into place"
        );
        if let Err(e) = self
            .move_into_place(marker.seq, marker.names.clone(), g)
            .await
        {
            self.release_marker(marker).await;
            return Err(e);
        }
        Ok(OwnMove::Finished)
    }

    async fn move_into_place(
        &self,
        seq: u128,
        names: Vec<String>,
        g: Option<&LockGuard>,
    ) -> Result<(), FaucetError> {
        let staged: std::collections::HashSet<String> =
            self.backend.list(Area::Swap).await?.into_iter().collect();
        verify(g).await?;
        let to_move: Vec<String> = names
            .iter()
            .filter(|n| staged.contains(*n))
            .cloned()
            .collect();
        let moves = stream::iter(to_move)
            .map(|name| async move { fenced(g, self.promote_own(&name)).await })
            .buffer_unordered(SWAP_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        moves.into_iter().collect::<Result<Vec<()>, _>>()?;
        verify(g).await?;
        fenced(g, self.delete_unlisted(&names)).await?;
        // Only an unfinished commit another run left can be replayed over
        // this one later, so the ledger is kept once one has been seen.
        if !self.other_commit_seqs().await?.is_empty() || self.last_commit_seq().await?.is_some() {
            self.record_commit(seq, g).await?;
        }
        self.clear_swap().await?;
        self.backend.delete(Area::Swap, COMMIT_MARKER).await
    }

    /// Move `name` from this run's swap area into place. A file another run
    /// already moved (it took over this commit after [`COMMIT_LEASE`]) is
    /// not an error.
    async fn promote_own(&self, name: &str) -> Result<(), FaucetError> {
        match self.backend.promote(name).await {
            Ok(()) => Ok(()),
            Err(e) => {
                if !self.backend.exists(Area::Swap, name).await?
                    && self.backend.exists(Area::Destination, name).await?
                {
                    Ok(())
                } else {
                    Err(e)
                }
            }
        }
    }

    /// Delete this template's destination files not in `names`.
    async fn delete_unlisted(&self, names: &[String]) -> Result<(), FaucetError> {
        let kept: std::collections::HashSet<&str> = names.iter().map(String::as_str).collect();
        let stale: Vec<String> = self
            .existing(Area::Destination)
            .await?
            .into_iter()
            .map(|(_, n)| n)
            .filter(|n| !kept.contains(n.as_str()))
            .collect();
        self.delete_all(Area::Destination, stale).await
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
}

impl CommitMarker {
    fn parse(text: &str) -> Self {
        let mut lines = text.lines().peekable();
        let mut seq = 0;
        let mut written = None;
        if let Some(header) = lines.peek().and_then(|l| l.strip_prefix(COMMIT_HEADER)) {
            let mut fields = header.split_whitespace();
            seq = fields.next().and_then(|f| f.parse().ok()).unwrap_or(0);
            written = fields.next().and_then(|f| f.parse().ok());
            lines.next();
        }
        Self {
            seq,
            written,
            names: lines.filter(|l| !l.is_empty()).map(String::from).collect(),
        }
    }

    fn render(&self) -> String {
        let mut out = format!(
            "{COMMIT_HEADER}{} {}\n",
            self.seq,
            self.written.unwrap_or(0)
        );
        out.push_str(&self.names.join("\n"));
        out
    }

    /// Whether the run that wrote it may still be moving its files: written
    /// less than [`COMMIT_LEASE`] before `now`, or after it (another host's
    /// fast clock). An earlier release's marker has no owner left.
    fn owner_alive(&self, now: u64) -> bool {
        self.written
            .is_some_and(|w| w > now || now - w < COMMIT_LEASE.as_secs())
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
    let mut count = ByteCount(0);
    serde_json::to_writer(&mut count, v).map_or(0, |()| count.0) + 1
}

#[cfg(test)]
#[path = "writer_tests.rs"]
mod tests;
