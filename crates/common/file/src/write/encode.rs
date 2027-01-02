//! One output file: encoded into a local scratch file (or, for a line format
//! on a store that takes parts, into parts uploaded as it grows) and
//! published by the backend when it is closed, so a reader sees a complete
//! file or none at all.
//!
//! Everything here is synchronous: the writer calls it from a blocking
//! context and does the storage I/O (fetching an existing file, publishing,
//! uploading parts) itself, as futures.

use super::backend::{Area, PartStream};
use super::layout::{BODY_ROLE, OLD_ROLE, PREV_ROLE, SEAL_ROLE, io_err, tmp_path};
use super::options::{JsonLinesOptions, ParquetCodec, ParquetOptions};
use faucet_core::compression::{SyncCompressWriter, sync_compress_writer};
use faucet_core::{Compression, FaucetError, FileFormat, FormatOptions};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// A failed write, by what it left behind.
#[derive(Debug)]
pub(crate) enum Failure {
    /// Nothing reached the file: it is exactly as it was before the call.
    Clean(FaucetError),
    /// The file may hold part of the call's data and cannot be completed.
    Dirty(FaucetError),
}

fn dirty(e: FaucetError) -> Failure {
    Failure::Dirty(e)
}

fn clean(e: FaucetError) -> Failure {
    Failure::Clean(e)
}

/// The per-output constants every file needs.
pub(crate) struct Ctx<'a> {
    pub format: FileFormat,
    pub codec: Compression,
    pub opts: &'a FormatOptions,
    #[cfg_attr(not(feature = "file-format-parquet"), allow(dead_code))]
    pub parquet: &'a ParquetOptions,
    #[cfg_attr(not(feature = "file-format-parquet"), allow(dead_code))]
    pub parquet_codec: ParquetCodec,
    pub json_lines: &'a JsonLinesOptions,
    #[cfg(feature = "encryption")]
    pub encryption: Option<&'a faucet_core::CompiledEncryption>,
}

impl Ctx<'_> {
    /// The bytes of `records` as the line formats write them: pretty or
    /// compact JSON, and sealed per record when encryption is on — bound
    /// into the file's `seal`, or unbound when continuing a file written
    /// before whole-file integrity.
    fn line_bytes(
        &self,
        records: &[Value],
        seal: Option<&mut Seal>,
    ) -> Result<Vec<u8>, FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = self.encryption
            && self.seals_lines()
        {
            use base64::Engine as _;
            let mut seal = seal;
            let mut out = Vec::new();
            for r in records {
                let mut line = self.plain_lines(std::slice::from_ref(r))?;
                line.pop();
                match seal.as_deref_mut() {
                    Some(seal) => out.extend_from_slice(&seal.seal(enc, &line)),
                    None => {
                        out.extend_from_slice(
                            base64::engine::general_purpose::STANDARD
                                .encode(enc.encrypt(&line))
                                .as_bytes(),
                        );
                        out.push(b'\n');
                    }
                }
            }
            return Ok(out);
        }
        let _ = seal;
        self.plain_lines(records)
    }

    /// A fresh seal for a new per-line sealed file, when this output is one.
    fn new_seal(&self) -> Option<Seal> {
        #[cfg(feature = "encryption")]
        if self.encryption.is_some() && self.seals_lines() {
            return Some(Seal::new());
        }
        None
    }

    /// The header line opening a sealed file.
    fn seal_header(&self, seal: &Seal) -> Vec<u8> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = self.encryption {
            return seal.header(enc);
        }
        let _ = seal;
        Vec::new()
    }

    /// The trailer line closing a sealed file.
    fn seal_trailer(&self, seal: &Seal) -> Vec<u8> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = self.encryption {
            return seal.trailer(enc);
        }
        let _ = seal;
        Vec::new()
    }

    /// Continue a stored per-line sealed file copied to `tmp`: verify it
    /// whole, cut its trailer and return its seal. A file written before
    /// whole-file integrity continues unbound (`None`).
    fn resume_seal(&self, tmp: &Path, label: &str) -> Result<Option<Seal>, FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = self.encryption
            && self.seals_lines()
        {
            use crate::sealed_lines::{Opened, open_for_append};
            let raw = std::fs::read(tmp).map_err(|e| io_err("reading", tmp, e))?;
            return match open_for_append(&raw, enc)
                .map_err(|e| FaucetError::Sink(format!("file sink: continuing '{label}': {e}")))?
            {
                Opened::Sealed { seal, body_len, .. } => {
                    OpenOptions::new()
                        .write(true)
                        .open(tmp)
                        .and_then(|f| f.set_len(body_len as u64))
                        .map_err(|e| io_err("truncating", tmp, e))?;
                    Ok(Some(seal))
                }
                Opened::Legacy { .. } => Ok(None),
                Opened::Empty => {
                    OpenOptions::new()
                        .write(true)
                        .open(tmp)
                        .and_then(|f| f.set_len(0))
                        .map_err(|e| io_err("truncating", tmp, e))?;
                    Ok(Some(Seal::new()))
                }
            };
        }
        let _ = (tmp, label);
        Ok(None)
    }

    fn plain_lines(&self, records: &[Value]) -> Result<Vec<u8>, FaucetError> {
        if self.format != FileFormat::JsonLines || !self.json_lines.pretty {
            return faucet_core::file_format::encode(records, self.format, self.opts);
        }
        let mut out = Vec::new();
        for r in records {
            serde_json::to_writer_pretty(&mut out, r)
                .map_err(|e| FaucetError::Sink(format!("json_lines: {e}")))?;
            out.push(b'\n');
        }
        Ok(out)
    }

    /// Whether an encryption key is configured.
    pub fn encrypted(&self) -> bool {
        #[cfg(feature = "encryption")]
        return self.encryption.is_some();
        #[cfg(not(feature = "encryption"))]
        false
    }

    /// Whether encryption seals each line (uncompressed line formats: the
    /// jsonl sink's layout, which stays appendable) rather than the whole
    /// file after compression.
    pub fn seals_lines(&self) -> bool {
        matches!(self.format, FileFormat::JsonLines | FileFormat::RawText)
            && self.codec == Compression::None
    }

    /// Whether a published file can be extended by appending each flush's
    /// bytes. A compressed file is rewritten and renamed.
    pub(crate) fn appends_in_place(&self) -> bool {
        matches!(self.format, FileFormat::JsonLines | FileFormat::RawText)
            && self.codec == Compression::None
            && (!self.encrypted() || self.seals_lines())
    }

    /// Whether scratch files hold plaintext of an encrypted output, so they
    /// are created readable by the owner only.
    pub(crate) fn private(&self) -> bool {
        self.encrypted() && !self.seals_lines()
    }

    /// A stored file's bytes (as compressed) with whole-file sealing undone.
    /// Refuses a file whose sealing does not match the config, which would
    /// otherwise be mixed with differently sealed data.
    fn unseal(&self, raw: Vec<u8>, label: &str) -> Result<Vec<u8>, FaucetError> {
        #[cfg(feature = "encryption")]
        {
            let sealed = faucet_core::encryption::is_encrypted(&raw);
            match self.encryption {
                Some(enc) if sealed => {
                    return enc.decrypt(&raw).map_err(|e| {
                        FaucetError::Sink(format!("file sink: decrypting '{label}': {e}"))
                    });
                }
                Some(_) if !raw.is_empty() => return Err(mismatch(label, false)),
                None if sealed => return Err(mismatch(label, true)),
                _ => {}
            }
        }
        let _ = label;
        Ok(raw)
    }

    /// Refuse to add per-line sealed records to a file whose lines are not
    /// sealed, and plaintext records to one whose lines are.
    pub(crate) fn check_line_sealing(
        &self,
        existing: &Path,
        label: &str,
    ) -> Result<(), FaucetError> {
        #[cfg(feature = "encryption")]
        {
            let file = File::open(existing).map_err(|e| io_err("opening", existing, e))?;
            let mut first = String::new();
            std::io::BufReader::new(file)
                .read_line(&mut first)
                .map_err(|e| io_err("reading", existing, e))?;
            let first = first.trim_end();
            if first.is_empty() {
                return Ok(());
            }
            let sealed = line_is_sealed(first);
            if self.encryption.is_some() != sealed {
                return Err(mismatch(label, sealed));
            }
        }
        let _ = (existing, label);
        Ok(())
    }

    /// Refuse a stored file that is sealed whole when no `encryption` block
    /// is set. Reads only the file's first bytes.
    pub(crate) fn check_unsealed(&self, existing: &Path, label: &str) -> Result<(), FaucetError> {
        #[cfg(feature = "encryption")]
        {
            let mut head = Vec::with_capacity(64);
            File::open(existing)
                .and_then(|f| f.take(64).read_to_end(&mut head))
                .map_err(|e| io_err("reading", existing, e))?;
            if faucet_core::encryption::is_encrypted(&head) {
                return Err(mismatch(label, true));
            }
        }
        let _ = (existing, label);
        Ok(())
    }

    /// Read a stored file: `(compressed) bytes`, whole-file sealing undone.
    pub(crate) fn read_stored(&self, path: &Path, label: &str) -> Result<Vec<u8>, FaucetError> {
        let raw = std::fs::read(path).map_err(|e| io_err("reading", path, e))?;
        self.unseal(raw, label)
    }

    /// Compress a finished body in place, for an encoder that does not write
    /// through the codec.
    #[cfg_attr(not(feature = "file-format-parquet"), allow(dead_code))]
    fn compress_file(&self, path: &Path) -> Result<(), FaucetError> {
        if self.codec == Compression::None {
            return Ok(());
        }
        let packed = tmp_path(path, SEAL_ROLE);
        {
            let mut plain = File::open(path).map_err(|e| io_err("opening", path, e))?;
            let output = create_scratch(&packed, self.private())?;
            let mut writer = sync_compress_writer(BufWriter::new(output), self.codec);
            std::io::copy(&mut plain, &mut writer).map_err(|e| io_err("compressing", path, e))?;
            writer
                .finish()
                .and_then(|mut output| output.flush())
                .map_err(|e| io_err("finishing compression of", path, e))?;
        }
        rename(&packed, path)
    }

    /// Undo the file-level codec on stored bytes.
    #[cfg_attr(not(feature = "file-format-parquet"), allow(dead_code))]
    pub fn decompress(&self, bytes: Vec<u8>) -> Result<Vec<u8>, FaucetError> {
        if self.codec == Compression::None {
            return Ok(bytes);
        }
        let mut out = Vec::new();
        std::io::Read::read_to_end(
            &mut faucet_core::compression::wrap_sync_reader(
                std::io::Cursor::new(bytes),
                self.codec,
            ),
            &mut out,
        )
        .map_err(|e| FaucetError::Sink(format!("file sink: decompressing: {e}")))?;
        Ok(out)
    }

    /// Seal a finished whole-file body. The sealed copy is written to a new
    /// file with the default permissions and renamed over the plaintext one.
    fn seal_file(&self, path: &Path) -> Result<(), FaucetError> {
        #[cfg(feature = "encryption")]
        if let Some(enc) = self.encryption
            && !self.seals_lines()
        {
            let plain = std::fs::read(path).map_err(|e| io_err("reading", path, e))?;
            let sealed = tmp_path(path, SEAL_ROLE);
            write_new(&sealed, &enc.encrypt(&plain), false)?;
            rename(&sealed, path)?;
        }
        let _ = path;
        Ok(())
    }
}

/// Refuse a stored file that holds encrypted data (sealed whole, or sealed
/// line by line when `lines`), for a writer adding plaintext lines to it.
/// Reads only the file's first line.
pub(crate) fn refuse_encrypted(stored: &Path, label: &str, lines: bool) -> Result<(), FaucetError> {
    #[cfg(feature = "encryption")]
    {
        let file = File::open(stored).map_err(|e| io_err("opening", stored, e))?;
        let mut first = Vec::new();
        std::io::BufReader::new(file.take(64 * 1024))
            .read_until(b'\n', &mut first)
            .map_err(|e| io_err("reading", stored, e))?;
        if faucet_core::encryption::is_encrypted(&first[..first.len().min(64)]) {
            return Err(mismatch(label, true));
        }
        if lines && line_is_sealed(String::from_utf8_lossy(&first).trim_end()) {
            return Err(mismatch(label, true));
        }
    }
    let _ = (stored, label, lines);
    Ok(())
}

#[cfg(feature = "encryption")]
fn line_is_sealed(line: &str) -> bool {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode(line)
        .is_ok_and(|b| faucet_core::encryption::is_encrypted(&b))
}

#[cfg(feature = "encryption")]
fn mismatch(label: &str, stored_sealed: bool) -> FaucetError {
    let (is, set) = if stored_sealed {
        ("encrypted", "not set")
    } else {
        ("not encrypted", "set")
    };
    FaucetError::Sink(format!(
        "file sink: '{label}' is {is} but `encryption` is {set}, so appending to it would mix \
         sealed and plaintext data — write to a new file, or match the `encryption` block to \
         the existing file"
    ))
}

/// Create (truncating) a scratch file, readable by the owner only when
/// `private`.
pub(crate) fn create_scratch(path: &Path, private: bool) -> Result<File, FaucetError> {
    open_scratch(path, private, false)
}

fn open_scratch(path: &Path, private: bool, append: bool) -> Result<File, FaucetError> {
    let mut o = OpenOptions::new();
    o.create(true).write(true).append(append).truncate(!append);
    #[cfg(unix)]
    if private {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    o.open(path).map_err(|e| io_err("creating", path, e))
}

/// Write `bytes` to a new file at `path`.
fn write_new(path: &Path, bytes: &[u8], private: bool) -> Result<(), FaucetError> {
    create_scratch(path, private)?
        .write_all(bytes)
        .map_err(|e| io_err("writing", path, e))
}

fn rename(from: &Path, to: &Path) -> Result<(), FaucetError> {
    std::fs::rename(from, to).map_err(|e| io_err("renaming", from, e))
}

/// Parts of a streamed file waiting to be uploaded.
pub(crate) type Parts = Arc<Mutex<Vec<Vec<u8>>>>;

/// Where a line file's bytes go: a scratch file, or parts of `size` bytes.
enum LineOut {
    File(File),
    Spool {
        size: usize,
        buf: Vec<u8>,
        parts: Parts,
    },
}

impl LineOut {
    /// Hand the last, possibly short, part over.
    fn close(self) {
        if let Self::Spool { buf, parts, .. } = self
            && !buf.is_empty()
        {
            parts.lock().unwrap_or_else(|p| p.into_inner()).push(buf);
        }
    }
}

impl Write for LineOut {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::File(f) => f.write(data),
            Self::Spool { size, buf, parts } => {
                let mut rest = data;
                while !rest.is_empty() {
                    if buf.capacity() < *size {
                        buf.reserve_exact(*size - buf.len());
                    }
                    let take = (*size - buf.len()).min(rest.len());
                    buf.extend_from_slice(&rest[..take]);
                    rest = &rest[take..];
                    if buf.len() == *size {
                        let full = std::mem::replace(buf, Vec::with_capacity(*size));
                        parts.lock().unwrap_or_else(|p| p.into_inner()).push(full);
                    }
                }
                Ok(data.len())
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::File(f) => f.flush(),
            Self::Spool { .. } => Ok(()),
        }
    }
}

type LineWriter = SyncCompressWriter<BufWriter<LineOut>>;

/// The integrity state of a per-line sealed file being written.
#[cfg(feature = "encryption")]
type Seal = crate::sealed_lines::LineSeal;
#[cfg(not(feature = "encryption"))]
type Seal = ();

/// Records one whole-document file may hold before a warning names the
/// memory it costs.
pub(crate) const WHOLE_DOCUMENT_WARN_RECORDS: usize = 1_000_000;

fn reaches_document_warning(before: usize, after: usize) -> bool {
    before < WHOLE_DOCUMENT_WARN_RECORDS && after >= WHOLE_DOCUMENT_WARN_RECORDS
}

/// Format-specific state.
enum Enc {
    /// JSON Lines and raw text: encoded bytes streamed through the codec.
    /// `None` once closed — the data then lives in the published file.
    Lines(Option<Box<LineWriter>>),
    /// CSV: rows in an uncompressed body file; the header is prepended when
    /// the file is closed, so a later record can still add a column.
    #[cfg(feature = "file-format-csv")]
    Csv(Box<CsvState>),
    /// CSV of an encrypted output after it was published: the plaintext body
    /// is gone, and the next write reopens the sealed file. Keeps the column
    /// order, which a file without a header row cannot tell.
    #[cfg(feature = "file-format-csv")]
    CsvSealed(Vec<String>),
    /// Whole-document formats (JSON array, XML, Excel, Avro): the file's
    /// records, encoded together each time the file is closed.
    Doc(Vec<Value>),
    /// Parquet row groups streamed to the scratch file.
    #[cfg(feature = "file-format-parquet")]
    Parquet(Box<super::parquet::ParquetState>),
}

/// What closing a file left to publish.
pub(crate) enum Closed {
    /// Nothing changed since it was last published.
    Nothing,
    /// The finished file at the scratch path.
    File,
    /// The parts of a streamed file not yet uploaded.
    Parts(Vec<Vec<u8>>),
}

/// One output file in progress.
pub(crate) struct OpenFile {
    /// The file's name in `area`.
    pub name: String,
    pub area: Area,
    /// Where the file lives, for messages.
    pub label: String,
    pub tmp: PathBuf,
    /// Records in the file, including any carried over from an existing file.
    pub records: usize,
    pub has_accepted_rows: bool,
    /// Estimated size: the records' JSON length, before compression.
    pub bytes: usize,
    enc: Enc,
    /// Whether the published file holds everything written so far.
    pub published: bool,
    /// A local copy of the last published version, to continue from.
    pub prev: Option<PathBuf>,
    /// The writer call that opened the file.
    pub first_call: u64,
    /// Whether the file holds data from before it was opened in this call:
    /// carried over from an existing file, or published earlier in the run.
    pub continued: bool,
    /// Parts of a streamed file, filled as it is encoded.
    parts: Option<Parts>,
    /// The upload a streamed file's parts go to, once the first part is full.
    pub stream: Option<Box<dyn PartStream>>,
    /// Whole-file integrity of a per-line sealed file while it is open.
    seal: Option<Seal>,
    /// The published local file this one is extended in place: after its
    /// first publish an appendable line file gets only each flush's new
    /// lines appended, instead of a copy of the whole file renamed over it.
    pub delta: Option<PublishedFile>,
    /// Whether rewriting the whole file to continue it was warned about.
    pub rewrite_warned: bool,
    /// Whether the scratch file holds only what this writer has not yet
    /// published, which each publish adds to the stored object under the
    /// output lock (an append to one shared line file).
    pub rebase: bool,
}

impl OpenFile {
    /// Start `name` in `area`, carrying over the stored file at `existing`
    /// (a local copy) when given. With `part_size`, a line format is
    /// encoded into parts instead of a scratch file.
    pub fn create(
        ctx: &Ctx<'_>,
        area: Area,
        name: String,
        label: String,
        tmp: PathBuf,
        existing: Option<&Path>,
        part_size: Option<usize>,
    ) -> Result<Self, FaucetError> {
        let mut file = Self {
            enc: Enc::Doc(Vec::new()),
            name,
            area,
            label,
            tmp,
            records: 0,
            has_accepted_rows: false,
            bytes: 0,
            published: false,
            prev: None,
            first_call: 0,
            continued: existing.is_some(),
            parts: None,
            stream: None,
            seal: None,
            delta: None,
            rewrite_warned: false,
            rebase: false,
        };
        file.enc = match ctx.format {
            FileFormat::JsonLines | FileFormat::RawText => {
                let spool = match (existing, part_size) {
                    (None, Some(size)) => {
                        let parts = Parts::default();
                        file.parts = Some(parts.clone());
                        Some((size, parts))
                    }
                    _ => None,
                };
                let (w, seal) = open_lines(ctx, &file.label, &file.tmp, existing, spool)?;
                file.seal = seal;
                Enc::Lines(Some(w))
            }
            #[cfg(feature = "file-format-csv")]
            FileFormat::Csv => {
                let (state, carried) =
                    CsvState::create(ctx, &file.label, &file.tmp, existing, None)?;
                file.records = carried;
                Enc::Csv(Box::new(state))
            }
            #[cfg(feature = "file-format-parquet")]
            FileFormat::Parquet => Enc::Parquet(Box::new(super::parquet::ParquetState::new())),
            _ => Enc::Doc(Vec::new()),
        };
        Ok(file)
    }

    /// Whether the next write continues from the published file, so the
    /// caller must pass a local copy of it.
    pub fn needs_existing(&self) -> bool {
        if !self.published {
            return false;
        }
        match &self.enc {
            Enc::Lines(slot) => slot.is_none() && self.delta.is_none() && !self.rebase,
            #[cfg(feature = "file-format-csv")]
            Enc::CsvSealed(_) => true,
            #[cfg(feature = "file-format-parquet")]
            Enc::Parquet(state) => !state.is_open(),
            _ => false,
        }
    }

    /// Whether losing the file now would lose data from before `call`, which
    /// a caller has already been told was written.
    pub fn at_risk(&self, call: u64) -> bool {
        self.continued || self.first_call < call
    }

    /// Take the full parts encoded so far.
    pub fn take_parts(&self) -> Vec<Vec<u8>> {
        self.parts.as_ref().map_or_else(Vec::new, |p| {
            std::mem::take(&mut *p.lock().unwrap_or_else(|p| p.into_inner()))
        })
    }

    /// Append `records`. Encoding happens before any byte reaches the file,
    /// so an encoding error is [`Failure::Clean`]. `existing` is a local copy
    /// of the published file when [`needs_existing`](Self::needs_existing).
    pub fn write(
        &mut self,
        ctx: &Ctx<'_>,
        records: &[Value],
        existing: Option<&Path>,
    ) -> Result<(), Failure> {
        let tmp = self.tmp.clone();
        match &mut self.enc {
            Enc::Lines(slot) => {
                if slot.is_none() {
                    if self.delta.is_some() || self.rebase {
                        let f = create_scratch(&tmp, ctx.private()).map_err(clean)?;
                        *slot = Some(Box::new(sync_compress_writer(
                            BufWriter::new(LineOut::File(f)),
                            ctx.codec,
                        )));
                    } else {
                        let (w, seal) =
                            open_lines(ctx, &self.label, &tmp, existing, None).map_err(clean)?;
                        *slot = Some(w);
                        self.seal = seal;
                    }
                }
                let buf = ctx.line_bytes(records, self.seal.as_mut()).map_err(clean)?;
                let w = slot.as_mut().expect("opened above");
                w.write_all(&buf)
                    .map_err(|e| dirty(io_err("writing", &tmp, e)))?;
            }
            #[cfg(feature = "file-format-csv")]
            Enc::Csv(state) => state.write(records, ctx.opts.csv.on_unknown_field)?,
            #[cfg(feature = "file-format-csv")]
            Enc::CsvSealed(header) => {
                let (mut state, _) =
                    CsvState::create(ctx, &self.label, &tmp, existing, Some(header))
                        .map_err(clean)?;
                let written = state.write(records, ctx.opts.csv.on_unknown_field);
                self.enc = Enc::Csv(Box::new(state));
                written?;
            }
            Enc::Doc(buf) => {
                let before = buf.len();
                buf.extend_from_slice(records);
                if reaches_document_warning(before, buf.len()) {
                    tracing::warn!(
                        file = %self.label,
                        format = ?ctx.format,
                        records = buf.len(),
                        "file sink: this format is written as one whole document, so every \
                         record of the file is held in memory and encoded again at each flush; \
                         add `{{part}}` to the path with `max_records_per_file`, or use a line \
                         format, to bound memory"
                    );
                }
            }
            #[cfg(feature = "file-format-parquet")]
            Enc::Parquet(state) => {
                let batch = state.batch_for(ctx.parquet, records).map_err(clean)?;
                state.write(ctx, &self.label, &tmp, existing, &batch)?;
            }
        }
        self.records += records.len();
        self.published = false;
        Ok(())
    }

    /// Append an Arrow batch (Parquet only; other formats go through rows).
    #[cfg(feature = "file-format-parquet")]
    pub fn write_batch(
        &mut self,
        ctx: &Ctx<'_>,
        batch: &arrow::array::RecordBatch,
        existing: Option<&Path>,
    ) -> Result<(), Failure> {
        let tmp = self.tmp.clone();
        let Enc::Parquet(state) = &mut self.enc else {
            let rows = faucet_core::columnar::record_batch_to_values(batch).map_err(clean)?;
            return self.write(ctx, &rows, existing);
        };
        state.write(ctx, &self.label, &tmp, existing, batch)?;
        self.records += batch.num_rows();
        self.published = false;
        Ok(())
    }

    /// Finish the file so it holds everything written so far: the complete
    /// scratch file, compressed and sealed, or the remaining parts.
    pub fn close(&mut self, ctx: &Ctx<'_>) -> Result<Closed, FaucetError> {
        if self.published {
            return Ok(Closed::Nothing);
        }
        let tmp = self.tmp.clone();
        match &mut self.enc {
            Enc::Lines(slot) => {
                let Some(mut w) = slot.take() else {
                    return Ok(Closed::Nothing);
                };
                if let Some(seal) = &self.seal {
                    w.write_all(&ctx.seal_trailer(seal))
                        .map_err(|e| io_err("writing", &tmp, e))?;
                }
                let buffered = w.finish().map_err(|e| io_err("finishing", &tmp, e))?;
                let out = buffered
                    .into_inner()
                    .map_err(|e| io_err("flushing", &tmp, e.into_error()))?;
                out.close();
                if self.parts.is_some() {
                    return Ok(Closed::Parts(self.take_parts()));
                }
            }
            #[cfg(feature = "file-format-csv")]
            Enc::Csv(state) => state.finish_into(ctx.codec, &tmp, ctx.private())?,
            #[cfg(feature = "file-format-csv")]
            Enc::CsvSealed(_) => return Ok(Closed::Nothing),
            Enc::Doc(records) => {
                let body = faucet_core::file_format::encode(records, ctx.format, ctx.opts)?;
                let body = faucet_core::compress_buf(&body, ctx.codec)?;
                write_new(&tmp, &body, ctx.private())?;
            }
            #[cfg(feature = "file-format-parquet")]
            Enc::Parquet(state) => {
                if !state.close(&tmp)? {
                    return Ok(Closed::Nothing);
                }
                ctx.compress_file(&tmp)?;
            }
        }
        ctx.seal_file(&tmp)?;
        Ok(Closed::File)
    }

    /// Write a streamed file's only part to the scratch file, to publish it
    /// whole.
    pub fn spill(&self, part: &[u8]) -> Result<(), FaucetError> {
        write_new(&self.tmp, part, false)
    }

    /// Keep a local copy of the scratch file before it is published, to
    /// continue from without downloading it. Best effort: without it the
    /// next write fetches the published file.
    pub fn keep_copy(&mut self) {
        let prev = tmp_path(&self.tmp, PREV_ROLE);
        let _ = std::fs::remove_file(&prev);
        self.prev = std::fs::hard_link(&self.tmp, &prev).ok().map(|()| prev);
    }

    /// The file was published: it holds everything written so far.
    pub fn mark_published(&mut self, ctx: &Ctx<'_>) {
        self.published = true;
        self.continued = true;
        self.parts = None;
        #[cfg(feature = "file-format-csv")]
        if ctx.encrypted()
            && let Enc::Csv(state) = &self.enc
        {
            self.enc = Enc::CsvSealed(state.header.clone());
            let _ = std::fs::remove_file(tmp_path(&self.tmp, BODY_ROLE));
        }
        let _ = ctx;
    }

    /// The local file `fetch` copies the published file into.
    pub fn fetch_path(&self) -> PathBuf {
        tmp_path(&self.tmp, OLD_ROLE)
    }

    /// Remove the scratch files. The published file, if any, is untouched.
    /// A part upload still open is left for the caller to abort.
    pub fn discard(&mut self) {
        if let Enc::Lines(slot) = &mut self.enc {
            slot.take();
        }
        self.seal = None;
        #[cfg(feature = "file-format-parquet")]
        if let Enc::Parquet(state) = &mut self.enc {
            state.abandon();
        }
        let _ = std::fs::remove_file(&self.tmp);
        for role in [BODY_ROLE, OLD_ROLE, SEAL_ROLE, PREV_ROLE] {
            let _ = std::fs::remove_file(tmp_path(&self.tmp, role));
        }
    }
}

/// Open the scratch output for a line file, carrying the stored file at
/// `existing` over first (a compressed file gains a new member). With
/// `spool`, bytes go to parts instead.
fn open_lines(
    ctx: &Ctx<'_>,
    label: &str,
    tmp: &Path,
    existing: Option<&Path>,
    spool: Option<(usize, Parts)>,
) -> Result<(Box<LineWriter>, Option<Seal>), FaucetError> {
    let start = |mut w: Box<LineWriter>, seal: Option<Seal>| {
        if let Some(seal) = &seal {
            w.write_all(&ctx.seal_header(seal))
                .map_err(|e| io_err("writing", tmp, e))?;
        }
        Ok((w, seal))
    };
    if let Some((size, parts)) = spool {
        let out = LineOut::Spool {
            size,
            buf: Vec::new(),
            parts,
        };
        let w = Box::new(sync_compress_writer(BufWriter::new(out), ctx.codec));
        return start(w, ctx.new_seal());
    }
    let mut resumed = None;
    if let Some(existing) = existing {
        if ctx.seals_lines() {
            if ctx.encrypted() {
                ctx.check_line_sealing(existing, label)?;
                copy_or_move(existing, tmp)?;
                resumed = Some(ctx.resume_seal(tmp, label)?);
            } else {
                refuse_encrypted(existing, label, true)?;
                copy_or_move(existing, tmp)?;
                prepare_plain_append(tmp, label, ctx.format, ctx.json_lines.pretty)?;
            }
        } else if ctx.encrypted() {
            let stored = ctx.read_stored(existing, label);
            remove_fetched(existing);
            write_new(tmp, &stored?, ctx.private())?;
        } else {
            ctx.check_unsealed(existing, label)?;
            copy_or_move(existing, tmp)?;
        }
    }
    let f = open_scratch(tmp, ctx.private(), existing.is_some())?;
    let w = Box::new(sync_compress_writer(
        BufWriter::new(LineOut::File(f)),
        ctx.codec,
    ));
    match resumed {
        // An empty stored file starts sealed like a new one.
        Some(Some(seal)) if std::fs::metadata(tmp).is_ok_and(|m| m.len() == 0) => {
            start(w, Some(seal))
        }
        Some(seal) => Ok((w, seal)),
        None => start(w, ctx.new_seal()),
    }
}

const MAX_APPEND_JSON_RECORD_BYTES: u64 = 8 * 1024 * 1024;

pub(crate) fn prepare_plain_append(
    path: &Path,
    label: &str,
    format: FileFormat,
    pretty: bool,
) -> Result<(), FaucetError> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)
        .map_err(|e| io_err("opening", path, e))?;
    let len = file
        .metadata()
        .map_err(|e| io_err("reading", path, e))?
        .len();
    if len == 0 {
        return Ok(());
    }
    let read_error = |e| io_err("reading", path, e);
    file.seek(SeekFrom::End(-1)).map_err(read_error)?;
    let mut last = [0];
    file.read_exact(&mut last).map_err(read_error)?;
    let needs_newline = last[0] != b'\n';
    let truncated_at = if format == FileFormat::JsonLines && (pretty || needs_newline) {
        let start = if pretty {
            0
        } else {
            last_line_start(&mut file, len).map_err(read_error)?
        };
        file.seek(SeekFrom::Start(start)).map_err(read_error)?;
        let mut input =
            BufReader::with_capacity(faucet_core::file_format::READ_BUFFER_BYTES, &mut file);
        incomplete_json_record(&mut input, path, label, start, len)?
    } else {
        None
    };
    if let Some(keep) = truncated_at {
        file.set_len(keep)
            .map_err(|e| io_err("truncating", path, e))?;
        tracing::warn!(
            path = %path.display(),
            bytes = len - keep,
            "file sink: cutting a partial last record left by an interrupted write"
        );
    } else if needs_newline {
        file.seek(SeekFrom::Start(len)).map_err(read_error)?;
        file.write_all(b"\n")
            .map_err(|e| io_err("appending to", path, e))?;
    }
    Ok(())
}

fn last_line_start(file: &mut File, mut end: u64) -> std::io::Result<u64> {
    let mut buf = [0; 8192];
    while end > 0 {
        let start = end.saturating_sub(buf.len() as u64);
        let block = &mut buf[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(block)?;
        if let Some(i) = block.iter().rposition(|&byte| byte == b'\n') {
            return Ok(start + i as u64 + 1);
        }
        end = start;
    }
    Ok(0)
}

fn skip_json_space(input: &mut impl BufRead, mut at: u64) -> std::io::Result<(u64, Option<u64>)> {
    let mut line_start = None;
    loop {
        let block = input.fill_buf()?;
        let count = block
            .iter()
            .take_while(|&&byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
            .count();
        if let Some(i) = block[..count].iter().rposition(|&byte| byte == b'\n') {
            line_start = Some(at + i as u64 + 1);
        }
        let ended = block.is_empty() || count < block.len();
        input.consume(count);
        at += count as u64;
        if ended {
            return Ok((at, line_start));
        }
    }
}

fn incomplete_json_record(
    input: &mut (impl BufRead + Seek),
    path: &Path,
    label: &str,
    mut at: u64,
    len: u64,
) -> Result<Option<u64>, FaucetError> {
    let read_error = |e| io_err("reading", path, e);
    let invalid =
        |reason| FaucetError::Sink(format!("file sink: cannot append to '{label}': {reason}"));
    let mut first = true;
    loop {
        let (start, line_start) = skip_json_space(input, at).map_err(read_error)?;
        if start == len {
            return Ok(None);
        }
        if !first && line_start.is_none() {
            return Err(invalid("JSON records must be separated by a newline"));
        }

        let limit = MAX_APPEND_JSON_RECORD_BYTES + 1;
        let mut bounded = (&mut *input).take(limit);
        let mut values = serde_json::Deserializer::from_reader(&mut bounded).into_iter::<Value>();
        let value = values.next();
        let parsed = values.byte_offset() as u64;
        let read = limit - bounded.limit();
        if parsed > MAX_APPEND_JSON_RECORD_BYTES
            || (read == limit && value.as_ref().is_some_and(Result::is_err))
        {
            return Err(invalid(
                "JSON record exceeds the 8 MiB append validation limit",
            ));
        }
        match value {
            Some(Ok(_)) => {
                input
                    .seek_relative(parsed as i64 - read as i64)
                    .map_err(read_error)?;
                at = start + parsed;
                first = false;
            }
            Some(Err(e)) if e.is_eof() && start + read == len => {
                input.seek(SeekFrom::Start(start)).map_err(read_error)?;
                let mut tail = vec![0; read as usize];
                input.read_exact(&mut tail).map_err(read_error)?;
                let valid_prefix = std::str::from_utf8(&tail).is_ok_and(|text| {
                    text.rsplit_once("\\u")
                        .is_none_or(|(_, suffix)| suffix.len() >= 4)
                });
                if valid_prefix {
                    return Ok(Some(line_start.unwrap_or(at)));
                }
                return Err(invalid("ambiguous incomplete JSON record"));
            }
            _ => return Err(invalid("malformed JSON record")),
        }
    }
}

pub(crate) enum PublishedFile {
    Path(PathBuf),
    Owned { path: PathBuf, file: File },
}

impl PublishedFile {
    pub(crate) fn pin(scratch: &Path, path: PathBuf) -> Result<Self, FaucetError> {
        faucet_core::path_guard::check(&path)?;
        let file = OpenOptions::new()
            .append(true)
            .open(scratch)
            .map_err(|e| io_err("opening the file to publish", scratch, e))?;
        Ok(Self::Owned { path, file })
    }

    pub(crate) fn verify(&self) -> Result<(), FaucetError> {
        let Self::Owned { path, file } = self else {
            return Ok(());
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            let pinned = file
                .metadata()
                .map_err(|e| io_err("checking the published handle", path, e))?;
            match std::fs::symlink_metadata(path) {
                Ok(actual)
                    if actual.is_file()
                        && actual.dev() == pinned.dev()
                        && actual.ino() == pinned.ino() =>
                {
                    return Ok(());
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_err("checking the published file", path, e)),
            }
        }
        #[cfg(not(unix))]
        let _ = file;
        Err(FaucetError::Sink(format!(
            "file sink: '{}' no longer names the file published by this run",
            path.display()
        )))
    }

    pub(crate) fn append(&mut self, scratch: &Path, label: &str) -> Result<(), FaucetError> {
        self.verify()?;
        match self {
            Self::Path(path) => return append_published(scratch, path, label),
            Self::Owned { path, file } => {
                faucet_core::path_guard::check(path)?;
                append_delta(scratch, path, file)?;
            }
        }
        self.verify()?;
        let _ = std::fs::remove_file(scratch);
        Ok(())
    }
}

/// Append the finished scratch file `delta` to the published file `dest`
/// and make it durable; the scratch file is removed.
pub(crate) fn append_published(delta: &Path, dest: &Path, label: &str) -> Result<(), FaucetError> {
    let mut out = match OpenOptions::new().append(true).open(dest) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(FaucetError::Sink(format!(
                "file sink: '{label}' was published earlier in this run but is gone, so it \
                 cannot be continued"
            )));
        }
        Err(e) => return Err(io_err("opening", dest, e)),
    };
    append_delta(delta, dest, &mut out)?;
    let _ = std::fs::remove_file(delta);
    Ok(())
}

fn append_delta(delta: &Path, dest: &Path, out: &mut File) -> Result<(), FaucetError> {
    let mut src = File::open(delta).map_err(|e| io_err("opening", delta, e))?;
    std::io::copy(&mut src, out).map_err(|e| io_err("appending to", dest, e))?;
    out.sync_all().map_err(|e| io_err("syncing", dest, e))
}

/// Make `to` a copy of `from`: a rename when `from` is a fetched copy, a
/// copy when it is the kept copy of the published file.
fn copy_or_move(from: &Path, to: &Path) -> Result<(), FaucetError> {
    if is_fetched(from) {
        rename(from, to)
    } else {
        std::fs::copy(from, to)
            .map(|_| ())
            .map_err(|e| io_err("copying", from, e))
    }
}

fn is_fetched(path: &Path) -> bool {
    path.to_string_lossy().ends_with(OLD_ROLE)
}

/// Remove `path` if it is a fetched copy (the kept copy stays).
pub(crate) fn remove_fetched(path: &Path) {
    if is_fetched(path) {
        let _ = std::fs::remove_file(path);
    }
}

/// Largest stored CSV file an append reads back, compressed or not.
#[cfg(feature = "file-format-csv")]
const MAX_READ_BACK_BYTES: u64 = if cfg!(test) {
    1 << 20
} else {
    faucet_core::file_format::DEFAULT_MAX_OBJECT_BYTES
};

/// Longest single record an append reads back.
#[cfg(feature = "file-format-csv")]
const MAX_READ_BACK_RECORD: u64 = if cfg!(test) { 64 << 10 } else { 256 << 20 };

/// The decompressed stored file, failing once it passes `total` bytes or one
/// record runs past `record` bytes from where the last record ended.
#[cfg(feature = "file-format-csv")]
struct ReadBack<R> {
    inner: R,
    pulled: u64,
    total: u64,
    record: u64,
    record_start: std::rc::Rc<std::cell::Cell<u64>>,
}

#[cfg(feature = "file-format-csv")]
impl<R: std::io::Read> std::io::Read for ReadBack<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.pulled += n as u64;
        let refuse = |msg: String| std::io::Error::new(std::io::ErrorKind::InvalidData, msg);
        if self.pulled > self.total {
            return Err(refuse(format!(
                "it is larger than {} bytes once decompressed",
                self.total
            )));
        }
        if self.pulled.saturating_sub(self.record_start.get()) > self.record {
            return Err(refuse(format!(
                "a record is longer than {} bytes",
                self.record
            )));
        }
        Ok(n)
    }
}

/// CSV rows waiting for their header.
#[cfg(feature = "file-format-csv")]
pub(crate) struct CsvState {
    body_path: PathBuf,
    body: csv::Writer<BufWriter<File>>,
    header: Vec<String>,
    known: std::collections::HashSet<String>,
    delimiter: u8,
    quote: u8,
    has_headers: bool,
    /// `csv.neutralize_formulas`: headers and text cells written from records
    /// are made safe to open in a spreadsheet.
    neutralize: bool,
    warned: std::collections::HashSet<String>,
    narrowest: usize,
}

#[cfg(feature = "file-format-csv")]
impl CsvState {
    /// Start a body file; with `existing`, carry the stored file's header and
    /// rows over. `header` is the column order this run already wrote the
    /// stored file in, for a file without a header row. Returns the state and
    /// the number of carried rows.
    fn create(
        ctx: &Ctx<'_>,
        label: &str,
        tmp: &Path,
        existing: Option<&Path>,
        header: Option<&[String]>,
    ) -> Result<(Self, usize), FaucetError> {
        let delimiter = ctx.opts.csv.delimiter_byte()?;
        let quote = ctx.opts.csv.quote_byte()?;
        let has_headers = ctx.opts.csv.has_headers;
        let body_path = tmp_path(tmp, BODY_ROLE);
        let f = create_scratch(&body_path, ctx.private())?;
        let body = csv::WriterBuilder::new()
            .delimiter(delimiter)
            .quote(quote)
            .flexible(true)
            .from_writer(BufWriter::new(f));
        let mut state = Self {
            body_path,
            body,
            header: Vec::new(),
            known: Default::default(),
            delimiter,
            quote,
            has_headers,
            neutralize: ctx.opts.csv.neutralize_formulas,
            warned: Default::default(),
            narrowest: usize::MAX,
        };
        let mut carried = 0;
        if !has_headers {
            for h in header.unwrap_or_default() {
                state.add_column(h);
            }
        }
        if let Some(existing) = existing {
            let size = std::fs::metadata(existing)
                .map_err(|e| io_err("reading", existing, e))?
                .len();
            if size > MAX_READ_BACK_BYTES {
                remove_fetched(existing);
                return Err(FaucetError::Sink(format!(
                    "file sink: reading existing '{label}': it is larger than \
                     {MAX_READ_BACK_BYTES} bytes, too large to append to — add `{{part}}` to \
                     the path to start a new file"
                )));
            }
            let stored = ctx.read_stored(existing, label);
            remove_fetched(existing);
            let record_start = std::rc::Rc::new(std::cell::Cell::new(0));
            let reader = ReadBack {
                inner: faucet_core::compression::wrap_sync_reader(
                    std::io::Cursor::new(stored?),
                    ctx.codec,
                ),
                pulled: 0,
                total: MAX_READ_BACK_BYTES,
                record: MAX_READ_BACK_RECORD,
                record_start: record_start.clone(),
            };
            let mut rdr = csv::ReaderBuilder::new()
                .has_headers(false)
                .flexible(true)
                .delimiter(delimiter)
                .quote(quote)
                .from_reader(reader);
            let mut first = has_headers;
            let mut rec = csv::StringRecord::new();
            loop {
                let more = rdr.read_record(&mut rec).map_err(|e| {
                    FaucetError::Sink(format!("file sink: reading existing '{label}': {e}"))
                })?;
                if !more {
                    break;
                }
                record_start.set(rdr.position().byte());
                if first {
                    first = false;
                    for (index, name) in rec.iter().enumerate() {
                        if !state.add_column(name) {
                            return Err(state.refuse_existing(
                                label,
                                format_args!("duplicate CSV header at column {}", index + 1),
                            ));
                        }
                    }
                    continue;
                }
                if has_headers && rec.len() > state.header.len() {
                    let header_len = state.header.len();
                    return Err(state.refuse_existing(
                        label,
                        format_args!(
                            "CSV record has {} fields but the stored header has {header_len}",
                            rec.len(),
                        ),
                    ));
                }
                state
                    .body
                    .write_record(&rec)
                    .map_err(|e| csv_err(&state.body_path, e))?;
                state.narrowest = state.narrowest.min(rec.len());
                carried += 1;
            }
        }
        Ok((state, carried))
    }

    fn refuse_existing(self, label: &str, reason: std::fmt::Arguments<'_>) -> FaucetError {
        let Self {
            body, body_path, ..
        } = self;
        drop(body);
        let _ = std::fs::remove_file(body_path);
        FaucetError::Sink(format!("file sink: reading existing '{label}': {reason}"))
    }

    fn add_column(&mut self, name: &str) -> bool {
        if !self.known.insert(name.to_string()) {
            return false;
        }
        self.header.push(name.to_string());
        true
    }

    fn write(
        &mut self,
        records: &[Value],
        on_unknown: faucet_core::CsvUnknownField,
    ) -> Result<(), Failure> {
        use faucet_core::CsvUnknownField;
        for (i, r) in records.iter().enumerate() {
            if !r.is_object() {
                return Err(clean(FaucetError::Sink(format!(
                    "csv: record {i} of the page is not an object, so it has no columns"
                ))));
            }
        }
        let frozen = on_unknown != CsvUnknownField::Widen && !self.header.is_empty();
        let unknown: Vec<String> = faucet_core::file_format::header_union(records)
            .into_iter()
            .filter(|k| !self.known.contains(k))
            .collect();
        if frozen && !unknown.is_empty() {
            if on_unknown == CsvUnknownField::Error {
                return Err(clean(FaucetError::Sink(format!(
                    "csv: record field(s) not in the header and `csv.on_unknown_field: error`: \
                     [{}] — the header is fixed from the first page, so these values would be \
                     dropped",
                    unknown.join(", ")
                ))));
            }
            for k in unknown.iter().filter(|k| self.warned.insert((*k).clone())) {
                tracing::warn!(
                    field = %k,
                    "file sink: csv dropping a field that is not in the header \
                     (`csv.on_unknown_field: warn`)"
                );
            }
        } else {
            for key in unknown {
                self.add_column(&key);
            }
        }
        let mut row = Vec::with_capacity(self.header.len());
        for r in records {
            row.clear();
            row.extend(self.header.iter().map(|h| {
                r.get(h)
                    .map(|v| faucet_core::file_format::csv::cell_text(v, self.neutralize))
                    .unwrap_or_default()
            }));
            self.body
                .write_record(row.iter().map(|c| c.as_bytes()))
                .map_err(|e| dirty(csv_err(&self.body_path, e)))?;
            self.narrowest = self.narrowest.min(row.len());
        }
        Ok(())
    }

    /// Write header + body to `tmp` through the codec.
    fn finish_into(
        &mut self,
        codec: Compression,
        tmp: &Path,
        private: bool,
    ) -> Result<(), FaucetError> {
        self.body
            .flush()
            .map_err(|e| io_err("flushing", &self.body_path, e))?;
        let f = create_scratch(tmp, private)?;
        let mut out = sync_compress_writer(BufWriter::new(f), codec);
        if self.has_headers && !self.header.is_empty() {
            let mut w = csv::WriterBuilder::new()
                .delimiter(self.delimiter)
                .quote(self.quote)
                .from_writer(Vec::new());
            if self.neutralize {
                w.write_record(
                    self.header
                        .iter()
                        .map(|h| faucet_core::file_format::csv::formula_safe(h).into_owned()),
                )
            } else {
                w.write_record(&self.header)
            }
            .map_err(|e| csv_err(tmp, e))?;
            let line = w
                .into_inner()
                .map_err(|e| FaucetError::Sink(format!("file sink: csv header: {e}")))?;
            out.write_all(&line)
                .map_err(|e| io_err("writing", tmp, e))?;
        }
        let mut body =
            File::open(&self.body_path).map_err(|e| io_err("opening", &self.body_path, e))?;
        if self.narrowest < self.header.len() {
            self.pad_rows(body, &mut out, tmp)?;
        } else {
            std::io::copy(&mut body, &mut out).map_err(|e| io_err("writing", tmp, e))?;
        }
        let buffered = out.finish().map_err(|e| io_err("finishing", tmp, e))?;
        buffered
            .into_inner()
            .map_err(|e| io_err("flushing", tmp, e.into_error()))?;
        Ok(())
    }

    /// Copy the body, padding rows written before the header widened with
    /// empty cells, so every row has one cell per column.
    fn pad_rows(&self, body: File, out: &mut impl Write, tmp: &Path) -> Result<(), FaucetError> {
        let mut rdr = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .delimiter(self.delimiter)
            .quote(self.quote)
            .from_reader(std::io::BufReader::new(body));
        let mut w = csv::WriterBuilder::new()
            .delimiter(self.delimiter)
            .quote(self.quote)
            .from_writer(out);
        let width = self.header.len();
        for rec in rdr.records() {
            let rec = rec.map_err(|e| csv_err(&self.body_path, e))?;
            let mut row: Vec<&str> = rec.iter().collect();
            row.resize(width.max(row.len()), "");
            w.write_record(&row).map_err(|e| csv_err(tmp, e))?;
        }
        w.flush().map_err(|e| io_err("writing", tmp, e))
    }
}

#[cfg(feature = "file-format-csv")]
fn csv_err(path: &Path, e: csv::Error) -> FaucetError {
    FaucetError::Sink(format!("file sink: writing '{}': {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spool_cuts_exact_parts_and_keeps_the_rest() {
        let parts = Parts::default();
        let mut out = LineOut::Spool {
            size: 4,
            buf: Vec::new(),
            parts: parts.clone(),
        };
        out.write_all(b"abcdefghij").unwrap();
        out.flush().unwrap();
        assert_eq!(
            *parts.lock().unwrap(),
            vec![b"abcd".to_vec(), b"efgh".to_vec()]
        );
        out.close();
        assert_eq!(parts.lock().unwrap().last().unwrap(), b"ij");
        let empty = LineOut::Spool {
            size: 4,
            buf: Vec::new(),
            parts: parts.clone(),
        };
        empty.close();
        assert_eq!(parts.lock().unwrap().len(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn private_scratch_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("x");
        create_scratch(&p, true).unwrap();
        let mode = std::fs::metadata(&p).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let q = dir.path().join("y");
        write_new(&q, b"1", false).unwrap();
        let mode = std::fs::metadata(&q).unwrap().permissions().mode();
        assert_ne!(
            mode & 0o077,
            0,
            "default permissions for a non-private file"
        );
    }

    #[test]
    fn the_whole_document_warning_fires_on_the_write_that_crosses_the_mark() {
        let mark = WHOLE_DOCUMENT_WARN_RECORDS;
        assert!(!reaches_document_warning(0, mark - 1));
        assert!(reaches_document_warning(mark - 1, mark));
        assert!(reaches_document_warning(0, mark + 5));
        assert!(!reaches_document_warning(mark, mark + 1000));
    }
}
