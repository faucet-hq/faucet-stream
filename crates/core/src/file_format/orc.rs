//! Apache ORC (#719) — **read-only**.
//!
//! Decoded with `orc-rust`, which reads straight into Arrow `RecordBatch`es,
//! stripe by stripe, at most the configured batch size per batch.
//! `orc.columns` projects top-level columns before any stripe is decoded.
//!
//! Memory is not bounded by the batch size alone: `orc-rust` decompresses the
//! footer and each stream chunk whole, without a limit on the decompressed
//! size, so a small file can decompress to far more than it holds. Bounding
//! that needs `orc-rust` to cap every codec's output (faucet-stream#1062).
//! On [`ContainerDecoder`](super::ContainerDecoder)'s record path the
//! converted records are charged against `max_decoded_bytes` (see
//! [`DecodeBudget`](super::DecodeBudget)).
//!
//! There is no ORC writer here by design. `orc-rust`'s writer is experimental:
//! it covers primitive columns only, panics on nested and temporal types, and
//! writes no compression — not something to put behind a sink a pipeline
//! trusts. A sink asked for `format: orc` refuses at encode time; Parquet is
//! the columnar format to write.
//!
//! `orc-rust` 0.8 panics on a stripe whose writer time zone it does not know
//! (faucet-stream#1119). Until a release returns an error instead
//! (datafusion-contrib/orc-rust#95), every stripe footer is checked before
//! any stripe is decoded, and the decoder runs behind a panic boundary: a
//! file it cannot read fails with an error and emits no rows. Delete
//! `check_writer_zones` when the reader reports the zone itself.
//!
//! `orc-rust` 0.8 also turns a timestamp into a null slot when its wall time
//! in the writer zone leaves the nanosecond range (faucet-stream#1125). A
//! batch with a null timestamp is therefore checked against a second decode
//! of the same rows as `Decimal128(38, 9)`, which cannot lose the value: a
//! null the file does not hold fails the read. Delete `Verifier` when the
//! reader returns an error itself (datafusion-contrib/orc-rust#98).
//!
//! On the record path the batches go through
//! [`record_batch_to_values`](crate::columnar::record_batch_to_values), so an
//! ORC file and a Parquet file with the same content produce the same records.

use super::OrcOptions;
use crate::error::FaucetError;
use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit, UnionFields};
use orc_rust::projection::ProjectionMask;
use orc_rust::reader::ChunkReader;
use orc_rust::reader::metadata::FileMetadata;
use orc_rust::stripe::Stripe;
use serde_json::Value;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

/// Writer zones whose offset is always zero: the shift to the writer's wall
/// clock cannot move a timestamp out of range.
const ZERO_OFFSET_ZONES: &[&str] = &[
    "UTC",
    "UCT",
    "GMT",
    "GMT0",
    "GMT+0",
    "GMT-0",
    "Zulu",
    "Universal",
    "Greenwich",
    "Etc/UTC",
    "Etc/UCT",
    "Etc/GMT",
    "Etc/GMT0",
    "Etc/GMT+0",
    "Etc/GMT-0",
    "Etc/Zulu",
    "Etc/Universal",
    "Etc/Greenwich",
];

#[cfg(test)]
thread_local! {
    static VERIFIER_STARTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Where an ORC file's bytes come from.
///
/// A closed set rather than a generic reader so `orc-rust`'s trait never
/// appears in this crate's public API.
#[derive(Debug)]
pub enum OrcInput {
    /// A local file, read stripe by stripe.
    File(std::fs::File),
    /// A whole object already in memory.
    Bytes(bytes::Bytes),
}

/// Decode a whole ORC object into records.
pub fn decode(bytes: &[u8], opts: &OrcOptions) -> Result<Vec<Value>, FaucetError> {
    decode_input(
        OrcInput::Bytes(bytes::Bytes::copy_from_slice(bytes)),
        opts,
        u64::MAX,
    )
}

/// [`decode`] taking ownership of the body, so it is read in place rather
/// than copied (CORE-73).
pub fn decode_owned(bytes: Vec<u8>, opts: &OrcOptions) -> Result<Vec<Value>, FaucetError> {
    decode_input(OrcInput::Bytes(bytes::Bytes::from(bytes)), opts, u64::MAX)
}

pub(crate) fn decode_input(
    input: OrcInput,
    opts: &OrcOptions,
    max: u64,
) -> Result<Vec<Value>, FaucetError> {
    let mut out = Vec::new();
    let mut budget = super::DecodeBudget::new(max);
    read_batches(input, opts, 0, &mut |b| {
        let rows = crate::columnar::record_batch_to_values(&b)?;
        for row in &rows {
            budget.charge_value(row, "an orc object")?;
        }
        out.extend(rows);
        Ok(())
    })?;
    Ok(out)
}

/// Stream an ORC file's batches (at most `batch_size` rows each; `0` means the
/// reader's own stripe-sized batches). Returns the (projected) Arrow schema,
/// known even for a file with no rows.
pub fn read_batches(
    input: OrcInput,
    opts: &OrcOptions,
    batch_size: usize,
    f: &mut dyn FnMut(RecordBatch) -> Result<(), FaucetError>,
) -> Result<SchemaRef, FaucetError> {
    read_batches_checked(input, opts, batch_size, &mut |_| Ok(()), f)
}

/// [`read_batches`], calling `check` with the file's (projected) schema
/// before any stripe is decoded — so a caller can refuse a file whose shape
/// it cannot accept without having emitted any of its rows.
pub fn read_batches_checked(
    input: OrcInput,
    opts: &OrcOptions,
    batch_size: usize,
    check: &mut dyn FnMut(&SchemaRef) -> Result<(), FaucetError>,
    f: &mut dyn FnMut(RecordBatch) -> Result<(), FaucetError>,
) -> Result<SchemaRef, FaucetError> {
    // The zone check's handle; it is done before the decode starts.
    match input {
        OrcInput::File(file) => {
            let second = file.try_clone().map_err(|e| {
                FaucetError::Source(format!("orc: could not open the file a second time: {e}"))
            })?;
            read_from(file, second, opts, batch_size, check, f)
        }
        OrcInput::Bytes(b) => read_from(b.clone(), b, opts, batch_size, check, f),
    }
}

/// What a caught decoder panic carried.
fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".to_string())
}

/// Run a step of the ORC decoder; a panic inside it is an error.
fn guarded<T>(what: &str, step: impl FnOnce() -> T) -> Result<T, FaucetError> {
    catch_unwind(AssertUnwindSafe(step)).map_err(|payload| {
        FaucetError::Source(format!(
            "orc: the decoder panicked while {what} ({}); the file is damaged or uses something \
             the ORC reader does not support",
            panic_text(payload)
        ))
    })
}

/// Whether `name` parses as the zone type the decoder parses writer zones
/// into. The type is taken from the decoder's own signature, so the check and
/// the decoder cannot disagree about which names exist.
fn zone_is_known<T: std::str::FromStr>(_decoded_as: fn(&Stripe) -> Option<T>, name: &str) -> bool {
    name.parse::<T>().is_ok()
}

/// Refuse a file with a stripe written in a time zone the decoder does not
/// know, before any stripe is decoded: the decoder would panic on it, after
/// it had emitted the rows of the stripes before. Returns the writer zones
/// that shift timestamps (every zone outside [`ZERO_OFFSET_ZONES`]).
fn check_writer_zones<R: ChunkReader>(
    reader: &R,
    metadata: &FileMetadata,
) -> Result<Vec<String>, FaucetError> {
    use prost::Message as _;
    use std::io::Read as _;
    let len = reader.len();
    let mut shifting: Vec<String> = Vec::new();
    for (n, stripe) in metadata.stripe_metadatas().iter().enumerate() {
        let (offset, length) = (stripe.footer_offset(), stripe.footer_length());
        if offset.checked_add(length).is_none_or(|end| end > len) {
            return Err(FaucetError::Source(format!(
                "orc: decode error: the footer of stripe {n} lies outside the file \
                 (offset {offset}, length {length}, file length {len})"
            )));
        }
        let footer = guarded("reading a stripe footer", || {
            let bytes = reader
                .get_bytes(offset, length)
                .map_err(|e| format!("could not read the footer of stripe {n}: {e}"))?;
            let mut plain = Vec::new();
            orc_rust::compression::Decompressor::new(bytes, metadata.compression(), Vec::new())
                .read_to_end(&mut plain)
                .map_err(|e| format!("could not decompress the footer of stripe {n}: {e}"))?;
            orc_rust::proto::StripeFooter::decode(plain.as_slice())
                .map_err(|e| format!("the footer of stripe {n} is not a stripe footer: {e}"))
        })?
        .map_err(|e: String| FaucetError::Source(format!("orc: decode error: {e}")))?;
        let Some(zone) = footer.writer_timezone.as_deref() else {
            continue;
        };
        if !ZERO_OFFSET_ZONES.contains(&zone) && !shifting.iter().any(|z| z == zone) {
            shifting.push(zone.to_string());
        }
        if !zone_is_known(Stripe::writer_tz, zone) {
            return Err(FaucetError::Source(format!(
                "orc: stripe {n} was written in time zone {zone:?}, which is not a zone of this \
                 build's IANA time-zone database (a Java writer stores its JVM default, which \
                 can be a legacy id such as PST or an offset such as GMT+08:00). The file cannot \
                 be read, with or without timestamp columns, until the ORC reader accepts such \
                 a zone; nothing of it was read"
            )));
        }
    }
    Ok(shifting)
}

/// Whether `t` is a timestamp the decoder shifts to the writer's wall clock.
fn is_shifted(t: &DataType) -> bool {
    matches!(t, DataType::Timestamp(TimeUnit::Nanosecond, None))
}

fn holds_shifted(t: &DataType) -> bool {
    match t {
        DataType::Struct(fields) => fields.iter().any(|f| holds_shifted(f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => holds_shifted(f.data_type()),
        DataType::Union(fields, _) => fields.iter().any(|(_, f)| holds_shifted(f.data_type())),
        other => is_shifted(other),
    }
}

/// `t` with every shifted timestamp read as its exact nanosecond count.
fn exact(t: &DataType) -> DataType {
    let field = |f: &Arc<Field>| Arc::new(f.as_ref().clone().with_data_type(exact(f.data_type())));
    match t {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect::<Fields>()),
        DataType::List(f) => DataType::List(field(f)),
        DataType::LargeList(f) => DataType::LargeList(field(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(field(f), *n),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        DataType::Union(fields, mode) => DataType::Union(
            UnionFields::from_iter(fields.iter().map(|(id, f)| (id, field(f)))),
            *mode,
        ),
        other if is_shifted(other) => DataType::Decimal128(38, 9),
        other => other.clone(),
    }
}

fn children(a: &dyn Array) -> Vec<(String, ArrayRef)> {
    match a.data_type() {
        DataType::Struct(fields) => fields
            .iter()
            .zip(a.as_struct().columns())
            .map(|(f, c)| (format!(".{}", f.name()), c.clone()))
            .collect(),
        DataType::List(_) => vec![("[]".into(), a.as_list::<i32>().values().clone())],
        DataType::LargeList(_) => vec![("[]".into(), a.as_list::<i64>().values().clone())],
        DataType::FixedSizeList(..) => vec![("[]".into(), a.as_fixed_size_list().values().clone())],
        DataType::Map(..) => {
            let entries = a.as_map().entries();
            vec![("{}".into(), Arc::new(entries.clone()) as ArrayRef)]
        }
        DataType::Union(fields, _) => fields
            .iter()
            .map(|(id, f)| (format!("<{}>", f.name()), a.as_union().child(id).clone()))
            .collect(),
        _ => Vec::new(),
    }
}

fn has_null_shifted(a: &dyn Array) -> bool {
    if is_shifted(a.data_type()) {
        return a.null_count() > 0;
    }
    children(a)
        .iter()
        .any(|(_, c)| has_null_shifted(c.as_ref()))
}

/// A timestamp the decoder returned as null although the file holds a value.
struct Lost {
    path: String,
    slot: usize,
}

fn find_lost(decoded: &dyn Array, exact: &dyn Array, path: &str) -> Result<Option<Lost>, String> {
    if decoded.len() != exact.len() {
        return Err(format!(
            "{path}: {} values against {} in the check",
            decoded.len(),
            exact.len()
        ));
    }
    if is_shifted(decoded.data_type()) {
        let Some(values) = exact.as_primitive_opt::<arrow::datatypes::Decimal128Type>() else {
            return Err(format!("{path}: the check decoded {}", exact.data_type()));
        };
        return Ok((0..decoded.len())
            .find(|i| decoded.is_null(*i) && values.is_valid(*i))
            .map(|slot| Lost {
                path: path.to_string(),
                slot,
            }));
    }
    let (ours, theirs) = (children(decoded), children(exact));
    if ours.len() != theirs.len() {
        return Err(format!("{path}: the check decoded {}", exact.data_type()));
    }
    for ((step, a), (_, b)) in ours.iter().zip(&theirs) {
        if let Some(lost) = find_lost(a.as_ref(), b.as_ref(), &format!("{path}{step}"))? {
            return Ok(Some(lost));
        }
    }
    Ok(None)
}

/// A second decode of the columns that hold shifted timestamps, as exact
/// nanosecond counts, kept in step with the main decode.
struct Verifier<R: ChunkReader> {
    source: Option<R>,
    reader: Option<orc_rust::ArrowReader<R>>,
    roots: Vec<(usize, usize)>,
    schema: SchemaRef,
    batch_size: usize,
    zones: Vec<String>,
    next: usize,
}

impl<R: ChunkReader> Verifier<R> {
    fn new(
        source: R,
        projected: &SchemaRef,
        physical_roots: impl Iterator<Item = usize>,
        batch_size: usize,
        zones: Vec<String>,
    ) -> Option<Self> {
        if zones.is_empty() {
            return None;
        }
        let (roots, fields): (Vec<_>, Vec<_>) = projected
            .fields()
            .iter()
            .zip(physical_roots)
            .enumerate()
            .filter(|(_, (field, _))| holds_shifted(field.data_type()))
            .map(|(index, (field, physical))| {
                (
                    (index, physical),
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(exact(field.data_type())),
                )
            })
            .unzip();
        if fields.is_empty() {
            return None;
        }
        Some(Self {
            source: Some(source),
            reader: None,
            roots,
            schema: Arc::new(Schema::new(fields)),
            batch_size,
            zones,
            next: 0,
        })
    }

    fn unverified(&self, why: impl std::fmt::Display) -> FaucetError {
        FaucetError::Source(format!(
            "orc: a batch with null timestamps could not be checked against the file ({why}); \
             the read stops rather than pass a timestamp the decoder may have dropped"
        ))
    }

    fn batch(&mut self, index: usize) -> Result<RecordBatch, FaucetError> {
        if let Some(source) = self.source.take() {
            #[cfg(test)]
            VERIFIER_STARTS.with(|n| n.set(n.get() + 1));
            let mut builder = guarded("reading the file footer", || {
                orc_rust::ArrowReaderBuilder::try_new(source)
            })?
            .map_err(|e| self.unverified(e))?;
            let root = builder.file_metadata().root_data_type();
            let mask =
                ProjectionMask::roots(root, self.roots.iter().map(|&(_, physical)| physical));
            builder = builder
                .with_projection(mask)
                .with_schema(self.schema.clone());
            if self.batch_size > 0 {
                builder = builder.with_batch_size(self.batch_size);
            }
            self.reader = Some(guarded("opening the first stripe", || builder.build())?);
        }
        loop {
            let reader = self.reader.as_mut().ok_or_else(|| {
                FaucetError::Source("orc: the timestamp check has no reader".into())
            })?;
            let batch = guarded("decoding a stripe", || reader.next())?
                .ok_or_else(|| self.unverified("the second decode ended early"))?
                .map_err(|e| self.unverified(e))?;
            self.next += 1;
            if self.next > index {
                return Ok(batch);
            }
        }
    }

    /// Fail when batch `index` of the main decode (starting at file row
    /// `first_row`) has a null timestamp over a value the file holds.
    fn check(
        &mut self,
        index: usize,
        first_row: usize,
        decoded: &RecordBatch,
    ) -> Result<(), FaucetError> {
        if !self
            .roots
            .iter()
            .any(|&(index, _)| has_null_shifted(decoded.column(index).as_ref()))
        {
            return Ok(());
        }
        let exact = self.batch(index)?;
        if exact.num_rows() != decoded.num_rows() || exact.num_columns() != self.roots.len() {
            return Err(self.unverified("the two decodes returned different batch shapes"));
        }
        for (check_index, &(index, _)) in self.roots.iter().enumerate() {
            let name = self.schema.field(check_index).name();
            let lost = find_lost(
                decoded.column(index).as_ref(),
                exact.column(check_index).as_ref(),
                name,
            )
            .map_err(|e| self.unverified(e))?;
            if let Some(lost) = lost {
                let place = if &lost.path == name {
                    format!("row {}", first_row + lost.slot)
                } else {
                    format!(
                        "value {} of the batch that starts at row {first_row}",
                        lost.slot
                    )
                };
                return Err(FaucetError::Source(format!(
                    "orc: timestamp column {:?}, {place}: its wall time in the writer time zone \
                     ({}) is outside the range a nanosecond timestamp can hold (1677-09-21 \
                     to 2262-04-11); the ORC reader would return NULL for it, so the read stops \
                     and this batch is not emitted",
                    lost.path,
                    self.zones.join(", ")
                )));
            }
        }
        Ok(())
    }
}

fn read_from<R: ChunkReader>(
    reader: R,
    second: R,
    opts: &OrcOptions,
    batch_size: usize,
    check: &mut dyn FnMut(&SchemaRef) -> Result<(), FaucetError>,
    f: &mut dyn FnMut(RecordBatch) -> Result<(), FaucetError>,
) -> Result<SchemaRef, FaucetError> {
    let mut builder = guarded("reading the file footer", || {
        orc_rust::ArrowReaderBuilder::try_new(reader)
    })?
    .map_err(|e| FaucetError::Source(format!("orc: not a readable ORC file: {e}")))?;
    let root = builder.file_metadata().root_data_type();
    let mask = if let Some(cols) = &opts.columns {
        let known: Vec<&str> = root.children().iter().map(|c| c.name()).collect();
        if let Some(missing) = cols.iter().find(|c| !known.contains(&c.as_str())) {
            return Err(FaucetError::Source(format!(
                "orc: column {missing:?} is not in the file (columns: {})",
                known.join(", ")
            )));
        }
        ProjectionMask::named_roots(root, cols)
    } else {
        ProjectionMask::all()
    };
    let physical_roots: Vec<usize> = root
        .children()
        .iter()
        .map(|column| column.data_type().column_index())
        .filter(|&index| mask.is_index_projected(index))
        .collect();
    builder = builder.with_projection(mask);
    if batch_size > 0 {
        builder = builder.with_batch_size(batch_size);
    }
    let schema = builder.schema();
    check(&schema)?;
    let zones = check_writer_zones(&second, builder.file_metadata())?;
    let mut verifier = Verifier::new(
        second,
        &schema,
        physical_roots.into_iter(),
        batch_size,
        zones,
    );
    let mut batches = guarded("opening the first stripe", || builder.build())?;
    let (mut index, mut first_row) = (0, 0);
    while let Some(batch) = guarded("decoding a stripe", || batches.next())? {
        let batch = batch.map_err(|e| FaucetError::Source(format!("orc: decode error: {e}")))?;
        if let Some(v) = verifier.as_mut() {
            v.check(index, first_row, &batch)?;
        }
        index += 1;
        first_row += batch.num_rows();
        if batch.num_rows() > 0 {
            f(batch)?;
        }
    }
    Ok(schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/people.orc");

    #[test]
    fn reads_every_column_and_row() {
        let rows = decode(FIXTURE, &OrcOptions::default()).expect("decode");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["id"], serde_json::json!(1));
        assert_eq!(rows[0]["name"], serde_json::json!("ada"));
        assert!(rows[0].get("score").is_some());
    }

    #[test]
    fn projection_keeps_only_the_named_columns() {
        let opts = OrcOptions {
            columns: Some(vec!["name".into()]),
        };
        let mut schemas = Vec::new();
        let mut rows = Vec::new();
        let schema = read_batches(
            OrcInput::Bytes(bytes::Bytes::from_static(FIXTURE)),
            &opts,
            2,
            &mut |b| {
                schemas.push(b.schema());
                rows.extend(crate::columnar::record_batch_to_values(&b)?);
                Ok(())
            },
        )
        .expect("read");
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schemas.len(), 2, "batch size 2 over 3 rows");
        assert_eq!(rows[2], serde_json::json!({"name": "grace"}));
    }

    #[test]
    fn unknown_columns_and_garbage_are_errors() {
        let opts = OrcOptions {
            columns: Some(vec!["nope".into()]),
        };
        let err = decode(FIXTURE, &opts).expect_err("unknown column");
        assert!(err.to_string().contains("nope"), "{err}");
        let err = decode(b"definitely not orc", &OrcOptions::default()).expect_err("garbage");
        assert!(err.to_string().contains("orc"), "{err}");
    }

    /// Two uncompressed stripes of 1,024 rows, writer zone `GMT` in each
    /// stripe footer (`generate.py`).
    const ZONES: &[u8] = include_bytes!("../../tests/fixtures/orc/zones.orc");
    /// `StripeFooter.writer_timezone` (field 3, a 3-byte string) holding `GMT`.
    const GMT_FIELD: &[u8] = &[0x1a, 0x03, b'G', b'M', b'T'];

    /// `ZONES` with the writer zone of the listed stripes replaced by `zone`
    /// (three bytes, so every length in the file stays right).
    fn zones_with(zone: &[u8; 3], stripes: &[usize]) -> Vec<u8> {
        let mut bytes = ZONES.to_vec();
        let sites: Vec<usize> = bytes
            .windows(GMT_FIELD.len())
            .enumerate()
            .filter(|(_, w)| *w == GMT_FIELD)
            .map(|(at, _)| at)
            .collect();
        assert_eq!(sites.len(), 2, "one writer zone per stripe footer");
        for stripe in stripes {
            bytes[sites[*stripe] + 2..sites[*stripe] + 5].copy_from_slice(zone);
        }
        bytes
    }

    fn count_rows(input: OrcInput) -> Result<usize, FaucetError> {
        let mut n = 0;
        read_batches(input, &OrcOptions::default(), 0, &mut |b| {
            n += b.num_rows();
            Ok(())
        })?;
        Ok(n)
    }

    #[test]
    fn a_file_with_known_writer_zones_reads_every_stripe() {
        let metadata = orc_rust::ArrowReaderBuilder::try_new(bytes::Bytes::from_static(ZONES))
            .unwrap()
            .file_metadata()
            .stripe_metadatas()
            .len();
        assert_eq!(metadata, 2, "the fixture has two stripes");
        assert_eq!(count_rows(OrcInput::Bytes(ZONES.into())).unwrap(), 2048);
        // Another name the database knows reads the same.
        let utc = zones_with(b"UTC", &[0, 1]);
        assert_eq!(count_rows(OrcInput::Bytes(utc.into())).unwrap(), 2048);
    }

    #[test]
    fn an_unknown_writer_zone_is_an_error_naming_the_stripe_and_the_zone() {
        for (stripes, stripe) in [(&[0usize, 1][..], 0), (&[0][..], 0), (&[1][..], 1)] {
            let bad = zones_with(b"Q0Q", stripes);
            let err = decode(&bad, &OrcOptions::default())
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("orc: stripe {stripe} was written")),
                "{err}"
            );
            assert!(
                err.contains(r#""Q0Q""#) && err.contains("nothing of it was read"),
                "{err}"
            );
        }
    }

    #[test]
    fn a_bad_later_stripe_emits_no_rows_of_the_earlier_one() {
        let bad = zones_with(b"Q0Q", &[1]);
        let mut seen = 0;
        let err = read_batches(
            OrcInput::Bytes(bad.clone().into()),
            &OrcOptions::default(),
            100,
            &mut |b| {
                seen += b.num_rows();
                Ok(())
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("stripe 1"), "{err}");
        assert_eq!(
            seen, 0,
            "the first stripe is fine but nothing may be emitted"
        );

        // The same through a local file.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.orc");
        std::fs::write(&path, &bad).unwrap();
        let err = count_rows(OrcInput::File(std::fs::File::open(&path).unwrap())).unwrap_err();
        assert!(err.to_string().contains(r#""Q0Q""#), "{err}");
        std::fs::write(&path, ZONES).unwrap();
        let file = std::fs::File::open(&path).unwrap();
        assert_eq!(count_rows(OrcInput::File(file)).unwrap(), 2048);
    }

    #[test]
    fn the_schema_check_still_runs_before_the_zone_check() {
        let bad = zones_with(b"Q0Q", &[0]);
        let err = read_batches_checked(
            OrcInput::Bytes(bad.into()),
            &OrcOptions::default(),
            0,
            &mut |_| Err(FaucetError::Source("shape refused".into())),
            &mut |_| Ok(()),
        )
        .unwrap_err();
        assert!(err.to_string().ends_with("shape refused"), "{err}");
    }

    /// A file cut off at the front still ends in a postscript, whose lengths
    /// then point before its start: the footer read must fail, not panic.
    #[test]
    fn a_file_whose_footer_lengths_exceed_it_is_an_error() {
        for keep in [40, 60, 120, 200] {
            let tail = ZONES[ZONES.len() - keep..].to_vec();
            let err = decode(&tail, &OrcOptions::default())
                .unwrap_err()
                .to_string();
            assert!(err.contains("orc:"), "{keep}: {err}");
        }
    }

    /// Two uncompressed stripes of 1,024 rows, writer zone `GMT`; row 1,500
    /// of `hi`, `nested`, `listed` and `mapped` holds a wall time past the
    /// nanosecond range and row 1,500 of `lo` one before it (`generate.py`).
    const EXTREMES: &[u8] = include_bytes!("../../tests/fixtures/orc/extremes.orc");
    const NULL_ROWS: usize = 293;

    fn extremes_in(zone: &[u8; 3]) -> bytes::Bytes {
        let mut bytes = EXTREMES.to_vec();
        let sites: Vec<usize> = bytes
            .windows(GMT_FIELD.len())
            .enumerate()
            .filter(|(_, w)| *w == GMT_FIELD)
            .map(|(at, _)| at)
            .collect();
        assert_eq!(sites.len(), 2, "one writer zone per stripe footer");
        for site in sites {
            bytes[site + 2..site + 5].copy_from_slice(zone);
        }
        bytes::Bytes::from(bytes)
    }

    struct Read {
        rows: usize,
        nulls: usize,
        verifiers: usize,
        outcome: Result<(), FaucetError>,
    }

    fn read_column(bytes: bytes::Bytes, column: &str, batch_size: usize) -> Read {
        let opts = OrcOptions {
            columns: Some(vec![column.into()]),
        };
        let (mut rows, mut nulls) = (0, 0);
        VERIFIER_STARTS.with(|n| n.set(0));
        let outcome = read_batches(OrcInput::Bytes(bytes), &opts, batch_size, &mut |b| {
            rows += b.num_rows();
            nulls += b.column(0).null_count();
            Ok(())
        })
        .map(|_| ());
        Read {
            rows,
            nulls,
            verifiers: VERIFIER_STARTS.with(std::cell::Cell::get),
            outcome,
        }
    }

    #[test]
    fn a_wall_time_past_the_range_fails_the_read_and_is_named() {
        let read = read_column(extremes_in(b"PRC"), "hi", 1024);
        let err = read.outcome.unwrap_err().to_string();
        assert!(err.contains("timestamp column \"hi\", row 1500"), "{err}");
        assert!(err.contains("(PRC) is outside"), "{err}");
        assert!(err.contains("would return NULL"), "{err}");
        assert_eq!(read.rows, 1024, "the failing batch is not emitted");
        assert_eq!(read.verifiers, 1);
    }

    #[test]
    fn a_wall_time_before_the_range_fails_the_read() {
        let read = read_column(extremes_in(b"EST"), "lo", 1024);
        let err = read.outcome.unwrap_err().to_string();
        assert!(err.contains("timestamp column \"lo\", row 1500"), "{err}");
        assert!(err.contains("(EST) is outside"), "{err}");
        assert!(err.contains("would return NULL"), "{err}");
        assert_eq!(read.rows, 1024);
    }

    #[test]
    fn a_lost_timestamp_inside_a_struct_a_list_or_a_map_fails_the_read() {
        for (column, path) in [
            ("nested", "\"nested.at\""),
            ("listed", "\"listed[]\""),
            ("mapped", "\"mapped{}.values\""),
        ] {
            let read = read_column(extremes_in(b"PRC"), column, 0);
            let err = read.outcome.unwrap_err().to_string();
            assert!(err.contains(path), "{column}: {err}");
            assert!(err.contains("would return NULL"), "{column}: {err}");
            assert!(err.contains("starts at row 1024"), "{column}: {err}");
            assert_eq!(read.rows, 1024, "{column}");
        }
    }

    #[test]
    fn a_duplicate_root_name_does_not_hide_a_lost_timestamp() {
        let mut bytes = extremes_in(b"PRC").to_vec();
        let duplicate = bytes
            .windows(4)
            .position(|slot| slot == b"\x1a\x02hi")
            .expect("the first timestamp root name is in the ORC footer");
        bytes[duplicate + 2..duplicate + 4].copy_from_slice(b"id");
        let read = read_column(bytes::Bytes::from(bytes), "id", 1024);
        let message = read.outcome.unwrap_err().to_string();
        assert!(
            message.contains("timestamp column \"id\", row 1500"),
            "{message}"
        );
        assert_eq!(read.rows, 1024);
    }

    #[test]
    fn nulls_the_file_holds_pass_the_check_at_every_batch_size() {
        for batch_size in [0, 1, 3, 1024, 5000] {
            let read = read_column(extremes_in(b"PRC"), "plain", batch_size);
            read.outcome.unwrap();
            assert_eq!((read.rows, read.nulls), (2048, NULL_ROWS), "{batch_size}");
            assert_eq!(read.verifiers, 1, "{batch_size}");
        }
    }

    #[test]
    fn a_zero_offset_zone_needs_no_check() {
        let read = read_column(extremes_in(b"GMT"), "plain", 1024);
        read.outcome.unwrap();
        assert_eq!(
            (read.rows, read.nulls, read.verifiers),
            (2048, NULL_ROWS, 0)
        );
        for column in ["hi", "lo"] {
            let read = read_column(extremes_in(b"GMT"), column, 1024);
            let err = read.outcome.unwrap_err().to_string();
            assert!(
                err.contains("decode error"),
                "the decoder's own error: {err}"
            );
            assert_eq!(read.verifiers, 0, "{column}");
        }
    }

    #[test]
    fn columns_without_timestamps_or_without_nulls_need_no_check() {
        let read = read_column(extremes_in(b"PRC"), "id", 1024);
        read.outcome.unwrap();
        assert_eq!((read.rows, read.verifiers), (2048, 0));
        let read = read_column(bytes::Bytes::from(zones_with(b"PRC", &[0, 1])), "at", 1024);
        read.outcome.unwrap();
        assert_eq!((read.rows, read.nulls, read.verifiers), (2048, 0, 0));
    }

    #[test]
    fn the_check_reads_through_every_container() {
        use arrow::array::{
            Decimal128Array, FixedSizeListArray, LargeListArray, TimestampNanosecondArray,
            UnionArray,
        };
        use arrow::buffer::{OffsetBuffer, ScalarBuffer};
        let ts = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let lost: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1), None]));
        let kept: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(1), Some(7)])
                .with_precision_and_scale(38, 9)
                .unwrap(),
        );
        let item = |t: &DataType| Arc::new(Field::new("item", t.clone(), true));
        let wrap = |inner: &ArrayRef, kind: u8| -> ArrayRef {
            let field = item(inner.data_type());
            match kind {
                0 => Arc::new(LargeListArray::new(
                    field,
                    OffsetBuffer::new(ScalarBuffer::from(vec![0i64, 2])),
                    inner.clone(),
                    None,
                )),
                1 => Arc::new(FixedSizeListArray::new(field, 2, inner.clone(), None)),
                _ => Arc::new(
                    UnionArray::try_new(
                        UnionFields::from_iter([(3, field)]),
                        ScalarBuffer::from(vec![3i8, 3]),
                        None,
                        vec![inner.clone()],
                    )
                    .unwrap(),
                ),
            }
        };
        for (kind, path) in [(0, "c[]"), (1, "c[]"), (2, "c<item>")] {
            let (decoded, checked) = (wrap(&lost, kind), wrap(&kept, kind));
            assert!(holds_shifted(decoded.data_type()), "{path}");
            assert_eq!(&exact(decoded.data_type()), checked.data_type(), "{path}");
            assert!(has_null_shifted(decoded.as_ref()), "{path}");
            let found = find_lost(decoded.as_ref(), checked.as_ref(), "c")
                .unwrap()
                .unwrap();
            assert_eq!((found.path.as_str(), found.slot), (path, 1));
        }
        assert!(!holds_shifted(&DataType::Int64));
        assert_eq!(exact(&ts), DataType::Decimal128(38, 9));
        let shorter: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(1)])
                .with_precision_and_scale(38, 9)
                .unwrap(),
        );
        assert!(find_lost(lost.as_ref(), shorter.as_ref(), "c").is_err());
        assert!(find_lost(lost.as_ref(), lost.as_ref(), "c").is_err());
        let other = wrap(&kept, 0);
        assert!(find_lost(wrap(&lost, 2).as_ref(), other.as_ref(), "c").is_err());
    }

    #[test]
    fn a_decoder_panic_is_an_error() {
        let err = guarded("decoding a stripe", || -> u8 { panic!("boom {}", 7) }).unwrap_err();
        let text = err.to_string();
        assert!(
            text.contains("panicked while decoding a stripe (boom 7)"),
            "{text}"
        );
        let err = guarded("x", || -> u8 { std::panic::panic_any(5u8) }).unwrap_err();
        assert!(err.to_string().contains("no message"), "{err}");
        let err = guarded("x", || -> u8 { panic!("{}", String::from("owned")) }).unwrap_err();
        assert!(err.to_string().contains("owned"), "{err}");
    }

    /// A stripe footer the file's own lengths put past its end is refused
    /// before it is read (the in-memory reader would panic on the slice).
    #[test]
    fn a_stripe_footer_outside_the_file_is_an_error() {
        struct Short(bytes::Bytes);
        impl ChunkReader for Short {
            type T = <bytes::Bytes as ChunkReader>::T;
            fn len(&self) -> u64 {
                10
            }
            fn get_read(&self, offset: u64) -> std::io::Result<Self::T> {
                self.0.get_read(offset)
            }
        }
        let whole = bytes::Bytes::from_static(ZONES);
        let builder = orc_rust::ArrowReaderBuilder::try_new(whole.clone()).unwrap();
        let err = check_writer_zones(&Short(whole.clone()), builder.file_metadata()).unwrap_err();
        assert!(err.to_string().contains("lies outside the file"), "{err}");
        check_writer_zones(&whole, builder.file_metadata()).unwrap();
    }

    /// The decoder builds the ORC epoch in the writer zone with an `unwrap`,
    /// which would panic in a zone with a gap or a repeated hour at that
    /// instant. No zone of the bundled database has one.
    #[test]
    fn no_bundled_zone_has_a_gap_or_fold_at_the_orc_epoch() {
        use chrono::TimeZone as _;
        for zone in chrono_tz::TZ_VARIANTS {
            assert!(
                zone.with_ymd_and_hms(2015, 1, 1, 0, 0, 0)
                    .single()
                    .is_some(),
                "{zone}"
            );
        }
    }

    #[test]
    fn reads_from_a_local_file() {
        let dir = tempfile::tempdir().expect("tmp");
        let path = dir.path().join("p.orc");
        std::fs::write(&path, FIXTURE).expect("write");
        let mut n = 0;
        read_batches(
            OrcInput::File(std::fs::File::open(&path).expect("open")),
            &OrcOptions::default(),
            0,
            &mut |b| {
                n += b.num_rows();
                Ok(())
            },
        )
        .expect("read");
        assert_eq!(n, 3);
    }
}
