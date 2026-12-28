//! Multi-file decoding of the self-describing container formats — Avro and
//! ORC (#719).
//!
//! A connector reading a prefix or a directory decodes many files into one
//! stream, so their shapes must agree. [`ContainerDecoder`] holds that rule in
//! one place, keyed on the first file it decodes:
//!
//! - **Avro** — the configured reader schema, or else the first file's writer
//!   schema, is the reader schema for every file. A later file written with an
//!   evolved schema is resolved against it (fields it lacks take their
//!   defaults); a file that cannot be resolved fails with an error naming both
//!   files. Without a configured schema, a later file that adds fields at any
//!   depth fails before decoding its records if the reader could discard them.
//! - **ORC** — the first file's (projected) Arrow schema is the reference; a
//!   file whose schema differs fails with an error naming both files.
//!
//! Decoding is synchronous. From async code use the `*_offloaded` methods,
//! which run it on a blocking thread; both [`FileInput`] variants stream
//! rather than materialize the decoded rows.

#![cfg_attr(
    not(any(feature = "file-format-avro", feature = "file-format-orc")),
    allow(unreachable_code, unused_variables, dead_code)
)]

use super::{FileFormat, FormatOptions};
use crate::error::FaucetError;
use serde_json::Value;

#[cfg(feature = "file-format-avro")]
mod avro_schema;

/// Where one container file's bytes come from.
#[derive(Debug)]
pub enum FileInput {
    /// A local file — decoded incrementally (Avro block by block, ORC stripe
    /// by stripe), so the records held at once are one chunk, not the file.
    File(std::fs::File),
    /// A whole object already in memory (object stores).
    Bytes(Vec<u8>),
}

#[derive(Debug)]
enum Anchor {
    #[cfg(feature = "file-format-avro")]
    Avro(apache_avro::Schema),
    #[cfg(feature = "file-format-orc")]
    Orc(arrow::datatypes::SchemaRef),
}

/// Decodes a sequence of Avro or ORC files against one shape.
#[derive(Debug)]
pub struct ContainerDecoder {
    format: FileFormat,
    #[cfg(feature = "file-format-orc")]
    opts: FormatOptions,
    #[cfg(feature = "file-format-avro")]
    configured: bool,
    anchor: Option<(String, Anchor)>,
    max_decoded_bytes: u64,
}

impl ContainerDecoder {
    /// A decoder for `format`, which must be [`FileFormat::Avro`] or
    /// [`FileFormat::Orc`] in a build with the matching feature.
    pub fn new(format: FileFormat, opts: &FormatOptions) -> Result<Self, FaucetError> {
        let anchor: Option<(String, Anchor)> = match format {
            #[cfg(feature = "file-format-avro")]
            FileFormat::Avro => opts
                .avro
                .parsed_schema()?
                .map(|s| ("avro.schema".to_string(), Anchor::Avro(s))),
            #[cfg(feature = "file-format-orc")]
            FileFormat::Orc => None,
            #[cfg(not(feature = "file-format-avro"))]
            FileFormat::Avro => return Err(super::missing_feature(format, "file-format-avro")),
            #[cfg(not(feature = "file-format-orc"))]
            FileFormat::Orc => return Err(super::missing_feature(format, "file-format-orc")),
            other => {
                return Err(FaucetError::Config(format!(
                    "ContainerDecoder handles avro and orc, not `{}`",
                    other.as_str()
                )));
            }
        };
        Ok(Self {
            format,
            #[cfg(feature = "file-format-orc")]
            opts: opts.clone(),
            #[cfg(feature = "file-format-avro")]
            configured: anchor.is_some(),
            anchor,
            max_decoded_bytes: super::budget::MAX_DEFAULT_DECODED_BYTES,
        })
    }

    /// Refuse a file whose records, per chunk or batch (the whole file for
    /// [`decode_all`](Self::decode_all)), decode to more than `bytes` (see
    /// [`DecodeBudget`](super::DecodeBudget)). Default 16 GiB.
    pub fn with_max_decoded_bytes(mut self, bytes: u64) -> Self {
        self.max_decoded_bytes = bytes;
        self
    }

    /// The format this decoder reads.
    pub fn format(&self) -> FileFormat {
        self.format
    }

    /// Decode one whole file into its records.
    pub fn decode_all(&mut self, name: &str, input: FileInput) -> Result<Vec<Value>, FaucetError> {
        let mut out = Vec::new();
        self.records(name, input, 0, &mut |c| {
            out.extend(c);
            Ok(())
        })?;
        Ok(out)
    }

    /// [`decode_all`](Self::decode_all) on a blocking thread, so a large
    /// object does not stall an async worker (CORE-34). Takes and returns the
    /// decoder because the decode runs on another thread.
    pub async fn decode_all_offloaded(
        mut self,
        name: String,
        input: FileInput,
    ) -> Result<(Self, Vec<Value>), FaucetError> {
        let counter = crate::fidelity::NonFiniteCounter::current();
        tokio::task::spawn_blocking(move || {
            crate::fidelity::propagate(&counter, || {
                let rows = self.decode_all(&name, input)?;
                Ok((self, rows))
            })
        })
        .await
        .map_err(|e| FaucetError::Source(format!("container decode task failed: {e}")))?
    }

    /// Decode one input on a blocking thread with a two-chunk output queue.
    /// Drain the output and finish the read before decoding the next input.
    pub fn records_offloaded(
        self,
        name: String,
        input: FileInput,
        chunk: usize,
    ) -> ContainerRead<Vec<Value>> {
        self.spawn_decode(move |decoder, send| decoder.records(&name, input, chunk, send))
    }

    fn spawn_decode<T: Send + 'static>(
        mut self,
        work: impl FnOnce(
            &mut Self,
            &mut dyn FnMut(T) -> Result<(), FaucetError>,
        ) -> Result<(), FaucetError>
        + Send
        + 'static,
    ) -> ContainerRead<T> {
        let (tx, rx) = tokio::sync::mpsc::channel(2);
        let counter = crate::fidelity::NonFiniteCounter::current();
        let task = tokio::task::spawn_blocking(move || {
            crate::fidelity::propagate(&counter, || {
                work(&mut self, &mut |item| {
                    tx.blocking_send(item).map_err(|_| {
                        FaucetError::Source("container decode consumer went away".into())
                    })
                })?;
                Ok(self)
            })
        });
        ContainerRead { rx, task }
    }

    /// [`decode_batches`](Self::decode_batches) on a blocking thread.
    #[cfg(feature = "arrow")]
    #[allow(clippy::type_complexity)]
    pub async fn decode_batches_offloaded(
        mut self,
        name: String,
        input: FileInput,
        batch_size: usize,
    ) -> Result<(Self, Vec<arrow::array::RecordBatch>), FaucetError> {
        tokio::task::spawn_blocking(move || {
            let (_, batches) = self.decode_batches(&name, input, batch_size)?;
            Ok((self, batches))
        })
        .await
        .map_err(|e| FaucetError::Source(format!("container decode task failed: {e}")))?
    }

    /// Decode one whole file into Arrow batches of at most `batch_size` rows.
    #[cfg(feature = "arrow")]
    pub fn decode_batches(
        &mut self,
        name: &str,
        input: FileInput,
        batch_size: usize,
    ) -> Result<(arrow::datatypes::SchemaRef, Vec<arrow::array::RecordBatch>), FaucetError> {
        let mut out = Vec::new();
        let schema = self.batches(name, input, batch_size, &mut |b| {
            out.push(b);
            Ok(())
        })?;
        Ok((schema, out))
    }

    /// Decode one file's records in chunks of `chunk` (`0` = the whole file
    /// as one chunk), calling `f` per chunk.
    pub fn records(
        &mut self,
        name: &str,
        input: FileInput,
        chunk: usize,
        f: &mut dyn FnMut(Vec<Value>) -> Result<(), FaucetError>,
    ) -> Result<(), FaucetError> {
        let chunk = if chunk == 0 { usize::MAX } else { chunk };
        match self.format {
            #[cfg(feature = "file-format-avro")]
            FileFormat::Avro => {
                let reader_schema = self.avro_reader_schema();
                let check = self.avro_writer_check();
                let result = with_reader(input, |r| {
                    super::avro::read_records_checked(
                        r,
                        reader_schema.as_ref(),
                        check.as_deref(),
                        chunk,
                        self.max_decoded_bytes,
                        f,
                    )
                });
                drop(check);
                self.finish_avro(name, reader_schema, result)
            }
            #[cfg(feature = "file-format-orc")]
            FileFormat::Orc => {
                let batch = if chunk == usize::MAX { 0 } else { chunk };
                let mut pending: Vec<Value> = Vec::new();
                let mut budget = super::DecodeBudget::new(self.max_decoded_bytes);
                self.orc_read(name, input, batch, &mut |b| {
                    let rows = crate::columnar::record_batch_to_values(&b)?;
                    if chunk != usize::MAX {
                        budget.reset();
                    }
                    for row in &rows {
                        budget.charge_value(row, "an orc batch")?;
                    }
                    if chunk == usize::MAX {
                        pending.extend(rows);
                        Ok(())
                    } else {
                        f(rows)
                    }
                })?;
                if !pending.is_empty() {
                    f(pending)?;
                }
                Ok(())
            }
            _ => unreachable!("rejected in new()"),
        }
    }

    /// Decode one file as Arrow batches of at most `batch_size` rows (`0` =
    /// the reader's natural size), calling `f` per batch. Returns the file's
    /// Arrow schema, identical for every file this decoder accepts.
    #[cfg(feature = "arrow")]
    pub fn batches(
        &mut self,
        name: &str,
        input: FileInput,
        batch_size: usize,
        f: &mut dyn FnMut(arrow::array::RecordBatch) -> Result<(), FaucetError>,
    ) -> Result<arrow::datatypes::SchemaRef, FaucetError> {
        match self.format {
            #[cfg(feature = "file-format-avro")]
            FileFormat::Avro => {
                let reader_schema = self.avro_reader_schema();
                let check = self.avro_writer_check();
                let result = with_reader(input, |r| {
                    super::avro::read_batches_checked(
                        r,
                        reader_schema.as_ref(),
                        check.as_deref(),
                        batch_size,
                        self.max_decoded_bytes,
                        f,
                    )
                });
                let arrow = result.as_ref().ok().map(|(_, a)| a.clone());
                drop(check);
                self.finish_avro(name, reader_schema, result.map(|(s, _)| s))?;
                Ok(arrow.expect("finish_avro succeeded only on Ok"))
            }
            #[cfg(feature = "file-format-orc")]
            FileFormat::Orc => {
                let mut budget = super::DecodeBudget::new(self.max_decoded_bytes);
                self.orc_read(name, input, batch_size, &mut |batch| {
                    budget.reset();
                    budget.charge(
                        crate::columnar::batch_slice_bytes(&batch),
                        "an orc Arrow batch",
                    )?;
                    f(batch)
                })
            }
            _ => unreachable!("rejected in new()"),
        }
    }

    #[cfg(feature = "file-format-avro")]
    fn avro_reader_schema(&self) -> Option<apache_avro::Schema> {
        match &self.anchor {
            Some((_, Anchor::Avro(s))) => Some(s.clone()),
            _ => None,
        }
    }

    #[cfg(feature = "file-format-avro")]
    #[allow(clippy::type_complexity)]
    fn avro_writer_check(&self) -> Option<Box<super::avro::WriterCheck<'_>>> {
        if self.configured {
            return None;
        }
        let Some((_, Anchor::Avro(anchor))) = &self.anchor else {
            return None;
        };
        Some(Box::new(move |writer| avro_schema::check(writer, anchor)))
    }

    #[cfg(feature = "file-format-avro")]
    fn finish_avro(
        &mut self,
        name: &str,
        reader_schema: Option<apache_avro::Schema>,
        result: Result<apache_avro::Schema, FaucetError>,
    ) -> Result<(), FaucetError> {
        match (result, &self.anchor) {
            (Ok(schema), None) => {
                self.anchor = Some((name.to_string(), Anchor::Avro(schema)));
                Ok(())
            }
            (Ok(_), Some(_)) => Ok(()),
            (Err(e), Some((first, _)))
                if reader_schema.is_some() && !super::budget::is_exceeded(&e) =>
            {
                let against = if self.configured {
                    "the configured `avro.schema`".to_string()
                } else {
                    format!("'{first}' (the first file's schema)")
                };
                Err(FaucetError::Source(format!(
                    "avro schema of '{name}' cannot be resolved against {against}: {e}"
                )))
            }
            (Err(e), _) => Err(FaucetError::Source(format!("'{name}': {e}"))),
        }
    }

    #[cfg(feature = "file-format-orc")]
    fn orc_read(
        &mut self,
        name: &str,
        input: FileInput,
        batch_size: usize,
        f: &mut dyn FnMut(arrow::array::RecordBatch) -> Result<(), FaucetError>,
    ) -> Result<arrow::datatypes::SchemaRef, FaucetError> {
        let input = match input {
            FileInput::File(file) => super::orc::OrcInput::File(file),
            FileInput::Bytes(b) => super::orc::OrcInput::Bytes(bytes::Bytes::from(b)),
        };
        let reference = match &self.anchor {
            Some((first, Anchor::Orc(s))) => Some((first.clone(), s.clone())),
            _ => None,
        };
        let mut check = |schema: &arrow::datatypes::SchemaRef| -> Result<(), FaucetError> {
            match &reference {
                Some((first, reference)) if !same_shape(reference, schema) => {
                    Err(schema_conflict(name, first, reference, schema))
                }
                _ => Ok(()),
            }
        };
        let schema =
            super::orc::read_batches_checked(input, &self.opts.orc, batch_size, &mut check, f)
                .map_err(|e| prefix(name, e))?;
        if self.anchor.is_none() {
            self.anchor = Some((name.to_string(), Anchor::Orc(schema.clone())));
        }
        Ok(schema)
    }
}

/// Output and completion of a single blocking container decode.
pub struct ContainerRead<T> {
    rx: tokio::sync::mpsc::Receiver<T>,
    task: tokio::task::JoinHandle<Result<ContainerDecoder, FaucetError>>,
}

impl<T> ContainerRead<T> {
    /// Read the next chunk. After the channel closes, call [`Self::finish`]
    /// to check for decode errors and recover the decoder.
    pub async fn next_chunk(&mut self) -> Option<T> {
        self.rx.recv().await
    }

    /// Join the worker and return the decoder on success.
    pub async fn finish(self) -> Result<ContainerDecoder, FaucetError> {
        drop(self.rx);
        self.task
            .await
            .map_err(|e| FaucetError::Source(format!("container decode task failed: {e}")))?
    }
}

/// The columnar page stream for a list of container objects: fetch each with
/// an ordered `concurrency`-wide look-ahead, decode in listing order, and
/// yield one [`ColumnarPage`](crate::columnar::ColumnarPage) per non-empty
/// batch. The shared body of every object-store source's `stream_batches`
/// for Avro and ORC.
#[cfg(feature = "arrow")]
pub fn columnar_pages<'a, F, Fut>(
    names: Vec<String>,
    concurrency: usize,
    mut decoder: ContainerDecoder,
    batch_size: usize,
    fetch: F,
) -> std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<crate::columnar::ColumnarPage, FaucetError>> + Send + 'a>,
>
where
    F: Fn(String) -> Fut + Send + Sync + 'a,
    Fut: std::future::Future<Output = Result<Vec<u8>, FaucetError>> + Send + 'a,
{
    use futures::StreamExt as _;
    Box::pin(async_stream::try_stream! {
        let fetch = &fetch;
        let mut fetched = futures::stream::iter(names)
            .map(|name| async move {
                let body = fetch(name.clone()).await;
                (name, body)
            })
            .buffered(concurrency.max(1));
        while let Some((name, body)) = fetched.next().await {
            let input = FileInput::Bytes(body?);
            let mut read = decoder.spawn_decode(move |decoder, send| {
                decoder.batches(&name, input, batch_size, send).map(|_| ())
            });
            while let Some(batch) = read.next_chunk().await {
                if batch.num_rows() != 0 {
                    yield crate::columnar::ColumnarPage::new(batch, None);
                }
            }
            decoder = read.finish().await?;
        }
    })
}

#[cfg(feature = "file-format-avro")]
fn with_reader<T>(
    input: FileInput,
    f: impl FnOnce(&mut dyn std::io::Read) -> Result<T, FaucetError>,
) -> Result<T, FaucetError> {
    match input {
        FileInput::File(file) => f(&mut std::io::BufReader::new(file)),
        FileInput::Bytes(b) => f(&mut &b[..]),
    }
}

#[cfg(feature = "file-format-orc")]
fn prefix(name: &str, e: FaucetError) -> FaucetError {
    match e {
        FaucetError::Source(m) if !m.starts_with('\'') => {
            FaucetError::Source(format!("'{name}': {m}"))
        }
        other => other,
    }
}

/// Whether two schemas carry the same columns: names and types in order.
/// Nullability and metadata are not shape — a writer marking a column
/// nullable in one file and not in the next still produces the same rows.
#[cfg(feature = "arrow")]
pub fn same_shape(a: &arrow::datatypes::Schema, b: &arrow::datatypes::Schema) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields().iter())
            .all(|(x, y)| x.name() == y.name() && same_type(x.data_type(), y.data_type()))
}

/// Type equality that ignores the nullability and metadata of nested fields
/// (and the name of a list or map entry), as [`same_shape`] does at the top.
#[cfg(feature = "arrow")]
fn same_type(a: &arrow::datatypes::DataType, b: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as D;
    match (a, b) {
        (D::List(x), D::List(y))
        | (D::LargeList(x), D::LargeList(y))
        | (D::ListView(x), D::ListView(y))
        | (D::LargeListView(x), D::LargeListView(y)) => same_type(x.data_type(), y.data_type()),
        (D::FixedSizeList(x, n), D::FixedSizeList(y, m)) => {
            n == m && same_type(x.data_type(), y.data_type())
        }
        (D::Map(x, sx), D::Map(y, sy)) => sx == sy && same_type(x.data_type(), y.data_type()),
        (D::Struct(x), D::Struct(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|(f, g)| f.name() == g.name() && same_type(f.data_type(), g.data_type()))
        }
        (D::Dictionary(kx, vx), D::Dictionary(ky, vy)) => kx == ky && same_type(vx, vy),
        _ => a == b,
    }
}

/// The error for two files whose shapes disagree, naming both and the first
/// field that differs.
#[cfg(feature = "arrow")]
pub fn schema_conflict(
    file: &str,
    first: &str,
    reference: &arrow::datatypes::Schema,
    schema: &arrow::datatypes::Schema,
) -> FaucetError {
    let detail = reference
        .fields()
        .iter()
        .zip(schema.fields().iter())
        .find(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
        .map(|(a, b)| {
            format!(
                "field `{}` ({}) vs `{}` ({})",
                a.name(),
                a.data_type(),
                b.name(),
                b.data_type()
            )
        })
        .unwrap_or_else(|| {
            format!(
                "{} vs {} fields",
                reference.fields().len(),
                schema.fields().len()
            )
        });
    FaucetError::Source(format!(
        "schema of '{file}' conflicts with '{first}' (the first file's schema): {detail}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "file-format-avro")]
    use serde_json::json;

    #[cfg(feature = "arrow")]
    #[test]
    fn same_shape_ignores_nested_nullability_and_entry_names() {
        use arrow::datatypes::{DataType, Field, Fields, Schema};
        use std::sync::Arc;
        let list = |name: &str, nullable: bool| {
            DataType::List(Arc::new(Field::new(name, DataType::Utf8, nullable)))
        };
        let strukt = |nullable: bool| {
            DataType::Struct(Fields::from(vec![Field::new(
                "x",
                DataType::Int64,
                nullable,
            )]))
        };
        let a = Schema::new(vec![
            Field::new("tags", list("item", true), true),
            Field::new("s", strukt(true), true),
        ]);
        let b = Schema::new(vec![
            Field::new("tags", list("element", false), false),
            Field::new("s", strukt(false), true),
        ]);
        assert!(same_shape(&a, &b));
        let c = Schema::new(vec![
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            Field::new("s", strukt(true), true),
        ]);
        assert!(!same_shape(&a, &c), "a different leaf type is a conflict");
        let d = Schema::new(vec![
            Field::new("tags", list("item", true), true),
            Field::new(
                "s",
                DataType::Struct(Fields::from(vec![Field::new("y", DataType::Int64, true)])),
                true,
            ),
        ]);
        assert!(!same_shape(&a, &d), "a renamed struct field is a conflict");
    }

    #[cfg(feature = "file-format-avro")]
    fn avro(records: &[Value]) -> Vec<u8> {
        super::super::avro::encode(records, &Default::default()).expect("encode")
    }

    #[cfg(all(feature = "file-format-avro", feature = "arrow"))]
    #[tokio::test]
    async fn columnar_pages_decode_in_listing_order() {
        use futures::StreamExt as _;
        let bodies: std::collections::HashMap<String, Vec<u8>> = [
            ("a".to_string(), avro(&[json!({"id": 1}), json!({"id": 2})])),
            ("b".to_string(), avro(&[json!({"id": 3})])),
        ]
        .into_iter()
        .collect();
        let decoder = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        let pages: Vec<_> = columnar_pages(
            vec!["a".into(), "b".into(), "missing".into()],
            2,
            decoder,
            1,
            |n| {
                let body = bodies.get(&n).cloned();
                async move { body.ok_or_else(|| FaucetError::Source(format!("no {n}"))) }
            },
        )
        .collect()
        .await;
        assert_eq!(pages.len(), 4);
        let rows: Vec<_> = pages[..3]
            .iter()
            .flat_map(|page| {
                crate::columnar::record_batch_to_values(&page.as_ref().unwrap().batch).unwrap()
            })
            .collect();
        assert_eq!(rows, [json!({"id": 1}), json!({"id": 2}), json!({"id": 3})]);
        assert!(pages[3].as_ref().is_err());
    }

    #[cfg(all(feature = "file-format-avro", feature = "arrow"))]
    #[tokio::test]
    async fn offloaded_decodes_keep_the_anchor() {
        let d = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        let (d, rows) = d
            .decode_all_offloaded("a".into(), FileInput::Bytes(avro(&[json!({"id": 1})])))
            .await
            .unwrap();
        assert_eq!(rows, vec![json!({"id": 1})]);
        let (d, batches) = d
            .decode_batches_offloaded("b".into(), FileInput::Bytes(avro(&[json!({"id": 2})])), 0)
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
        let err = d
            .decode_all_offloaded(
                "c".into(),
                FileInput::Bytes(avro(&[json!({"id": 1, "z": 1})])),
            )
            .await
            .expect_err("anchored on a");
        assert!(err.to_string().contains("`z`"), "{err}");
    }

    #[cfg(feature = "file-format-orc")]
    #[tokio::test]
    async fn columnar_orc_zero_batch_size_budgets_natural_batches() {
        use futures::StreamExt as _;
        const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/zones.orc");
        let mut opts = FormatOptions::default();
        opts.orc.columns = Some(vec!["id".into()]);
        for limit in [8191, 8192] {
            let decoder = ContainerDecoder::new(FileFormat::Orc, &opts)
                .unwrap()
                .with_max_decoded_bytes(limit);
            let mut pages = columnar_pages(vec!["zones.orc".into()], 1, decoder, 0, |_| async {
                Ok(FIXTURE.to_vec())
            });
            if limit == 8191 {
                let err = pages.next().await.unwrap().unwrap_err().to_string();
                assert!(
                    err.contains("zones.orc") && err.contains("max_decoded_bytes"),
                    "{err}"
                );
            } else {
                for _ in 0..2 {
                    assert_eq!(pages.next().await.unwrap().unwrap().num_rows(), 1024);
                }
            }
            assert!(pages.next().await.is_none());
        }
    }

    #[cfg(feature = "file-format-orc")]
    #[tokio::test]
    async fn container_worker_delivers_while_decoding_and_stops_on_drop() {
        const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/zones.orc");
        let mut opts = FormatOptions::default();
        opts.orc.columns = Some(vec!["id".into()]);
        let d = ContainerDecoder::new(FileFormat::Orc, &opts).unwrap();
        let input = FileInput::Bytes(FIXTURE.to_vec());
        let (queued, blocked) = tokio::sync::oneshot::channel();
        let mut read = d.spawn_decode(move |decoder, send| {
            let mut queued = Some(queued);
            let mut count = 0;
            decoder.records("zones.orc", input, 1, &mut |rows| {
                count += 1;
                if count == 3 {
                    queued.take().unwrap().send(()).unwrap();
                }
                send(rows)
            })
        });
        let timeout = std::time::Duration::from_secs(10);
        tokio::time::timeout(timeout, blocked)
            .await
            .unwrap()
            .unwrap();
        assert!(!read.task.is_finished());
        assert_eq!(
            read.next_chunk().await.unwrap(),
            vec![serde_json::json!({"id": 0})]
        );
        let ContainerRead { rx, task } = read;
        drop(rx);
        let err = tokio::time::timeout(timeout, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            err.to_string().contains("decode consumer went away"),
            "{err}"
        );
    }

    #[cfg(feature = "file-format-orc")]
    #[tokio::test]
    async fn container_worker_reports_a_late_budget_error_and_keeps_whole_object_mode() {
        const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/people.orc");
        let input = || FileInput::Bytes(FIXTURE.to_vec());
        let decoder = |limit| {
            let mut opts = FormatOptions::default();
            opts.orc.columns = Some(vec!["name".into()]);
            ContainerDecoder::new(FileFormat::Orc, &opts)
                .unwrap()
                .with_max_decoded_bytes(limit)
        };
        let rows = decoder(u64::MAX).decode_all("people.orc", input()).unwrap();
        let first_size = super::super::budget::decoded_size(&rows[0]);
        let mut read = decoder(first_size).records_offloaded("people.orc".into(), input(), 1);
        assert_eq!(read.next_chunk().await.unwrap(), vec![rows[0].clone()]);
        assert!(read.next_chunk().await.is_none());
        let err = read.finish().await.unwrap_err().to_string();
        assert!(
            err.contains("people.orc") && err.contains("max_decoded_bytes"),
            "{err}"
        );

        let max_row = rows
            .iter()
            .map(super::super::budget::decoded_size)
            .max()
            .unwrap();
        let (_, whole) = decoder(u64::MAX)
            .decode_all_offloaded("people.orc".into(), input())
            .await
            .unwrap();
        assert_eq!(whole, rows);
        let err = decoder(max_row)
            .decode_all_offloaded("people.orc".into(), input())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("max_decoded_bytes"), "{err}");
    }

    #[cfg(feature = "file-format-avro")]
    #[tokio::test]
    async fn container_worker_counts_non_finite_values_in_the_calling_run() {
        use apache_avro::{Schema, Writer, types::Value as AvroValue};
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"Reading","fields":[{"name":"value","type":"double"}]}"#,
        )
        .unwrap();
        let mut writer = Writer::new(&schema, Vec::new()).unwrap();
        writer
            .append_value(AvroValue::Record(vec![(
                "value".into(),
                AvroValue::Double(f64::NAN),
            )]))
            .unwrap();
        let input = FileInput::Bytes(writer.into_inner().unwrap());
        let counter = crate::fidelity::NonFiniteCounter::new();
        counter
            .scope(async {
                let mut read = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default())
                    .unwrap()
                    .records_offloaded("reading.avro".into(), input, 1);
                assert_eq!(
                    read.next_chunk().await.unwrap(),
                    vec![json!({"value": null})]
                );
                assert!(read.next_chunk().await.is_none());
                read.finish().await.unwrap();
            })
            .await;
        assert_eq!(counter.count(), 1);
    }

    #[test]
    fn only_container_formats_are_accepted() {
        let err =
            ContainerDecoder::new(FileFormat::Csv, &FormatOptions::default()).expect_err("csv");
        assert!(err.to_string().contains("avro and orc"), "{err}");
    }

    #[cfg(feature = "file-format-avro")]
    #[test]
    fn later_avro_files_resolve_against_the_first() {
        let mut d = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        assert_eq!(d.format(), FileFormat::Avro);
        let mut rows = Vec::new();
        d.records(
            "a.avro",
            FileInput::Bytes(avro(&[json!({"id": 1, "x": "a"})])),
            0,
            &mut |c| {
                rows.extend(c);
                Ok(())
            },
        )
        .unwrap();
        // A later file that adds a field would lose it: refused, naming it,
        // before any of its rows are emitted (CORE-38).
        let wider = avro(&[json!({"id": 2, "x": "b", "extra": true})]);
        let err = d
            .records("b.avro", FileInput::Bytes(wider), 1, &mut |c| {
                rows.extend(c);
                Ok(())
            })
            .expect_err("added field");
        let msg = err.to_string();
        assert!(msg.contains("b.avro") && msg.contains("`extra`"), "{msg}");
        // A file with a subset of the fields still resolves.
        d.records(
            "b2.avro",
            FileInput::Bytes(avro(&[json!({"id": 2, "x": "b"})])),
            1,
            &mut |c| {
                rows.extend(c);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![json!({"id": 1, "x": "a"}), json!({"id": 2, "x": "b"})]
        );
        let err = d
            .records(
                "c.avro",
                FileInput::Bytes(avro(&[json!({"id": "text"})])),
                0,
                &mut |_| Ok(()),
            )
            .expect_err("conflict");
        let msg = err.to_string();
        assert!(msg.contains("c.avro") && msg.contains("a.avro"), "{msg}");
    }

    #[cfg(feature = "file-format-avro")]
    #[test]
    fn inferred_avro_rejects_nested_fields_before_emitting() {
        let first = avro(&[json!({"items": [{"id": 1}]})]);
        let later = avro(&[json!({"items": [{"id": 2, "extra": "present"}]})]);

        let mut rows = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        rows.decode_all("first.avro", FileInput::Bytes(first.clone()))
            .unwrap();
        let error = rows
            .records(
                "later.avro",
                FileInput::Bytes(later.clone()),
                1,
                &mut |_| panic!("emitted a projected row"),
            )
            .unwrap_err();
        let message = error.to_string();
        for expected in ["first.avro", "later.avro", "items[].extra", "avro.schema"] {
            assert!(message.contains(expected), "{message}");
        }

        #[cfg(feature = "arrow")]
        {
            let mut batches =
                ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
            batches
                .decode_batches("first.avro", FileInput::Bytes(first), 1)
                .unwrap();
            let error = batches
                .batches("later.avro", FileInput::Bytes(later), 1, &mut |_| {
                    panic!("emitted a projected batch")
                })
                .unwrap_err();
            assert_eq!(error.to_string(), message);
        }
    }

    #[cfg(feature = "file-format-avro")]
    #[test]
    fn an_explicit_avro_reader_can_project_nested_fields() {
        let opts = FormatOptions {
            avro: super::super::AvroOptions {
                schema: Some(json!({
                    "type": "record", "name": "faucet_record",
                    "fields": [{
                        "name": "items",
                        "type": {"type": "array", "items": {
                            "type": "record", "name": "item",
                            "fields": [{"name": "id", "type": "long"}]
                        }}
                    }]
                })),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut decoder = ContainerDecoder::new(FileFormat::Avro, &opts).unwrap();
        let rows = decoder
            .decode_all(
                "project.avro",
                FileInput::Bytes(avro(&[json!({"items": [{"id": 1, "extra": true}]})])),
            )
            .unwrap();
        assert_eq!(rows, vec![json!({"items": [{"id": 1}]})]);
    }

    #[cfg(feature = "file-format-avro")]
    #[test]
    fn named_avro_references_are_decoded_in_writer_field_order() {
        let encode = |order: [&str; 2], row: Value| {
            let schema = json!({
                "type": "record", "name": "Root",
                "fields": [
                    {"name": "head", "type": {"type": "record", "name": "Node", "fields": [
                        {"name": order[0], "type": "long"},
                        {"name": order[1], "type": "long"}
                    ]}},
                    {"name": "tail", "type": "Node"}
                ]
            });
            super::super::avro::encode(
                &[row],
                &super::super::AvroOptions {
                    schema: Some(schema),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let first = json!({"head": {"a": 1, "b": 2}, "tail": {"a": 3, "b": 4}});
        let later = json!({"head": {"a": 5, "b": 6}, "tail": {"a": 7, "b": 8}});
        let old = encode(["a", "b"], first.clone());
        let new = encode(["b", "a"], later.clone());
        let mut decoder =
            ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        assert_eq!(
            decoder
                .decode_all("first.avro", FileInput::Bytes(old))
                .unwrap(),
            vec![first]
        );
        assert_eq!(
            decoder
                .decode_all("later.avro", FileInput::Bytes(new.clone()))
                .unwrap(),
            vec![later.clone()]
        );
        #[cfg(feature = "arrow")]
        {
            let (_, batches) = decoder
                .decode_batches("later.avro", FileInput::Bytes(new), 1)
                .unwrap();
            assert_eq!(
                crate::columnar::record_batch_to_values(&batches[0]).unwrap(),
                vec![later]
            );
        }
    }

    #[cfg(feature = "file-format-avro")]
    #[test]
    fn a_configured_reader_schema_is_named_in_conflicts() {
        let opts = FormatOptions {
            avro: super::super::AvroOptions {
                schema: Some(
                    json!({"type": "record", "name": "faucet_record", "fields": [
                        {"name": "id", "type": "long"}
                    ]}),
                ),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut d = ContainerDecoder::new(FileFormat::Avro, &opts).unwrap();
        let err = d
            .records(
                "x.avro",
                FileInput::Bytes(avro(&[json!({"other": 1})])),
                0,
                &mut |_| Ok(()),
            )
            .expect_err("unresolvable");
        assert!(err.to_string().contains("configured"), "{err}");
        let err = d
            .records("y.avro", FileInput::Bytes(b"junk".to_vec()), 0, &mut |_| {
                Ok(())
            })
            .expect_err("junk");
        assert!(err.to_string().contains("y.avro"), "{err}");
    }

    #[cfg(all(feature = "file-format-avro", feature = "arrow"))]
    #[test]
    fn avro_batches_and_local_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.avro");
        std::fs::write(&path, avro(&[json!({"id": 1}), json!({"id": 2})])).unwrap();
        let mut d = ContainerDecoder::new(FileFormat::Avro, &FormatOptions::default()).unwrap();
        let mut n = 0;
        let schema = d
            .batches(
                "a.avro",
                FileInput::File(std::fs::File::open(&path).unwrap()),
                1,
                &mut |b| {
                    n += b.num_rows();
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(n, 2);
        assert_eq!(schema.field(0).name(), "id");
    }

    #[cfg(feature = "file-format-orc")]
    #[test]
    fn orc_records_are_charged_per_chunk() {
        const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/people.orc");
        let mut whole = Vec::new();
        ContainerDecoder::new(FileFormat::Orc, &FormatOptions::default())
            .unwrap()
            .records("a.orc", FileInput::Bytes(FIXTURE.to_vec()), 0, &mut |c| {
                whole.extend(c);
                Ok(())
            })
            .unwrap();
        let one = super::super::budget::decoded_size(&whole[0]);
        let all: u64 = whole.iter().map(super::super::budget::decoded_size).sum();
        let mut tight = ContainerDecoder::new(FileFormat::Orc, &FormatOptions::default())
            .unwrap()
            .with_max_decoded_bytes(all - 1);
        let err = tight
            .records("a.orc", FileInput::Bytes(FIXTURE.to_vec()), 0, &mut |_| {
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("max_decoded_bytes"), "{err}");
        let mut rows = 0;
        ContainerDecoder::new(FileFormat::Orc, &FormatOptions::default())
            .unwrap()
            .with_max_decoded_bytes(one + one / 2)
            .records("a.orc", FileInput::Bytes(FIXTURE.to_vec()), 1, &mut |c| {
                rows += c.len();
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, 3);
    }

    /// #1119: a stripe written in a time zone the reader does not know fails
    /// the file by name, with no rows of it emitted.
    #[cfg(feature = "file-format-orc")]
    #[test]
    fn an_orc_file_with_an_unknown_writer_zone_is_refused_by_name() {
        const ZONES: &[u8] = include_bytes!("../../tests/fixtures/orc/zones.orc");
        let mut bad = ZONES.to_vec();
        let at = bad
            .windows(5)
            .rposition(|w| w == [0x1a, 0x03, b'G', b'M', b'T'])
            .expect("a writer zone");
        bad[at + 2..at + 5].copy_from_slice(b"Q0Q");
        let mut d = ContainerDecoder::new(FileFormat::Orc, &FormatOptions::default()).unwrap();
        let mut rows = 0;
        let err = d
            .records("events/part-7.orc", FileInput::Bytes(bad), 100, &mut |c| {
                rows += c.len();
                Ok(())
            })
            .unwrap_err()
            .to_string();
        assert!(err.contains("'events/part-7.orc': orc: stripe 1"), "{err}");
        assert!(err.contains(r#""Q0Q""#), "{err}");
        assert_eq!(rows, 0);
    }

    #[cfg(feature = "file-format-orc")]
    #[test]
    fn orc_files_must_share_a_schema() {
        const FIXTURE: &[u8] = include_bytes!("../../tests/fixtures/orc/people.orc");
        let mut d = ContainerDecoder::new(FileFormat::Orc, &FormatOptions::default()).unwrap();
        let mut rows = Vec::new();
        d.records("a.orc", FileInput::Bytes(FIXTURE.to_vec()), 0, &mut |c| {
            rows.extend(c);
            Ok(())
        })
        .unwrap();
        assert_eq!(rows.len(), 3);
        let mut chunks = 0;
        d.records("b.orc", FileInput::Bytes(FIXTURE.to_vec()), 2, &mut |_| {
            chunks += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(chunks, 2);
        let mut projected = ContainerDecoder::new(
            FileFormat::Orc,
            &FormatOptions {
                orc: super::super::OrcOptions {
                    columns: Some(vec!["id".into()]),
                },
                ..Default::default()
            },
        )
        .unwrap();
        let s = projected
            .batches("p.orc", FileInput::Bytes(FIXTURE.to_vec()), 0, &mut |_| {
                Ok(())
            })
            .unwrap();
        // A second decoder anchored on the full schema refuses the projected one.
        let full = d.anchor.as_ref().map(|(_, a)| match a {
            Anchor::Orc(s) => s.clone(),
            #[allow(unreachable_patterns)]
            _ => unreachable!(),
        });
        let err = schema_conflict("p.orc", "a.orc", &full.unwrap(), &s);
        assert!(err.to_string().contains("p.orc") && err.to_string().contains("a.orc"));
        d.anchor = Some(("a.orc".into(), Anchor::Orc(s)));
        let err = d
            .records("c.orc", FileInput::Bytes(FIXTURE.to_vec()), 0, &mut |_| {
                Ok(())
            })
            .expect_err("conflict");
        assert!(err.to_string().contains("c.orc"), "{err}");
        let err = d
            .records("d.orc", FileInput::Bytes(b"junk".to_vec()), 0, &mut |_| {
                Ok(())
            })
            .expect_err("junk");
        assert!(err.to_string().contains("d.orc"), "{err}");
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn schema_conflict_reports_a_field_count_difference() {
        use arrow::datatypes::{DataType, Field, Schema};
        let a = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
        let b = Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("y", DataType::Int64, true),
        ]);
        let msg = schema_conflict("b", "a", &a, &b).to_string();
        assert!(msg.contains("1 vs 2"), "{msg}");
    }
}
