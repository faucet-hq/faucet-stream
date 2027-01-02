//! Iceberg writer pipeline: `RecordBatch` → Parquet data files → `Vec<DataFile>`.
//!
//! `TableWriter` wraps a `DataFileWriter` for a loaded Iceberg table, or, for a
//! partitioned table, a fan-out writer that splits each batch by the table's
//! default partition spec and keeps one data-file writer per partition.
//! File rollover at `target_file_size_mb` is handled internally by the
//! `RollingFileWriterBuilder`; callers just call `write(batch).await` and
//! `close().await` when done.
//!
//! ## Compression
//!
//! `compression_from_str` maps the user-facing string (`"snappy"`, `"zstd"`,
//! `"gzip"`, `"lz4"`, `"none"`) to `parquet::basic::Compression`. An
//! unrecognised string returns `FaucetError::Config`.

use arrow::record_batch::RecordBatch;
use faucet_core::FaucetError;
use iceberg::arrow::RecordBatchPartitionSplitter;
use iceberg::spec::{DataFile, DataFileFormat, PartitionKey, Struct};
use iceberg::table::Table;
use iceberg::writer::CurrentFileStatus;
use iceberg::writer::IcebergWriter;
use iceberg::writer::IcebergWriterBuilder;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::collections::HashMap;
use uuid::Uuid;

// ── Compression mapping ───────────────────────────────────────────────────────

/// Map a compression string to a `parquet::basic::Compression` variant.
///
/// Recognised values (case-insensitive): `"snappy"`, `"zstd"`, `"gzip"`,
/// `"lz4"`, `"none"`. Any unrecognised value returns
/// `FaucetError::Config` with a clear message.
pub(crate) fn compression_from_str(s: &str) -> Result<Compression, FaucetError> {
    match s.to_ascii_lowercase().as_str() {
        "snappy" => Ok(Compression::SNAPPY),
        "zstd" => Ok(Compression::ZSTD(Default::default())),
        "gzip" => Ok(Compression::GZIP(Default::default())),
        "lz4" => Ok(Compression::LZ4),
        "none" | "uncompressed" => Ok(Compression::UNCOMPRESSED),
        other => Err(FaucetError::Config(format!(
            "iceberg: unknown parquet compression codec {other:?}; \
             expected one of: snappy, zstd, gzip, lz4, none"
        ))),
    }
}

// ── TableWriter ───────────────────────────────────────────────────────────────

/// Wraps an Iceberg `DataFileWriter` for a loaded table.
///
/// File rollover at `target_file_size_mb` is handled by the
/// `RollingFileWriterBuilder` passed at construction time; callers write
/// one `RecordBatch` per `write()` call and collect all `DataFile`s from
/// `close()`.
pub(crate) struct TableWriter {
    inner: Inner,
}

type DataBuilder =
    DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

enum Inner {
    Unpartitioned(Box<dyn IcebergWriter>),
    Partitioned(Box<Partitioned>),
}

type DataWriter = <DataBuilder as IcebergWriterBuilder>::R;

/// One open partition writer and the bytes it currently holds for its open file.
struct OpenWriter {
    writer: DataWriter,
    bytes: u64,
}

/// A partitioned table's writers: one per partition, bounded by the bytes their
/// open files hold (the encoded row groups in progress plus what was handed to
/// the object writer; it falls when a file rolls and when a writer is closed). Past `max_bytes` the largest writer is closed into `finished`
/// (its files wait for the commit like any rolled file) and a later row of its
/// partition opens a new file.
struct Partitioned {
    builder: DataBuilder,
    open: HashMap<Struct, OpenWriter>,
    finished: Vec<DataFile>,
    splitter: RecordBatchPartitionSplitter,
    open_bytes: u64,
    max_bytes: u64,
    evictions: u64,
}

impl Partitioned {
    async fn write(&mut self, key: PartitionKey, part: RecordBatch) -> Result<(), iceberg::Error> {
        if !self.open.contains_key(key.data()) {
            let writer = self.builder.build(Some(key.clone())).await?;
            self.open
                .insert(key.data().clone(), OpenWriter { writer, bytes: 0 });
        }
        let slot = self
            .open
            .get_mut(key.data())
            .expect("the writer was opened above");
        slot.writer.write(part).await?;
        // What the writer holds now, not what was ever handed in: the rolling
        // writer resets it to the new file's size when it rolls.
        let now = slot.writer.current_written_size() as u64;
        self.open_bytes = self.open_bytes.saturating_sub(slot.bytes) + now;
        slot.bytes = now;
        self.enforce_bound().await
    }

    /// Close the largest writers until the open bytes fit the bound. A single
    /// writer is never closed for size alone: the rolling writer bounds a file.
    async fn enforce_bound(&mut self) -> Result<(), iceberg::Error> {
        while self.open_bytes > self.max_bytes && self.open.len() > 1 {
            let Some(largest) = self
                .open
                .iter()
                .max_by_key(|(_, w)| w.bytes)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            let Some(mut w) = self.open.remove(&largest) else {
                break;
            };
            self.open_bytes = self.open_bytes.saturating_sub(w.bytes);
            self.finished.extend(w.writer.close().await?);
            self.evictions += 1;
            if self.evictions == 1 {
                tracing::warn!(
                    open_partitions = self.open.len() + 1,
                    max_buffered_write_mb = self.max_bytes / (1024 * 1024),
                    "iceberg: the open partition writers passed `max_buffered_write_mb`; the \
                     largest is closed early, so this write produces more, smaller data files. \
                     Raise the bound, or write fewer partitions per flush"
                );
            }
            metrics_evictions();
        }
        Ok(())
    }
}

fn metrics_evictions() {
    metrics::counter!("faucet_sink_iceberg_writer_evictions_total").increment(1);
}

impl TableWriter {
    /// Build a writer for `table` using the given compression + target size.
    pub(crate) async fn new(
        table: &Table,
        compression: Compression,
        target_file_size_mb: u64,
        max_buffered_bytes: u64,
    ) -> Result<Self, FaucetError> {
        let loc_gen = DefaultLocationGenerator::new(table.metadata())
            .map_err(|e| FaucetError::Sink(format!("iceberg: location generator failed: {e}")))?;

        // Include a per-writer UUID suffix so that each `TableWriter` instance
        // produces uniquely-named files (e.g. `part-00000-<uuid>.parquet`).
        // Without this, successive writers all generate `part-00000.parquet`
        // and the second `fast_append` commit is rejected by the iceberg SDK
        // with "Cannot add files that are already referenced by table".
        let writer_id = Uuid::new_v4();
        let name_gen = DefaultFileNameGenerator::new(
            "part".to_string(),
            Some(writer_id.to_string()),
            DataFileFormat::Parquet,
        );

        let props = WriterProperties::builder()
            .set_compression(compression)
            .build();

        // `ParquetWriterBuilder::new` takes an iceberg `SchemaRef`, NOT an
        // Arrow `SchemaRef`. The iceberg 0.11.0 API uses the table's current
        // schema as returned by `Table::metadata().current_schema()`.
        let parquet_builder =
            ParquetWriterBuilder::new(props, table.metadata().current_schema().clone());

        let target_bytes = (target_file_size_mb as usize).saturating_mul(1024 * 1024);

        let rolling = RollingFileWriterBuilder::new(
            parquet_builder,
            target_bytes,
            table.file_io().clone(),
            loc_gen,
            name_gen,
        );

        let builder = DataFileWriterBuilder::new(rolling);
        let spec = table.metadata().default_partition_spec();
        let inner = if spec.is_unpartitioned() {
            let key = PartitionKey::new(
                spec.as_ref().clone(),
                table.metadata().current_schema().clone(),
                Struct::empty(),
            );
            let writer = builder
                .build(Some(key))
                .await
                .map_err(|e| FaucetError::Sink(format!("iceberg: failed to open writer: {e}")))?;
            Inner::Unpartitioned(Box::new(writer))
        } else {
            let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(
                table.metadata().current_schema().clone(),
                spec.clone(),
            )
            .map_err(|e| {
                FaucetError::Sink(format!(
                    "iceberg: cannot compute the table's partition values: {e}"
                ))
            })?;
            Inner::Partitioned(Box::new(Partitioned {
                builder,
                open: HashMap::new(),
                finished: Vec::new(),
                splitter,
                open_bytes: 0,
                max_bytes: max_buffered_bytes.max(1),
                evictions: 0,
            }))
        };

        Ok(Self { inner })
    }

    /// Write a single `RecordBatch` to the underlying Parquet data file(s).
    ///
    /// File rollover at the configured target size is handled internally by the
    /// `RollingFileWriterBuilder`; callers do not need to manage it.
    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<(), FaucetError> {
        let failed = |e: iceberg::Error| FaucetError::Sink(format!("iceberg: write failed: {e}"));
        match &mut self.inner {
            Inner::Unpartitioned(writer) => writer.write(batch).await.map_err(failed),
            Inner::Partitioned(p) => {
                for (key, part) in p.splitter.split(&batch).map_err(failed)? {
                    p.write(key, part).await.map_err(failed)?;
                }
                Ok(())
            }
        }
    }

    /// Finalise all open Parquet files and return the accumulated `DataFile`s
    /// that must be committed in a `fast_append` transaction.
    pub(crate) async fn close(self) -> Result<Vec<DataFile>, FaucetError> {
        let failed = |e: iceberg::Error| FaucetError::Sink(format!("iceberg: close failed: {e}"));
        match self.inner {
            Inner::Unpartitioned(mut writer) => writer.close().await.map_err(failed),
            Inner::Partitioned(mut p) => {
                let mut files = std::mem::take(&mut p.finished);
                for (_, mut w) in std::mem::take(&mut p.open) {
                    files.extend(w.writer.close().await.map_err(failed)?);
                }
                Ok(files)
            }
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compression_snappy() {
        assert!(matches!(
            compression_from_str("snappy").unwrap(),
            Compression::SNAPPY
        ));
    }

    #[test]
    fn compression_zstd() {
        assert!(matches!(
            compression_from_str("zstd").unwrap(),
            Compression::ZSTD(_)
        ));
    }

    #[test]
    fn compression_gzip() {
        assert!(matches!(
            compression_from_str("gzip").unwrap(),
            Compression::GZIP(_)
        ));
    }

    #[test]
    fn compression_lz4() {
        assert!(matches!(
            compression_from_str("lz4").unwrap(),
            Compression::LZ4
        ));
    }

    #[test]
    fn compression_none() {
        assert!(matches!(
            compression_from_str("none").unwrap(),
            Compression::UNCOMPRESSED
        ));
    }

    #[test]
    fn compression_uncompressed_alias() {
        assert!(matches!(
            compression_from_str("uncompressed").unwrap(),
            Compression::UNCOMPRESSED
        ));
    }

    #[test]
    fn compression_case_insensitive() {
        assert!(matches!(
            compression_from_str("SNAPPY").unwrap(),
            Compression::SNAPPY
        ));
        assert!(matches!(
            compression_from_str("Zstd").unwrap(),
            Compression::ZSTD(_)
        ));
    }

    #[test]
    fn compression_unknown_returns_config_error() {
        let err = compression_from_str("brotli").unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
        let msg = err.to_string();
        assert!(
            msg.contains("brotli"),
            "error should name the unknown codec: {msg}"
        );
    }

    #[test]
    fn compression_empty_returns_config_error() {
        let err = compression_from_str("").unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }
}
