use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use chrono::{DateTime, NaiveDate, Utc};
use faucet_core::fidelity::{self, TimePrecision};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use sqlx_core::{connection::Connection, query::query, row::Row, value::ValueRef};
use sqlx_postgres::{PgConnection, PgRow, Postgres};
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::sync::Arc;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const PAGE: usize = 65_536;
const TEXT_COLUMNS: [&str; 6] = [
    "amount",
    "short_text",
    "long_text",
    "happened_at",
    "happened_on",
    "payload",
];
const INT_COLUMNS: [&str; 4] = ["id", "small_value", "int_value", "big_value"];

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn schema() -> SchemaRef {
    let fields = INT_COLUMNS
        .map(|name| Field::new(name, DataType::Int64, true))
        .into_iter()
        .chain(TEXT_COLUMNS.map(|name| Field::new(name, DataType::Utf8, true)))
        .chain([
            Field::new("ratio", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
        ]);
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

#[derive(Default)]
struct Page {
    ints: [Int64Builder; 4],
    texts: [StringBuilder; 6],
    ratio: Float64Builder,
    active: BooleanBuilder,
}

impl Page {
    fn push(&mut self, row: &PgRow) -> Result<()> {
        self.ints[0].append_value(row.try_get::<i64, _>("id")?);
        self.ints[1].append_value(i64::from(row.try_get::<i16, _>("small_value")?));
        self.ints[2].append_value(i64::from(row.try_get::<i32, _>("int_value")?));
        self.ints[3].append_value(row.try_get::<i64, _>("big_value")?);
        let amount = row.try_get_raw("amount")?;
        if amount.is_null() {
            self.texts[0].append_null();
        } else {
            let rendered = fidelity::decimal_from_pg_numeric(amount.as_bytes()?)
                .ok_or("benchmark amount is not a valid PostgreSQL numeric")?;
            self.texts[0].append_option(rendered.as_str());
        }
        self.texts[1].append_option(row.try_get::<Option<&str>, _>("short_text")?);
        self.texts[2].append_option(row.try_get::<Option<&str>, _>("long_text")?);
        let happened_at: DateTime<Utc> = row.try_get("happened_at")?;
        let happened_on: NaiveDate = row.try_get("happened_on")?;
        let timestamp = fidelity::timestamp(&happened_at, TimePrecision::Micros);
        let date = fidelity::date(&happened_on);
        self.texts[3].append_option(timestamp.as_str());
        self.texts[4].append_option(date.as_str());
        self.texts[5].append_option(row.try_get::<Option<&str>, _>("payload")?);
        self.ratio
            .append_option(fidelity::float64(row.try_get("ratio")?).as_f64());
        self.active.append_value(row.try_get("active")?);
        Ok(())
    }

    fn finish(&mut self, schema: &SchemaRef) -> Result<RecordBatch> {
        let columns = self
            .ints
            .iter_mut()
            .map(|builder| Arc::new(builder.finish()) as ArrayRef)
            .chain(
                self.texts
                    .iter_mut()
                    .map(|builder| Arc::new(builder.finish()) as ArrayRef),
            )
            .chain([
                Arc::new(self.ratio.finish()) as ArrayRef,
                Arc::new(self.active.finish()) as ArrayRef,
            ]);
        Ok(RecordBatch::try_new(schema.clone(), columns.collect())?)
    }
}

async fn copy(query_file: &str, output: &str) -> Result<()> {
    let statement = std::fs::read_to_string(query_file)?;
    let mut connection = PgConnection::connect(&std::env::var("FAUCET_BENCH_PG_URL")?).await?;
    let mut rows = query::<Postgres>(&statement).fetch(&mut connection);
    let schema = schema();
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(output)?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_row_count(Some(PAGE))
        .build();
    let mut writer = ArrowWriter::try_new(&mut file, schema.clone(), Some(properties))?;
    let mut page = Page::default();
    let mut count = 0;
    while let Some(row) = rows.try_next().await? {
        page.push(&row)?;
        count += 1;
        if count % PAGE == 0 {
            writer.write(&page.finish(&schema)?)?;
        }
    }
    if count % PAGE != 0 {
        writer.write(&page.finish(&schema)?)?;
    }
    writer.close()?;
    file.sync_all()?;
    println!("{count} rows written");
    Ok(())
}

fn compare(left_path: &str, right_path: &str) -> Result<()> {
    let left = ParquetRecordBatchReaderBuilder::try_new(File::open(left_path)?)?;
    let right = ParquetRecordBatchReaderBuilder::try_new(File::open(right_path)?)?;
    let left_schema = left.schema().clone();
    let right_schema = right.schema().clone();
    if left_schema.fields().len() != right_schema.fields().len() {
        return Err("different column counts".into());
    }
    let mut indices = Vec::new();
    for left_field in left_schema.fields() {
        let index = right_schema.index_of(left_field.name())?;
        let right_field = right_schema.field(index);
        if left_field.as_ref() != right_field {
            return Err(format!(
                "field mismatch for {}: {left_field:?} vs {right_field:?}",
                left_field.name()
            )
            .into());
        }
        indices.push(index);
    }
    let mut left = left.with_batch_size(PAGE).build()?;
    let mut right = right.with_batch_size(PAGE).build()?;
    let mut a = left.next().transpose()?;
    let mut b = right.next().transpose()?;
    let (mut a_offset, mut b_offset, mut rows) = (0, 0, 0);
    while let (Some(a_batch), Some(b_batch)) = (&a, &b) {
        let len = (a_batch.num_rows() - a_offset).min(b_batch.num_rows() - b_offset);
        for (i, &j) in indices.iter().enumerate() {
            let a_values = a_batch.column(i).slice(a_offset, len);
            let b_values = b_batch.column(j).slice(b_offset, len);
            if a_values.as_ref() != b_values.as_ref() {
                let offset = (0..len)
                    .find(|&index| {
                        a_values.slice(index, 1).as_ref() != b_values.slice(index, 1).as_ref()
                    })
                    .unwrap_or(0);
                return Err(format!(
                    "value mismatch in {} at row {}",
                    left_schema.field(i).name(),
                    rows + offset
                )
                .into());
            }
        }
        rows += len;
        a_offset += len;
        b_offset += len;
        if a_offset == a_batch.num_rows() {
            a = left.next().transpose()?;
            a_offset = 0;
        }
        if b_offset == b_batch.num_rows() {
            b = right.next().transpose()?;
            b_offset = 0;
        }
    }
    if a.is_some() || b.is_some() {
        return Err(format!("different row counts after {rows} matching rows").into());
    }
    println!(
        "{rows} identical rows, fields match by name, identical column order = {}",
        left_schema.fields() == right_schema.fields()
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [command, query, output] if command == "copy" => copy(query, output).await,
        [command, left, right] if command == "compare" => compare(left, right),
        _ => Err("usage: probe copy QUERY_FILE OUTPUT | probe compare LEFT RIGHT".into()),
    }
}
