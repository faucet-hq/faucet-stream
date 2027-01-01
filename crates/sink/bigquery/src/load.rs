//! Arrow columnar load-job helpers (#380) — Parquet encode + the BigQuery
//! `PARQUET` load-job builder.
//!
//! The columnar sink path buffers each Arrow `RecordBatch` to a self-contained
//! Parquet file, uploads it to a GCS staging bucket, and then runs a BigQuery
//! load job (`jobs.insert`) with `sourceFormat = PARQUET`. The pure pieces here
//! (Parquet encode, the `Job` builder) are unit-tested; the GCS upload + job
//! polling live in `sink.rs`.

use crate::config::BigQuerySinkConfig;
use arrow::array::RecordBatch;
use faucet_core::FaucetError;
use faucet_core::io::CallContext;
use gcp_bigquery_client::Client;
use gcp_bigquery_client::model::job::Job;
use gcp_bigquery_client::model::job_configuration::JobConfiguration;
use gcp_bigquery_client::model::job_configuration_load::JobConfigurationLoad;
use gcp_bigquery_client::model::table_reference::TableReference;
use google_cloud_storage::client::Storage;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Full columnar write: encode `batch` to Parquet, stage it on GCS, then run a
/// BigQuery `PARQUET` load job to completion. This is the sink's
/// `write_batch_columnar` body, factored out here because it is pure cloud
/// I/O (GCS staging upload + BigQuery load job) that cannot run in CI — the
/// `codecov.yml` `ignore` list excludes this file for that reason, mirroring
/// the GCS connectors.
pub async fn write_columnar(
    client: &Client,
    config: &BigQuerySinkConfig,
    gcs_store: &OnceCell<Storage>,
    batch: &RecordBatch,
) -> Result<usize, FaucetError> {
    write_columnar_in(&CallContext::new(), client, config, gcs_store, batch).await
}

/// [`write_columnar`] with every backend call made through `calls` (#880).
pub(crate) async fn write_columnar_in(
    calls: &CallContext,
    client: &Client,
    config: &BigQuerySinkConfig,
    gcs_store: &OnceCell<Storage>,
    batch: &RecordBatch,
) -> Result<usize, FaucetError> {
    if batch.num_rows() == 0 {
        return Ok(0);
    }
    let cfg = config.bulk_load.as_ref().ok_or_else(|| {
        FaucetError::Sink("BigQuery columnar write requested with no `bulk_load` config".into())
    })?;
    cfg.validate()?;

    // Parquet encode is CPU-bound — off the async runtime.
    let batch_owned = batch.clone();
    let bytes = tokio::task::spawn_blocking(move || encode_parquet(&batch_owned))
        .await
        .map_err(|e| FaucetError::Sink(format!("parquet encode task panicked: {e}")))??;

    // Build (once) the GCS client, then stage the Parquet object.
    let store: &Storage = gcs_store
        .get_or_try_init(|| async {
            if matches!(
                cfg.gcs_auth,
                faucet_common_gcs::GcsCredentials::ApplicationDefault
            ) {
                faucet_core::resolve::require_host_credentials("bigquery", "bulk_load.gcs_auth")?;
            }
            faucet_common_gcs::build_storage(&cfg.gcs_auth, cfg.storage_host.as_deref()).await
        })
        .await?;
    let prefix = if cfg.staging_prefix.is_empty() || cfg.staging_prefix.ends_with('/') {
        cfg.staging_prefix.clone()
    } else {
        format!("{}/", cfg.staging_prefix)
    };
    let key = format!("{prefix}faucet-{}.parquet", uuid::Uuid::now_v7());
    let bucket_path = format!("projects/_/buckets/{}", cfg.staging_bucket);
    let crc = faucet_common_gcs::crc32c_of_bytes(&bytes);
    crate::sink::call_once(calls, "load", async {
        store
            .write_object(bucket_path, key.clone(), bytes::Bytes::from(bytes))
            .set_content_type("application/vnd.apache.parquet")
            .with_known_crc32c(crc)
            .send_unbuffered()
            .await
            .map_err(|e| {
                FaucetError::Sink(format!(
                    "BigQuery load staging upload failed for {key}: {e}"
                ))
            })
    })
    .await?;

    // Insert + poll the load job.
    let source_uri = format!("gs://{}/{key}", cfg.staging_bucket);
    let mut job = build_load_job(
        &config.project_id,
        &config.dataset_id,
        &config.table_id,
        &source_uri,
        &cfg.write_disposition,
    );
    // The row loaders honour `create_table: false` (CREATE_NEVER); so does this.
    if let Some(load) = job.configuration.as_mut().and_then(|c| c.load.as_mut()) {
        load.create_disposition = Some(create_disposition(config).to_string());
    }
    let inserted = match crate::sink::call_once_bq(
        calls,
        "load",
        client.job().insert(&config.project_id, job),
    )
    .await
    {
        Ok(inserted) => inserted,
        Err(e) => {
            // A refusal the server stated (a 4xx other than 408 / 429) created
            // no job, so the staged object is dead weight. Anything else
            // (timeout, 5xx, a lost answer) may have started one that still
            // reads the object: it stays, and the log names it.
            if insert_refused(&e) {
                delete_staged(calls, cfg, &key).await;
            } else {
                tracing::warn!(
                    uri = %source_uri,
                    "leaving the staged load object: the jobs.insert outcome is unknown"
                );
            }
            return Err(FaucetError::Sink(format!(
                "BigQuery load jobs.insert failed: {e}"
            )));
        }
    };
    let Some(job_id) = inserted
        .job_reference
        .as_ref()
        .and_then(|r| r.job_id.clone())
    else {
        // An accepted insert with no job reference created nothing we can
        // name or cancel: the object is not referenced by any known job.
        delete_staged(calls, cfg, &key).await;
        return Err(FaucetError::Sink(
            "BigQuery load job returned no jobReference / jobId".into(),
        ));
    };
    let job_ref = inserted
        .job_reference
        .expect("a job id implies a job reference");
    let loaded = await_load_job(calls, client, config, &job_id, job_ref.location.as_deref()).await;
    match &loaded {
        Err((_, false)) => {
            tracing::warn!(
                key,
                job_id,
                "leaving the staged load object: the job may still run"
            );
        }
        _ => delete_staged(calls, cfg, &key).await,
    }
    loaded.map_err(|(e, _)| e)?;

    tracing::info!(
        table = %format!("{}.{}.{}", config.project_id, config.dataset_id, config.table_id),
        rows = batch.num_rows(),
        uri = %source_uri,
        "BigQuery columnar Parquet load job complete"
    );
    Ok(batch.num_rows())
}

/// Best-effort removal of a staged Parquet object once its load job has
/// finished (SQL-100); a failure only warns, the rows are already loaded.
/// Whether a failed `jobs.insert` was refused by the server (so no job exists):
/// a 4xx response other than 408 (timeout) and 429 (throttle).
fn insert_refused(e: &gcp_bigquery_client::error::BQError) -> bool {
    matches!(
        e,
        gcp_bigquery_client::error::BQError::ResponseError { error }
            if (400..500).contains(&error.error.code) && error.error.code != 408 && error.error.code != 429
    )
}

async fn delete_staged(calls: &CallContext, cfg: &crate::config::BigQueryLoadConfig, key: &str) {
    let control =
        match faucet_common_gcs::build_storage_control(&cfg.gcs_auth, cfg.storage_host.as_deref())
            .await
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(key, error = %e, "could not delete staged BigQuery load object");
                return;
            }
        };
    if let Err(e) = crate::sink::call_once(calls, "load", async {
        control
            .delete_object()
            .set_bucket(format!("projects/_/buckets/{}", cfg.staging_bucket))
            .set_object(key.to_string())
            .send()
            .await
            .map_err(|e| FaucetError::Sink(e.to_string()))
    })
    .await
    {
        tracing::warn!(key, error = %e, "could not delete staged BigQuery load object");
    }
}

/// Bucket-free columnar write (#635): encode `batch` to Parquet and POST it
/// straight to BigQuery's media-upload endpoint as a `multipart` load job.
///
/// The GCS-staged [`write_columnar`] needs a `bulk_load` bucket, which is real
/// operational friction — a bucket to create, grant, and garbage-collect — for
/// a file that exists only to be read once, immediately, by the load job that
/// follows it. Uploading the bytes with the job removes the bucket from the
/// picture entirely, exactly as the NDJSON byte path (#633) does.
///
/// `multipart` rather than `resumable`: a Parquet file is produced whole, in
/// memory, per batch, so there is no incremental stream to feed — and the
/// resumable machinery here is built around a gzip encoder that must not touch
/// Parquet bytes. Batch size is what bounds the body; a very large batch is
/// what `bulk_load` staging remains for.
pub async fn write_columnar_media(
    client: &Client,
    config: &BigQuerySinkConfig,
    upload_base: &str,
    token: &str,
    table_id: &str,
    write_disposition: &str,
    batch: &RecordBatch,
) -> Result<usize, FaucetError> {
    write_columnar_media_with_schema(
        client,
        config,
        upload_base,
        token,
        table_id,
        write_disposition,
        None,
        batch,
    )
    .await
}

/// [`write_columnar_media`] with an explicit load-job `schema`. A truncating
/// load passes the existing table's schema, so the refresh keeps its types,
/// modes and descriptions instead of taking the Parquet file's (SQL-35).
#[allow(clippy::too_many_arguments)]
pub async fn write_columnar_media_with_schema(
    client: &Client,
    config: &BigQuerySinkConfig,
    upload_base: &str,
    token: &str,
    table_id: &str,
    write_disposition: &str,
    schema: Option<serde_json::Value>,
    batch: &RecordBatch,
) -> Result<usize, FaucetError> {
    write_columnar_media_in(
        &CallContext::new(),
        client,
        config,
        upload_base,
        token,
        table_id,
        write_disposition,
        schema,
        batch,
    )
    .await
}

/// [`write_columnar_media_with_schema`] with every backend call made through
/// `calls` (#880).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_columnar_media_in(
    calls: &CallContext,
    client: &Client,
    config: &BigQuerySinkConfig,
    upload_base: &str,
    token: &str,
    table_id: &str,
    write_disposition: &str,
    schema: Option<serde_json::Value>,
    batch: &RecordBatch,
) -> Result<usize, FaucetError> {
    if batch.num_rows() == 0 {
        return Ok(0);
    }
    // Parquet encode is CPU-bound — off the async runtime.
    let batch_owned = batch.clone();
    let media = tokio::task::spawn_blocking(move || encode_parquet(&batch_owned))
        .await
        .map_err(|e| FaucetError::Sink(format!("parquet encode task panicked: {e}")))??;

    let mut job_json = serde_json::json!({
        "configuration": {
            "load": {
                "sourceFormat": "PARQUET",
                "writeDisposition": write_disposition,
                "createDisposition": create_disposition(config),
                "destinationTable": {
                    "projectId": config.project_id,
                    "datasetId": config.dataset_id,
                    "tableId": table_id,
                },
            }
        }
    });
    if let Some(schema) = schema {
        // A truncating load keeps the existing table's schema (SQL-35).
        job_json["configuration"]["load"]["schema"] = schema;
    }
    let job_json = job_json.to_string();

    // Reuse the sink's multipart framing rather than hand-rolling a second
    // copy — the same "one escaper, one convention" rule #654 M14 was about.
    let boundary = crate::sink::media_boundary(&media);
    let body = crate::sink::build_multipart_related(&boundary, &job_json, &media);
    let url = format!(
        "{upload_base}/upload/bigquery/v2/projects/{}/jobs?uploadType=multipart",
        config.project_id
    );
    let http = crate::sink::upload_client()?;
    let (status, text) = crate::sink::call_once(calls, "load", async {
        let resp = http
            .post(&url)
            .bearer_auth(token)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/related; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .map_err(|e| FaucetError::Sink(format!("BigQuery Parquet media upload failed: {e}")))?;
        let status = resp.status();
        Ok((status, resp.text().await.unwrap_or_default()))
    })
    .await?;
    if !status.is_success() {
        return Err(FaucetError::Sink(format!(
            "BigQuery Parquet media upload returned HTTP {status}: {text}"
        )));
    }
    // A load job returns 200 with the job resource; the job itself can still
    // fail later, so poll it rather than trusting the upload's status code.
    let job: Value = serde_json::from_str(&text)
        .map_err(|e| FaucetError::Sink(format!("BigQuery media upload returned non-JSON: {e}")))?;
    let job_id = job["jobReference"]["jobId"].as_str().ok_or_else(|| {
        FaucetError::Sink("BigQuery media load job returned no jobReference.jobId".into())
    })?;
    let location = job["jobReference"]["location"].as_str();
    await_load_job(calls, client, config, job_id, location)
        .await
        .map_err(|(e, _)| e)?;

    tracing::info!(
        table = %format!("{}.{}.{table_id}", config.project_id, config.dataset_id),
        rows = batch.num_rows(),
        bytes = media.len(),
        disposition = write_disposition,
        "BigQuery bucket-free Parquet load job complete"
    );
    Ok(batch.num_rows())
}

/// The `createDisposition` of every load job this sink starts: `CREATE_NEVER`
/// when `create_table` is off (a load must not create the table the config says
/// already exists), `CREATE_IF_NEEDED` otherwise. One function for the staged,
/// the media-upload and (through `apply_create_disposition`) the row loaders.
pub(crate) fn create_disposition(config: &BigQuerySinkConfig) -> &'static str {
    if config.create_table {
        "CREATE_IF_NEEDED"
    } else {
        "CREATE_NEVER"
    }
}

/// Poll a load job by id until it reports `DONE`, mapping a runtime
/// `status.error_result` to `Err` (a failed job still returns HTTP 200 with the
/// error in the body — the trap `await_query_complete` also guards). The
/// error's flag is `false` only when the job timed out and may still be
/// running.
async fn await_load_job(
    calls: &CallContext,
    client: &Client,
    config: &BigQuerySinkConfig,
    job_id: &str,
    location: Option<&str>,
) -> Result<(), (FaucetError, bool)> {
    let started = std::time::Instant::now();
    loop {
        let target = faucet_common_bigquery::raw::RawTarget {
            creds: &config.auth,
            host: config.upload_base_url.as_deref(),
        };
        let job = crate::sink::call_once(calls, "job", async {
            faucet_common_bigquery::raw::tolerant_get_job(
                client,
                target,
                &config.project_id,
                job_id,
                location,
            )
            .await
            .map_err(|e| FaucetError::Sink(format!("BigQuery load jobs.get failed: {e}")))
        })
        .await
        // A `jobs.get` that failed says nothing about the job: it was accepted
        // and may still be reading the staged object, which must stay.
        .map_err(|e| (e, false))?;
        let status = job.status.ok_or_else(|| {
            (
                FaucetError::Sink("BigQuery load job returned no status; cannot confirm".into()),
                false,
            )
        })?;
        if let Some(err) = status.error_result {
            return Err((
                FaucetError::Sink(format!("BigQuery load job {job_id} failed: {err}")),
                true,
            ));
        }
        if status.state.as_deref() == Some("DONE") {
            return Ok(());
        }
        if crate::sink::job_timed_out(config.job_timeout, started) {
            match crate::sink::cancel_timed_out_job(calls, client, config, "load", job_id, location)
                .await
            {
                crate::sink::CancelOutcome::Succeeded => continue,
                crate::sink::CancelOutcome::Failed { error, terminal } => {
                    return Err((error, terminal));
                }
            }
        }
        calls
            .wait(Duration::from_millis(500))
            .await
            .map_err(|e| (e, false))?;
    }
}

/// Encode one Arrow `RecordBatch` as a self-contained ZSTD-compressed Parquet
/// file in memory. Mirrors the S3/GCS sinks' `encode_parquet`.
pub fn encode_parquet(batch: &RecordBatch) -> Result<Vec<u8>, FaucetError> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut buf: Vec<u8> = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
            .map_err(|e| FaucetError::Sink(format!("parquet writer init failed: {e}")))?;
        writer
            .write(batch)
            .map_err(|e| FaucetError::Sink(format!("parquet write failed: {e}")))?;
        writer
            .close()
            .map_err(|e| FaucetError::Sink(format!("parquet finalize failed: {e}")))?;
    }
    Ok(buf)
}

/// Build a BigQuery `PARQUET` load `Job` that loads `source_uri` (a `gs://…`
/// object) into the fully-qualified destination table. Pure.
pub fn build_load_job(
    project_id: &str,
    dataset_id: &str,
    table_id: &str,
    source_uri: &str,
    write_disposition: &str,
) -> Job {
    let load = JobConfigurationLoad {
        source_uris: Some(vec![source_uri.to_string()]),
        source_format: Some("PARQUET".to_string()),
        write_disposition: Some(write_disposition.to_string()),
        create_disposition: Some("CREATE_IF_NEEDED".to_string()),
        destination_table: Some(TableReference::new(project_id, dataset_id, table_id)),
        ..Default::default()
    };
    Job {
        configuration: Some(JobConfiguration {
            load: Some(load),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn load_job_sets_parquet_source_and_destination() {
        let job = build_load_job(
            "proj",
            "ds",
            "events",
            "gs://bucket/faucet-bq-load/x.parquet",
            "WRITE_APPEND",
        );
        let load = job.configuration.unwrap().load.unwrap();
        assert_eq!(load.source_format.as_deref(), Some("PARQUET"));
        assert_eq!(load.write_disposition.as_deref(), Some("WRITE_APPEND"));
        assert_eq!(
            load.source_uris.as_deref(),
            Some(["gs://bucket/faucet-bq-load/x.parquet".to_string()].as_slice())
        );
        let dest = load.destination_table.unwrap();
        assert_eq!(dest.project_id, "proj");
        assert_eq!(dest.dataset_id, "ds");
        assert_eq!(dest.table_id, "events");
    }

    #[test]
    fn encode_parquet_roundtrips_a_batch() {
        use arrow::array::StringArray;
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec!["a", "b"]))])
            .unwrap();
        let bytes = encode_parquet(&batch).unwrap();
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    }

    #[test]
    fn the_create_disposition_follows_create_table() {
        let mut cfg = BigQuerySinkConfig::new(
            "p",
            "d",
            "t",
            faucet_common_bigquery::BigQueryCredentials::ApplicationDefault,
        );
        assert_eq!(create_disposition(&cfg), "CREATE_IF_NEEDED");
        cfg.create_table = false;
        assert_eq!(create_disposition(&cfg), "CREATE_NEVER");
    }

    #[test]
    fn only_a_stated_4xx_refusal_means_no_job_exists() {
        use gcp_bigquery_client::error::{BQError, NestedResponseError, ResponseError};
        let resp = |code: i64| BQError::ResponseError {
            error: ResponseError {
                error: NestedResponseError {
                    code,
                    errors: vec![],
                    message: "m".into(),
                    status: String::new(),
                },
            },
        };
        assert!(insert_refused(&resp(400)));
        assert!(insert_refused(&resp(403)));
        assert!(insert_refused(&resp(404)));
        for ambiguous in [408, 429, 500, 503] {
            assert!(!insert_refused(&resp(ambiguous)), "{ambiguous}");
        }
        assert!(!insert_refused(&BQError::NoToken));
    }
}
