//! Best-effort cancellation of a BigQuery job that a read no longer needs.
//!
//! A `jobs.query` that is polled past its `poll_timeout`, or whose reader went
//! away (run cancel, shutdown, a consumer that stopped early), keeps running
//! and billing on the server unless it is cancelled. [`JobGuard`] holds the job
//! while it is unfinished: [`JobGuard::cancel`] awaits a bounded cancel,
//! [`JobGuard::finish`] disarms it once the query completed, and dropping an
//! armed guard spawns one detached cancel.

use faucet_core::io::CallContext;
use gcp_bigquery_client::Client;
use std::time::Duration;

/// Bound of one cancel request, separate from the run's own context (which
/// may be the thing that ran out).
pub const CANCEL_TIMEOUT: Duration = Duration::from_secs(10);

/// Request `jobs.cancel` for `job_id` under a fresh, separately bounded
/// context (no retry). `Ok(())` means the request was accepted (the job may
/// take a moment to stop); the error text says why it was not.
pub async fn cancel_job(
    client: &Client,
    project_id: &str,
    job_id: &str,
    location: Option<&str>,
) -> Result<(), String> {
    let calls = CallContext::new()
        .without_retry()
        .with_roundtrip_metering(false)
        .with_timeout(CANCEL_TIMEOUT);
    calls
        .call_once("job", async {
            client
                .job()
                .cancel_job(project_id, job_id, location)
                .await
                .map(|_| ())
                .map_err(|e| faucet_core::FaucetError::Source(e.to_string()))
        })
        .await
        .map_err(|e| e.to_string())
}

/// An unfinished BigQuery job. Cancels it when [`cancel`](Self::cancel) is
/// awaited, or when dropped while still armed.
pub struct JobGuard {
    client: Client,
    project_id: String,
    job_id: String,
    location: Option<String>,
    armed: bool,
}

impl JobGuard {
    /// Arm a guard for `job_id`.
    pub fn new(
        client: Client,
        project_id: impl Into<String>,
        job_id: impl Into<String>,
        location: Option<String>,
    ) -> Self {
        Self {
            client,
            project_id: project_id.into(),
            job_id: job_id.into(),
            location,
            armed: true,
        }
    }

    /// The query finished (or its results are being read): never cancel it.
    pub fn finish(&mut self) {
        self.armed = false;
    }

    /// Whether the guard would cancel the job if dropped.
    pub fn is_armed(&self) -> bool {
        self.armed
    }

    /// Cancel now, waiting (bounded) for the request. Returns a sentence for an
    /// error message: `job cancelled`, or why it could not be.
    pub async fn cancel(&mut self) -> String {
        if !self.armed {
            return "job already finished".into();
        }
        self.armed = false;
        match cancel_job(
            &self.client,
            &self.project_id,
            &self.job_id,
            self.location.as_deref(),
        )
        .await
        {
            Ok(()) => "job cancelled".into(),
            Err(e) => {
                tracing::warn!(job_id = %self.job_id, error = %e, "BigQuery jobs.cancel failed");
                format!("cancel failed ({e}), the job may still run")
            }
        }
    }
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // No runtime (a synchronous drop): nothing can be sent.
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (client, project, job, location) = (
            self.client.clone(),
            std::mem::take(&mut self.project_id),
            std::mem::take(&mut self.job_id),
            self.location.take(),
        );
        handle.spawn(async move {
            if let Err(e) = cancel_job(&client, &project, &job, location.as_deref()).await {
                tracing::warn!(job_id = %job, error = %e, "BigQuery jobs.cancel on drop failed");
            }
        });
    }
}
