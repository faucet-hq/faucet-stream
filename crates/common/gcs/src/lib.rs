#![cfg_attr(docsrs, feature(doc_cfg))]

//! Shared GCS credential and client construction for faucet source and
//! sink connectors.

mod backend;
mod checksum;
mod json_control;
mod resume;

pub use backend::{GcsBackend, GcsBackendBuilder, MAX_REWRITE_CALLS};
pub use checksum::{crc32c_of_bytes, open_with_crc32c};
pub use resume::{BodyResume, DEFAULT_BODY_RESUME_ATTEMPTS};

use faucet_core::FaucetError;
use google_cloud_storage::client::{Storage, StorageControl};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Credential source for a GCS client.
///
/// Serializes as `{ type: <method>, config: { … } }` (adjacent tagging,
/// snake_case discriminators) — the consistent auth wire shape shared by
/// every faucet connector:
/// `{ type: service_account_json_file, config: { path: "/run/secrets/sa.json" } }`.
#[derive(Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum GcsCredentials {
    /// Path to a service-account JSON key file on disk.
    ServiceAccountJsonFile {
        /// Local path of the service-account JSON key file.
        #[schemars(extend("x-faucet-resource" = "path"))]
        path: String,
    },
    /// Service-account JSON key as an inline string. Useful for
    /// environment-variable injection via `${env:GCP_SA_JSON}` in CLI
    /// configs.
    ServiceAccountJsonInline {
        /// The full text of the service-account JSON key.
        json: String,
    },
    /// Application Default Credentials — honours
    /// `GOOGLE_APPLICATION_CREDENTIALS`, gcloud user creds, and the
    /// GCE/GKE metadata server, in that order.
    #[default]
    ApplicationDefault,
    /// Anonymous credentials. Use this with emulators (e.g.
    /// `fake-gcs-server`) that do not validate bearer tokens — the SDK
    /// otherwise tries to fetch ADC tokens at request time and fails in
    /// environments without GCP credentials.
    Anonymous,
}

impl std::fmt::Debug for GcsCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        faucet_core::util::fmt_redacted(f, "GcsCredentials", self, &["json"])
    }
}

/// The config fields that make a GCS client built from `config` authenticate
/// with the identity of the host it runs on: `auth` when it selects
/// `application_default` (also when absent).
pub fn host_identity(config: &faucet_core::Value) -> Vec<String> {
    host_identity_at(config, "/auth")
}

/// [`host_identity`] for credentials at another JSON pointer.
pub fn host_identity_at(config: &faucet_core::Value, pointer: &str) -> Vec<String> {
    let tag = faucet_core::capabilities::config::tag_at(config, pointer);
    if tag.unwrap_or("application_default") == "application_default" {
        vec![pointer.trim_start_matches('/').replace('/', ".")]
    } else {
        Vec::new()
    }
}

/// Build a `google_cloud_auth::credentials::Credentials` from a faucet
/// credential spec. All failures map to `FaucetError::Auth`; Application
/// Default Credentials are refused where the task may not use the host's
/// identity.
pub async fn build_credentials(
    creds: &GcsCredentials,
) -> Result<google_cloud_auth::credentials::Credentials, FaucetError> {
    if matches!(creds, GcsCredentials::ApplicationDefault) {
        faucet_core::resolve::require_host_credentials("gcs", "auth")?;
    }
    match creds {
        GcsCredentials::ApplicationDefault => google_cloud_auth::credentials::Builder::default()
            .build()
            .map_err(|e| FaucetError::Auth(format!("GCS auth (ADC): {e}"))),
        GcsCredentials::Anonymous => {
            Ok(google_cloud_auth::credentials::anonymous::Builder::new().build())
        }
        GcsCredentials::ServiceAccountJsonFile { path } => {
            let bytes = tokio::fs::read(path).await.map_err(|e| {
                FaucetError::Auth(format!(
                    "GCS auth: could not read service-account key from '{path}': {e}"
                ))
            })?;
            let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
                FaucetError::Auth(format!(
                    "GCS auth: service-account key at '{path}' is not valid JSON: {e}"
                ))
            })?;
            google_cloud_auth::credentials::service_account::Builder::new(value)
                .build()
                .map_err(|e| FaucetError::Auth(format!("GCS auth (service account): {e}")))
        }
        GcsCredentials::ServiceAccountJsonInline { json } => {
            let value: serde_json::Value = serde_json::from_str(json).map_err(|e| {
                FaucetError::Auth(format!(
                    "GCS auth: inline service-account key is not valid JSON: {e}"
                ))
            })?;
            google_cloud_auth::credentials::service_account::Builder::new(value)
                .build()
                .map_err(|e| FaucetError::Auth(format!("GCS auth (service account): {e}")))
        }
    }
}

/// Build a data-plane [`Storage`] client. Accepts an optional storage-host
/// override for integration tests (e.g. fake-gcs-server at
/// `http://localhost:4443`).
pub async fn build_storage(
    creds: &GcsCredentials,
    storage_host: Option<&str>,
) -> Result<Storage, FaucetError> {
    refuse_credentials_over_plaintext(creds, storage_host)?;
    refuse_held_credentials_off_google(creds, storage_host)?;
    let credentials = build_credentials(creds).await?;
    let mut builder = Storage::builder().with_credentials(credentials);
    if let Some(host) = storage_host {
        builder = builder.with_endpoint(host.to_string());
    }
    builder
        .build()
        .await
        .map_err(|e| FaucetError::Auth(format!("GCS client build failed: {e}")))
}

/// Build a control-plane [`StorageControl`] client.
///
/// A plaintext (`http://`) storage host is an emulator: it gets a client whose
/// `list_objects` and `get_object` go over the JSON API, since gRPC needs
/// HTTP/2 and emulators serve that only behind TLS. Every other host uses the
/// SDK's gRPC client.
pub async fn build_storage_control(
    creds: &GcsCredentials,
    storage_host: Option<&str>,
) -> Result<StorageControl, FaucetError> {
    refuse_credentials_over_plaintext(creds, storage_host)?;
    refuse_held_credentials_off_google(creds, storage_host)?;
    if let Some(host) = storage_host.filter(|h| json_control::is_plaintext_endpoint(h)) {
        return Ok(StorageControl::from_stub(
            json_control::JsonApiControl::new(host),
        ));
    }
    let credentials = build_credentials(creds).await?;
    let mut builder = StorageControl::builder().with_credentials(credentials);
    if let Some(host) = storage_host {
        builder = builder.with_endpoint(host.to_string());
    }
    builder
        .build()
        .await
        .map_err(|e| FaucetError::Auth(format!("GCS control client build failed: {e}")))
}

/// A plaintext (`http://`) storage host is an emulator: refuse to send it a
/// real credential, whose bearer token would cross the network in clear.
pub fn refuse_credentials_over_plaintext(
    creds: &GcsCredentials,
    storage_host: Option<&str>,
) -> Result<(), FaucetError> {
    match storage_host {
        Some(host)
            if json_control::is_plaintext_endpoint(host)
                && !matches!(creds, GcsCredentials::Anonymous) =>
        {
            Err(FaucetError::Config(format!(
                "GCS: storage_host '{host}' is plaintext http, which would send the \
                 credential's bearer token in clear — use `auth: {{ type: anonymous }}` for an \
                 emulator, or an https:// host"
            )))
        }
        _ => Ok(()),
    }
}

/// Whether `storage_host` is a Google API endpoint: `googleapis.com` or one
/// of its subdomains (regional, `restricted.`, Private Service Connect
/// `*.p.googleapis.com`), or a `*.goog` name.
pub fn is_google_endpoint(storage_host: &str) -> bool {
    let hosts = faucet_core::resolve::url_hosts(storage_host);
    !hosts.is_empty()
        && hosts.iter().all(|h| {
            h == "googleapis.com" || h.ends_with(".googleapis.com") || h.ends_with(".goog")
        })
}

/// A credential the process holds rather than one the config carries —
/// Application Default Credentials (the server's own identity) or a key file
/// on its disk — may only be sent to a Google endpoint: refuse a
/// `storage_host` override pointing anywhere else, which would receive the
/// bearer token. Use `anonymous` for an emulator, or an inline key.
pub fn refuse_held_credentials_off_google(
    creds: &GcsCredentials,
    storage_host: Option<&str>,
) -> Result<(), FaucetError> {
    let held = matches!(
        creds,
        GcsCredentials::ApplicationDefault | GcsCredentials::ServiceAccountJsonFile { .. }
    );
    match storage_host {
        Some(host) if held && !is_google_endpoint(host) => Err(FaucetError::Config(format!(
            "GCS: storage_host '{}' is not a Google endpoint (googleapis.com), so it may not \
             receive the process's own credentials (application_default or a key file) — use \
             `auth: {{ type: anonymous }}` for an emulator, or an inline service-account key",
            faucet_core::util::redact_uri_credentials(host)
        ))),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_identity_follows_the_selected_credentials() {
        use faucet_core::json;
        assert_eq!(host_identity(&json!({})), vec!["auth"]);
        assert_eq!(
            host_identity(&json!({"auth": {"type": "application_default"}})),
            vec!["auth"]
        );
        for t in [
            "anonymous",
            "service_account_json_file",
            "service_account_json_inline",
        ] {
            assert!(
                host_identity(&json!({"auth": {"type": t}})).is_empty(),
                "{t}"
            );
        }
        assert_eq!(
            host_identity_at(&json!({"bulk_load": {}}), "/bulk_load/gcs_auth"),
            vec!["bulk_load.gcs_auth"]
        );
    }

    #[tokio::test]
    async fn ambient_clients_are_refused_inside_a_caller_run() {
        faucet_core::resolve::with_host_credentials(false, async {
            let err = build_credentials(&GcsCredentials::ApplicationDefault)
                .await
                .expect_err("refused");
            assert!(err.to_string().contains("gcs: `auth`"), "{err}");
            assert!(build_credentials(&GcsCredentials::Anonymous).await.is_ok());
        })
        .await;
    }
    use serde_json::json;

    #[tokio::test]
    async fn real_credentials_are_refused_over_a_plaintext_host() {
        let adc = GcsCredentials::ApplicationDefault;
        let host = Some("http://127.0.0.1:4443");
        assert!(refuse_credentials_over_plaintext(&adc, host).is_err());
        assert!(refuse_credentials_over_plaintext(&GcsCredentials::Anonymous, host).is_ok());
        assert!(refuse_credentials_over_plaintext(&adc, Some("https://gcs.example")).is_ok());
        assert!(refuse_credentials_over_plaintext(&adc, None).is_ok());
        let err = build_storage(&adc, host).await.err().unwrap();
        assert!(err.to_string().contains("plaintext"), "{err}");
        assert!(build_storage_control(&adc, host).await.is_err());
    }

    #[tokio::test]
    async fn held_credentials_go_only_to_a_google_endpoint() {
        let adc = GcsCredentials::ApplicationDefault;
        let file = GcsCredentials::ServiceAccountJsonFile { path: "/k".into() };
        let inline = GcsCredentials::ServiceAccountJsonInline { json: "{}".into() };
        for ok in [
            "https://storage.googleapis.com",
            "https://storage-x.p.googleapis.com/",
            "https://restricted.googleapis.com:443",
            "https://storage.us-central1.rep.googleapis.com",
            "https://private.goog",
        ] {
            assert!(
                refuse_held_credentials_off_google(&adc, Some(ok)).is_ok(),
                "{ok}"
            );
        }
        for bad in [
            "https://attacker.example",
            "https://googleapis.com.attacker.example",
            "https://evilgoogleapis.com",
            "https://169.254.169.254\\@storage.googleapis.com/",
            "",
        ] {
            assert!(
                refuse_held_credentials_off_google(&adc, Some(bad)).is_err(),
                "{bad}"
            );
            assert!(
                refuse_held_credentials_off_google(&file, Some(bad)).is_err(),
                "{bad}"
            );
            assert!(refuse_held_credentials_off_google(&inline, Some(bad)).is_ok());
            assert!(
                refuse_held_credentials_off_google(&GcsCredentials::Anonymous, Some(bad)).is_ok()
            );
        }
        assert!(refuse_held_credentials_off_google(&adc, None).is_ok());
        let err = build_storage(&adc, Some("https://attacker.example"))
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("not a Google endpoint"), "{err}");
        assert!(
            build_storage_control(&file, Some("https://attacker.example"))
                .await
                .is_err()
        );
    }

    #[test]
    fn credentials_serde_application_default() {
        let creds = GcsCredentials::ApplicationDefault;
        let v = serde_json::to_value(&creds).unwrap();
        assert_eq!(v, json!({"type": "application_default"}));
        let back: GcsCredentials = serde_json::from_value(v).unwrap();
        assert!(matches!(back, GcsCredentials::ApplicationDefault));
    }

    #[test]
    fn credentials_serde_service_account_json_file() {
        let creds = GcsCredentials::ServiceAccountJsonFile {
            path: "/run/secrets/sa.json".into(),
        };
        let v = serde_json::to_value(&creds).unwrap();
        assert_eq!(
            v,
            json!({"type": "service_account_json_file", "config": {"path": "/run/secrets/sa.json"}})
        );
        let back: GcsCredentials = serde_json::from_value(v).unwrap();
        assert!(
            matches!(back, GcsCredentials::ServiceAccountJsonFile { path } if path == "/run/secrets/sa.json")
        );
    }

    #[test]
    fn credentials_serde_service_account_json_inline() {
        let creds = GcsCredentials::ServiceAccountJsonInline {
            json: "{\"client_email\":\"x@y\"}".into(),
        };
        let v = serde_json::to_value(&creds).unwrap();
        assert_eq!(v["type"], "service_account_json_inline");
        assert!(
            v["config"]["json"]
                .as_str()
                .unwrap()
                .contains("client_email")
        );
        let back: GcsCredentials = serde_json::from_value(v).unwrap();
        assert!(matches!(
            back,
            GcsCredentials::ServiceAccountJsonInline { .. }
        ));
    }

    #[test]
    fn credentials_default_is_application_default() {
        let creds = GcsCredentials::default();
        assert!(matches!(creds, GcsCredentials::ApplicationDefault));
    }

    #[test]
    fn credentials_serde_anonymous() {
        let creds = GcsCredentials::Anonymous;
        let v = serde_json::to_value(&creds).unwrap();
        assert_eq!(v, json!({"type": "anonymous"}));
        let back: GcsCredentials = serde_json::from_value(v).unwrap();
        assert!(matches!(back, GcsCredentials::Anonymous));
    }

    #[tokio::test]
    async fn build_credentials_anonymous_succeeds() {
        let creds = build_credentials(&GcsCredentials::Anonymous).await.unwrap();
        // Smoke check: the call returns a real Credentials handle. We
        // can't easily assert on its internal type, but the fact that
        // it returned `Ok` (vs. needing GCP creds in the environment)
        // is the point of the variant.
        let _ = creds;
    }

    #[tokio::test]
    async fn build_credentials_rejects_missing_file() {
        let creds = GcsCredentials::ServiceAccountJsonFile {
            path: "/definitely/does/not/exist/sa.json".into(),
        };
        let err = build_credentials(&creds).await.unwrap_err();
        assert!(matches!(err, FaucetError::Auth(_)));
        let msg = err.to_string();
        assert!(
            msg.contains("could not read") || msg.contains("No such file"),
            "unexpected error: {msg}"
        );
    }

    #[tokio::test]
    async fn build_credentials_rejects_invalid_inline_json() {
        let creds = GcsCredentials::ServiceAccountJsonInline {
            json: "not-json".into(),
        };
        let err = build_credentials(&creds).await.unwrap_err();
        assert!(matches!(err, FaucetError::Auth(_)));
    }

    #[tokio::test]
    async fn build_credentials_reads_file_and_gets_past_parse() {
        // A real, readable file containing parseable JSON exercises the
        // file-read + JSON-parse branch (the missing-file test only covers the
        // read error). The JSON is a structurally-valid-but-incomplete service
        // account, so the SDK build may fail — but if it does, the error must
        // be the service-account build error, proving the read + parse lines
        // ran successfully first.
        let path = std::env::temp_dir().join(format!("faucet_gcs_sa_{}.json", std::process::id()));
        std::fs::write(
            &path,
            br#"{"type":"service_account","client_email":"x@y.iam"}"#,
        )
        .expect("write temp sa file");
        let creds = GcsCredentials::ServiceAccountJsonFile {
            path: path.to_string_lossy().into_owned(),
        };
        let result = build_credentials(&creds).await;
        let _ = std::fs::remove_file(&path);
        match result {
            Ok(_) => {} // built a (lazy) credential — read + parse path ran
            Err(FaucetError::Auth(msg)) => assert!(
                !msg.contains("could not read") && !msg.contains("not valid JSON"),
                "read + parse should have succeeded, got: {msg}"
            ),
            Err(other) => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn build_credentials_inline_valid_json_gets_past_parse() {
        // Valid JSON (vs. the rejects_invalid_inline_json case) exercises the
        // inline parse-success + build branch.
        let creds = GcsCredentials::ServiceAccountJsonInline {
            json: r#"{"type":"service_account","client_email":"x@y.iam"}"#.into(),
        };
        match build_credentials(&creds).await {
            Ok(_) => {}
            Err(FaucetError::Auth(msg)) => assert!(
                !msg.contains("not valid JSON"),
                "inline JSON should have parsed, got: {msg}"
            ),
            Err(other) => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn build_credentials_application_default_does_not_panic() {
        // ADC resolution either yields a lazy credential handle or an Auth
        // error depending on the environment; either is acceptable. The point
        // is that the ApplicationDefault arm executes and maps any failure to
        // FaucetError::Auth rather than panicking.
        match build_credentials(&GcsCredentials::ApplicationDefault).await {
            Ok(_) | Err(FaucetError::Auth(_)) => {}
            Err(other) => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn build_storage_constructs_client_with_endpoint_override() {
        // Anonymous credentials + an endpoint override exercise the data-plane
        // client builder (including the with_endpoint branch) without needing
        // GCP credentials or a live connection. The client is constructed
        // lazily, so success is expected; any failure must still map to Auth.
        match build_storage(&GcsCredentials::Anonymous, Some("http://localhost:4443")).await {
            Ok(_) | Err(FaucetError::Auth(_)) => {}
            Err(other) => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn build_storage_control_constructs_client_with_endpoint_override() {
        // Same as above for the control-plane client.
        match build_storage_control(&GcsCredentials::Anonymous, Some("http://localhost:4443")).await
        {
            Ok(_) | Err(FaucetError::Auth(_)) => {}
            Err(other) => panic!("unexpected error variant: {other:?}"),
        }
    }

    #[tokio::test]
    async fn only_plaintext_hosts_take_the_json_listing_path() {
        let plain = build_storage_control(&GcsCredentials::Anonymous, Some("http://127.0.0.1:9"))
            .await
            .unwrap();
        let err = plain
            .list_objects()
            .set_parent("projects/_/buckets/b")
            .send()
            .await
            .unwrap_err();
        assert!(err.is_io(), "plaintext host must list over HTTP/1.1: {err}");
    }
}

#[cfg(test)]
mod debug_redaction_tests {
    use super::*;

    #[test]
    fn debug_never_prints_secrets() {
        let v: GcsCredentials = serde_json::from_str(
            r#"{"type":"service_account_json_inline","config":{"json":"S3CRET-1"}}"#,
        )
        .unwrap();
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("S3CRET") && dbg.contains("***"), "{dbg}");
    }
}
