#![cfg_attr(docsrs, feature(doc_cfg))]

//! # faucet-common-bigquery
//!
//! Shared credential configuration and client construction for the
//! [`faucet-stream`](https://crates.io/crates/faucet-stream) BigQuery source
//! and sink connectors.
//!
//! - [`BigQueryCredentials`] — service-account key file, inline service-account
//!   JSON, or Application Default Credentials.
//! - [`build_client`] — async helper that turns a [`BigQueryCredentials`] into
//!   a ready-to-use [`gcp_bigquery_client::Client`].
//!
//! `BigQueryCredentials` derives `Serialize`, `Deserialize`, and `JsonSchema`
//! so it round-trips through YAML/JSON configs and CLI introspection. Its
//! `Debug` impl masks inline JSON as `"***"` while leaving the key path
//! visible.

use faucet_core::FaucetError;
use gcp_bigquery_client::Client;
use gcp_bigquery_client::error::BQError;

pub mod cancel;
pub mod raw;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// How to authenticate with Google BigQuery.
///
/// Serializes as `{ type: <method>, config: { … } }` (adjacent tagging,
/// snake_case discriminators) — the consistent auth wire shape shared by
/// every faucet connector.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "config", rename_all = "snake_case")]
pub enum BigQueryCredentials {
    /// Path to a service account JSON key file.
    ServiceAccountKeyPath {
        /// Filesystem path to the service-account JSON key.
        #[schemars(extend("x-faucet-resource" = "path"))]
        path: String,
    },
    /// Inline service account JSON key content.
    ServiceAccountKey {
        /// Service-account JSON key as an inline string.
        json: String,
    },
    /// Use application default credentials (e.g. workload identity, `gcloud auth`).
    ApplicationDefault,
}

impl std::fmt::Debug for BigQueryCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ServiceAccountKeyPath { path } => f
                .debug_struct("ServiceAccountKeyPath")
                .field("path", path)
                .finish(),
            Self::ServiceAccountKey { .. } => write!(f, "ServiceAccountKey(***)"),
            Self::ApplicationDefault => write!(f, "ApplicationDefault"),
        }
    }
}

/// The config fields that make a BigQuery client built from `config`
/// authenticate with the identity of the host it runs on: `auth` when it
/// selects `application_default`.
pub fn host_identity(config: &faucet_core::Value) -> Vec<String> {
    if faucet_core::capabilities::config::tag_at(config, "/auth") == Some("application_default") {
        vec!["auth".to_string()]
    } else {
        Vec::new()
    }
}

/// Refuse Application Default Credentials where the task may not use the
/// host's identity.
pub fn check_host_identity(creds: &BigQueryCredentials) -> Result<(), FaucetError> {
    if matches!(creds, BigQueryCredentials::ApplicationDefault) {
        faucet_core::resolve::require_host_credentials("bigquery", "auth")?;
    }
    Ok(())
}

/// [`check_host_identity`], then the key itself: in a task running a config
/// the host does not trust, only a `service_account` key whose `token_uri`
/// passes that task's reference policy.
fn check_credentials(creds: &BigQueryCredentials) -> Result<(), FaucetError> {
    check_host_identity(creds)?;
    match creds {
        BigQueryCredentials::ServiceAccountKey { json } => {
            faucet_core::resolve::check_google_credentials("bigquery", "auth", json)
        }
        // Refused at config load / submit as before; the key is then read
        // once, and checked again on the text, where the client is built
        // (`read_key_file`), never by the SDK from the path again.
        BigQueryCredentials::ServiceAccountKeyPath { path } => {
            faucet_core::resolve::check_google_credentials_file(
                "bigquery",
                "auth",
                std::path::Path::new(path),
            )
        }
        BigQueryCredentials::ApplicationDefault => Ok(()),
    }
}

/// Build a [`gcp_bigquery_client::Client`] from a faucet credential spec.
///
/// Returns [`FaucetError::Auth`] on authentication failures and on inline
/// service-account JSON that fails to parse, and refuses what
/// [`check_host_identity`] refuses.
pub async fn build_client(creds: &BigQueryCredentials) -> Result<Client, FaucetError> {
    check_credentials(creds)?;
    let mut builder = gcp_bigquery_client::client_builder::ClientBuilder::new();
    builder.with_client(http_client()?);
    match creds {
        BigQueryCredentials::ServiceAccountKeyPath { path } => {
            let json = read_key_file(path)?;
            let sa_key = serde_json::from_str(&json)
                .map_err(|e| FaucetError::Auth(format!("invalid service account JSON: {e}")))?;
            builder
                .build_from_service_account_key(sa_key, false)
                .await
                .map_err(|e| FaucetError::Auth(format!("BigQuery auth failed: {e}")))
        }
        BigQueryCredentials::ServiceAccountKey { json } => {
            let sa_key = serde_json::from_str(json)
                .map_err(|e| FaucetError::Auth(format!("invalid service account JSON: {e}")))?;
            builder
                .build_from_service_account_key(sa_key, false)
                .await
                .map_err(|e| FaucetError::Auth(format!("BigQuery auth failed: {e}")))
        }
        BigQueryCredentials::ApplicationDefault => builder
            .build_from_application_default_credentials()
            .await
            .map_err(|e| FaucetError::Auth(format!("BigQuery auth failed: {e}"))),
    }
}

/// A BigQuery key file, read once and checked (#1168, CORE-S04): a client is
/// built from this text, so the key it uses is the key that was checked.
pub fn read_key_file(path: &str) -> Result<String, FaucetError> {
    faucet_core::resolve::read_google_credentials_file(
        "bigquery",
        "auth",
        std::path::Path::new(path),
    )
}

/// TCP connect timeout of the REST client [`build_client`] creates.
pub const HTTP_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Idle-read timeout of that client: a response that sends nothing for this
/// long fails instead of hanging the run on a half-open connection.
pub const HTTP_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// OAuth scope for BigQuery API calls made outside the typed client.
pub const BQ_OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";

/// A BigQuery access token from `creds` for a request the typed client
/// cannot make (media uploads, schema-tolerant fallbacks). The token provider
/// is built once per set of credentials and reused (rebuilt after an hour),
/// so the token is cached until shortly before it expires; building and
/// minting are bounded by [`TOKEN_MINT_TIMEOUT`].
pub async fn access_token(creds: &BigQueryCredentials) -> Result<String, FaucetError> {
    check_credentials(creds)?;
    access_token_bq(creds).await.map_err(auth_error)
}

/// A token provider for `creds`, built once: it caches the access token and
/// refreshes it shortly before expiry, so every request made through it reuses
/// one token instead of minting a new one.
pub async fn token_provider(creds: &BigQueryCredentials) -> Result<TokenProvider, FaucetError> {
    check_credentials(creds)?;
    token_provider_bq(creds).await.map_err(auth_error)
}

/// Build a [`gcp_bigquery_client::Client`] together with the token provider it
/// authenticates with, so requests the typed client cannot make share its
/// cached token.
pub async fn build_client_with_tokens(
    creds: &BigQueryCredentials,
) -> Result<(Client, TokenProvider), FaucetError> {
    let tokens = token_provider(creds).await?;
    let mut builder = gcp_bigquery_client::client_builder::ClientBuilder::new();
    builder.with_client(http_client()?);
    let client = builder
        .build_from_authenticator(tokens.clone())
        .await
        .map_err(|e| FaucetError::Auth(format!("BigQuery auth failed: {e}")))?;
    Ok((client, tokens))
}

/// A shared, cloneable BigQuery access-token provider.
pub type TokenProvider = std::sync::Arc<dyn gcp_bigquery_client::auth::Authenticator>;

fn auth_error(e: BQError) -> FaucetError {
    match e {
        BQError::InvalidServiceAccountKey(e) => {
            FaucetError::Auth(format!("invalid service account JSON: {e}"))
        }
        BQError::InvalidAuthorizedUserAuthenticator(e) => {
            FaucetError::Auth(format!("invalid authorized_user ADC file: {e}"))
        }
        other => FaucetError::Auth(format!("BigQuery token mint failed: {other}")),
    }
}

#[derive(Clone)]
struct CachedTokens {
    auth: gcp_bigquery_client::yup_oauth2::authenticator::DefaultAuthenticator,
}

#[faucet_core::async_trait]
impl gcp_bigquery_client::auth::Authenticator for CachedTokens {
    async fn access_token(&self) -> Result<String, BQError> {
        self.auth
            .token(&[BQ_OAUTH_SCOPE])
            .await?
            .token()
            .map(str::to_string)
            .ok_or(BQError::NoToken)
    }
}

/// How long [`access_token`] reuses one token provider for a set of
/// credentials before building it again (so a rotated key file is read).
const PROVIDER_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

/// Bound on building a token provider or minting one token: the
/// authenticator's own HTTP client has no request timeout.
pub const TOKEN_MINT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// One slot per credential set: the provider is built **outside** the map
/// lock (a build can take up to [`TOKEN_MINT_TIMEOUT`]), and concurrent first
/// uses of one key share one build. A failed build is not stored.
type ProviderSlot = std::sync::Arc<tokio::sync::OnceCell<TokenProvider>>;
type ProviderCache =
    tokio::sync::Mutex<std::collections::HashMap<u64, (std::time::Instant, ProviderSlot)>>;

fn providers() -> &'static ProviderCache {
    static CACHE: std::sync::OnceLock<ProviderCache> = std::sync::OnceLock::new();
    CACHE.get_or_init(Default::default)
}

/// One token provider per set of credentials, so a caller minting a token
/// per request (a media upload per page, a raw fallback per poll) reuses the
/// cached token instead of building an authenticator and exchanging a new
/// token every time.
async fn cached_token_provider(creds: &BigQueryCredentials) -> Result<TokenProvider, BQError> {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    serde_json::to_string(creds)?.hash(&mut h);
    // The authenticator's HTTP client lives on the runtime that built it.
    tokio::runtime::Handle::try_current()
        .ok()
        .map(|rt| rt.id())
        .hash(&mut h);
    let key = h.finish();
    cached_provider(providers(), key, || bounded(token_provider_bq(creds))).await
}

/// The provider for `key` in `cache`, built by `build` at most once at a time
/// per key and never while the map lock is held.
async fn cached_provider<F, Fut>(
    cache: &ProviderCache,
    key: u64,
    build: F,
) -> Result<TokenProvider, BQError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<TokenProvider, BQError>>,
{
    let slot = {
        let mut map = cache.lock().await;
        map.retain(|_, (built, _)| built.elapsed() < PROVIDER_TTL);
        std::sync::Arc::clone(
            &map.entry(key)
                .or_insert_with(|| (std::time::Instant::now(), ProviderSlot::default()))
                .1,
        )
    };
    slot.get_or_try_init(build).await.cloned()
}

async fn bounded<T>(
    fut: impl std::future::Future<Output = Result<T, BQError>>,
) -> Result<T, BQError> {
    tokio::time::timeout(TOKEN_MINT_TIMEOUT, fut)
        .await
        .unwrap_or_else(|_| {
            Err(BQError::ConnectionPoolError(format!(
                "token request timed out after {}s",
                TOKEN_MINT_TIMEOUT.as_secs()
            )))
        })
}

pub(crate) async fn access_token_bq(creds: &BigQueryCredentials) -> Result<String, BQError> {
    let provider = cached_token_provider(creds).await?;
    bounded(provider.access_token()).await
}

pub(crate) async fn token_provider_bq(
    creds: &BigQueryCredentials,
) -> Result<TokenProvider, BQError> {
    use gcp_bigquery_client::yup_oauth2::{
        self, ApplicationDefaultCredentialsAuthenticator, ApplicationDefaultCredentialsFlowOpts,
        ServiceAccountAuthenticator, authenticator::ApplicationDefaultCredentialsTypes,
    };
    let auth = match creds {
        BigQueryCredentials::ServiceAccountKey { json } => {
            let key = yup_oauth2::parse_service_account_key(json)
                .map_err(BQError::InvalidServiceAccountKey)?;
            ServiceAccountAuthenticator::builder(key)
                .build()
                .await
                .map_err(BQError::InvalidServiceAccountAuthenticator)?
        }
        BigQueryCredentials::ServiceAccountKeyPath { path } => {
            let json = read_key_file(path).map_err(|e| {
                BQError::InvalidServiceAccountKey(std::io::Error::other(e.to_string()))
            })?;
            let key = yup_oauth2::parse_service_account_key(&json)
                .map_err(BQError::InvalidServiceAccountKey)?;
            ServiceAccountAuthenticator::builder(key)
                .build()
                .await
                .map_err(BQError::InvalidServiceAccountAuthenticator)?
        }
        BigQueryCredentials::ApplicationDefault => match authorized_user_adc().await? {
            Some(secret) => yup_oauth2::AuthorizedUserAuthenticator::builder(secret)
                .build()
                .await
                .map_err(BQError::InvalidAuthorizedUserAuthenticator)?,
            None => {
                let opts = ApplicationDefaultCredentialsFlowOpts::default();
                match ApplicationDefaultCredentialsAuthenticator::builder(opts).await {
                    ApplicationDefaultCredentialsTypes::ServiceAccount(b) => b.build().await,
                    ApplicationDefaultCredentialsTypes::InstanceMetadata(b) => b.build().await,
                }
                .map_err(BQError::InvalidApplicationDefaultCredentialsAuthenticator)?
            }
        },
    };
    Ok(std::sync::Arc::new(CachedTokens { auth }))
}

/// The application-default credentials file: `GOOGLE_APPLICATION_CREDENTIALS`,
/// else gcloud's well-known location under `home`.
fn adc_path(gac: Option<String>, home: Option<String>) -> Option<std::path::PathBuf> {
    gac.map(std::path::PathBuf::from).or_else(|| {
        home.map(|h| {
            std::path::PathBuf::from(h).join(".config/gcloud/application_default_credentials.json")
        })
    })
}

/// The `authorized_user` secret in the ADC file, if that is what it holds
/// (`gcloud auth application-default login`). yup-oauth2's ADC flow only
/// knows service accounts and instance metadata.
async fn authorized_user_adc()
-> Result<Option<gcp_bigquery_client::yup_oauth2::authorized_user::AuthorizedUserSecret>, BQError> {
    let Some(path) = adc_path(
        std::env::var("GOOGLE_APPLICATION_CREDENTIALS").ok(),
        std::env::var("HOME").ok(),
    ) else {
        return Ok(None);
    };
    let Ok(contents) = tokio::fs::read_to_string(&path).await else {
        return Ok(None);
    };
    parse_authorized_user(&contents)
}

fn parse_authorized_user(
    contents: &str,
) -> Result<Option<gcp_bigquery_client::yup_oauth2::authorized_user::AuthorizedUserSecret>, BQError>
{
    let kind = serde_json::from_str::<serde_json::Value>(contents)
        .ok()
        .and_then(|v| v.get("type")?.as_str().map(str::to_string));
    match kind.as_deref() {
        Some("authorized_user") => {}
        None | Some("service_account") => return Ok(None),
        Some(other) => {
            return Err(BQError::InvalidApplicationDefaultCredentialsAuthenticator(
                std::io::Error::other(format!(
                    "the application-default credentials file has type {other:?}, which is \
                     not supported; use a service-account key or \
                     `gcloud auth application-default login`"
                )),
            ));
        }
    }
    serde_json::from_str(contents)
        .map(Some)
        .map_err(|e| BQError::InvalidAuthorizedUserAuthenticator(e.into()))
}

/// The client the raw fallbacks send through: built once and shared, so its
/// connection pool is reused across calls.
pub(crate) fn http_client_bq() -> Result<reqwest_bq::Client, BQError> {
    static CLIENT: std::sync::OnceLock<reqwest_bq::Client> = std::sync::OnceLock::new();
    if let Some(c) = CLIENT.get() {
        return Ok(c.clone());
    }
    let c = http_client().map_err(|e| BQError::ConnectionPoolError(e.to_string()))?;
    Ok(CLIENT.get_or_init(|| c).clone())
}

#[allow(clippy::disallowed_methods)] // the BigQuery SDK takes its own reqwest major, not faucet_core::http's
fn http_client() -> Result<reqwest_bq::Client, FaucetError> {
    reqwest_bq::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .read_timeout(HTTP_READ_TIMEOUT)
        .build()
        .map_err(|e| FaucetError::Config(format!("BigQuery: cannot build HTTP client: {e}")))
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn a_slow_build_of_one_key_does_not_block_another_key() {
        use std::sync::Arc;
        let cache: Arc<ProviderCache> = Arc::default();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let slow = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move {
                cached_provider(&cache, 1, || async {
                    let _ = gate.await;
                    Err(BQError::ConnectionPoolError("slow build failed".into()))
                })
                .await
                .err()
                .map(|e| e.to_string())
            })
        };
        // Let the first build start and hold its slot.
        tokio::task::yield_now().await;
        // Another key answers while the first build is still pending.
        let other = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cached_provider(&cache, 2, || async {
                Err(BQError::ConnectionPoolError("other".into()))
            }),
        )
        .await
        .expect("a second key must not wait for the first build")
        .err()
        .unwrap()
        .to_string();
        assert!(other.contains("other"), "{other}");
        release.send(()).unwrap();
        assert!(slow.await.unwrap().unwrap().contains("slow build failed"));
    }

    #[tokio::test]
    async fn a_failed_build_is_not_cached() {
        let cache = ProviderCache::default();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        for _ in 0..2 {
            let r = cached_provider(&cache, 7, || async {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(BQError::ConnectionPoolError("nope".into()))
            })
            .await;
            assert!(r.is_err());
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    use super::*;

    #[tokio::test]
    async fn caller_runs_take_only_service_account_keys_with_a_checked_token_uri() {
        let caller = std::sync::Arc::new(
            faucet_core::resolve::ReferencePolicy::deny_all()
                .with_path_roots(["/srv/data"])
                .any_url_scheme()
                .any_url_host(),
        );
        for (json, says) in [
            (r#"{"type": "authorized_user"}"#, "authorized_user"),
            (
                r#"{"type": "service_account", "token_uri": "http://169.254.169.254/t"}"#,
                "token_uri",
            ),
        ] {
            let creds = BigQueryCredentials::ServiceAccountKey { json: json.into() };
            let err = faucet_core::http::with_reference_policy(caller.clone(), async {
                build_client(&creds).await.map(|_| ())
            })
            .await
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("bigquery: `auth`") && err.contains(says),
                "{err}"
            );
            let err = faucet_core::http::with_reference_policy(caller.clone(), async {
                access_token(&creds).await.map(|_| ())
            })
            .await
            .unwrap_err()
            .to_string();
            assert!(err.contains(says), "{err}");
        }
    }

    #[test]
    fn host_identity_follows_the_selected_credentials() {
        use faucet_core::json;
        assert_eq!(
            host_identity(&json!({"auth": {"type": "application_default"}})),
            vec!["auth"]
        );
        assert!(
            host_identity(
                &json!({"auth": {"type": "service_account_key_path", "config": {"path": "k"}}})
            )
            .is_empty()
        );
        assert!(host_identity(&json!({})).is_empty());
    }

    #[tokio::test]
    async fn ambient_clients_are_refused_inside_a_caller_run() {
        faucet_core::resolve::with_host_credentials(false, async {
            let adc = BigQueryCredentials::ApplicationDefault;
            for err in [
                build_client(&adc).await.err(),
                access_token(&adc).await.err(),
                token_provider(&adc).await.err(),
                build_client_with_tokens(&adc).await.err(),
            ] {
                let err = err.expect("refused").to_string();
                assert!(err.contains("bigquery: `auth`"), "{err}");
            }
        })
        .await;
    }

    #[test]
    fn adc_file_location_and_authorized_user_detection() {
        assert_eq!(
            adc_path(Some("/k.json".into()), Some("/h".into())),
            Some(std::path::PathBuf::from("/k.json"))
        );
        assert_eq!(
            adc_path(None, Some("/h".into())),
            Some(std::path::PathBuf::from(
                "/h/.config/gcloud/application_default_credentials.json"
            ))
        );
        assert_eq!(adc_path(None, None), None);
        let user =
            r#"{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}"#;
        assert!(parse_authorized_user(user).unwrap().is_some());
        assert!(
            parse_authorized_user(r#"{"type":"service_account"}"#)
                .unwrap()
                .is_none()
        );
        assert!(parse_authorized_user("not json").unwrap().is_none());
        assert!(parse_authorized_user(r#"{"type":"authorized_user"}"#).is_err());
        let external = parse_authorized_user(r#"{"type":"external_account"}"#)
            .unwrap_err()
            .to_string();
        assert!(external.contains("\"external_account\""), "{external}");
    }

    #[tokio::test]
    async fn build_client_with_tokens_shares_one_provider() {
        let json = serde_json::json!({
            "type": "service_account",
            "project_id": "dummy",
            "private_key_id": "dummy",
            "private_key": include_str!("../tests/fixtures/bigquery_test_key.pem"),
            "client_email": "dummy@developer.gserviceaccount.com",
            "client_id": "dummy",
            "auth_uri": "http://127.0.0.1:1/auth",
            "token_uri": "http://127.0.0.1:1/token",
        })
        .to_string();
        let (_client, tokens) =
            build_client_with_tokens(&BigQueryCredentials::ServiceAccountKey { json })
                .await
                .expect("no network until a token is needed");
        assert!(
            tokens.access_token().await.is_err(),
            "token endpoint is unreachable"
        );
    }

    #[tokio::test]
    async fn token_provider_and_client_report_a_bad_inline_key() {
        let creds = BigQueryCredentials::ServiceAccountKey {
            json: "{not json".into(),
        };
        let err = token_provider(&creds).await.err().expect("bad key");
        assert!(
            matches!(&err, FaucetError::Auth(m) if m.contains("invalid service account JSON")),
            "{err:?}"
        );
        let err = build_client_with_tokens(&creds)
            .await
            .err()
            .expect("bad key");
        assert!(matches!(err, FaucetError::Auth(_)), "{err:?}");
    }

    #[tokio::test]
    async fn access_token_reports_a_bad_inline_key() {
        let err = access_token(&BigQueryCredentials::ServiceAccountKey { json: "{}".into() })
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid service account JSON"),
            "{err}"
        );
    }

    #[test]
    fn debug_masks_inline_service_account_key() {
        let creds = BigQueryCredentials::ServiceAccountKey {
            json: "secret-json".into(),
        };
        let debug = format!("{creds:?}");
        assert!(debug.contains("***"));
        assert!(!debug.contains("secret-json"));
    }

    #[test]
    fn debug_does_not_mask_service_account_key_path() {
        let creds = BigQueryCredentials::ServiceAccountKeyPath {
            path: "/path/to/key.json".into(),
        };
        let debug = format!("{creds:?}");
        assert!(debug.contains("/path/to/key.json"));
    }

    #[test]
    fn debug_application_default_is_plain() {
        let creds = BigQueryCredentials::ApplicationDefault;
        assert_eq!(format!("{creds:?}"), "ApplicationDefault");
    }

    #[test]
    fn serde_round_trip_application_default() {
        let json = serde_json::to_string(&BigQueryCredentials::ApplicationDefault).unwrap();
        let parsed: BigQueryCredentials = serde_json::from_str(&json).unwrap();
        assert!(matches!(parsed, BigQueryCredentials::ApplicationDefault));
    }

    #[test]
    fn serde_round_trip_service_account_key_path() {
        let creds = BigQueryCredentials::ServiceAccountKeyPath {
            path: "/k.json".into(),
        };
        let json = serde_json::to_string(&creds).unwrap();
        assert_eq!(
            json,
            r#"{"type":"service_account_key_path","config":{"path":"/k.json"}}"#
        );
        let parsed: BigQueryCredentials = serde_json::from_str(&json).unwrap();
        match parsed {
            BigQueryCredentials::ServiceAccountKeyPath { path } => assert_eq!(path, "/k.json"),
            _ => panic!("expected ServiceAccountKeyPath"),
        }
    }

    #[tokio::test]
    async fn build_client_with_invalid_inline_json_surfaces_auth_error() {
        let creds = BigQueryCredentials::ServiceAccountKey {
            json: "not-json".into(),
        };
        match build_client(&creds).await {
            Ok(_) => panic!("expected auth error"),
            Err(FaucetError::Auth(_)) => {}
            Err(other) => panic!("expected Auth error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_key_file_holding_bad_json_is_an_auth_error() {
        let dir = std::env::temp_dir().join(format!("bq-badkey-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("key.json");
        std::fs::write(&path, "not json").unwrap();
        let creds = BigQueryCredentials::ServiceAccountKeyPath {
            path: path.to_string_lossy().into_owned(),
        };
        let res = build_client(&creds).await;
        std::fs::remove_dir_all(&dir).unwrap();
        match res {
            Err(FaucetError::Auth(m)) => assert!(m.contains("invalid service account JSON"), "{m}"),
            Err(other) => panic!("expected Auth error, got {other:?}"),
            Ok(_) => panic!("bad JSON must not build a client"),
        }
    }
}
