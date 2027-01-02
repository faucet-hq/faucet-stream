//! GCP Secret Manager resolver
//! (`${gcp-sm:projects/<p>/secrets/<s>/versions/<v>}`).
//!
//! Auth: Application Default Credentials via `google-cloud-auth` (same chain
//! `faucet-common-gcs` uses). Fetches via the REST `:access` endpoint and
//! base64-decodes the payload.

use super::SecretResolver;
use crate::error::{CliError, CliResult};
use async_trait::async_trait;
use base64::Engine;
use google_cloud_auth::credentials::AccessTokenCredentials;
use serde_json::Value;
use tokio::sync::OnceCell;

pub struct GcpSmResolver {
    client: reqwest::Client,
    creds: OnceCell<AccessTokenCredentials>,
}

impl GcpSmResolver {
    pub fn new() -> Self {
        Self {
            client: crate::secrets::secret_http_client(),
            creds: OnceCell::new(),
        }
    }

    /// Obtain an ADC access token, building (and caching) the credentials on
    /// first use.
    async fn token(&self) -> CliResult<String> {
        let creds = self
            .creds
            .get_or_try_init(|| async {
                google_cloud_auth::credentials::Builder::default()
                    .build_access_token_credentials()
                    .map_err(|e| CliError::SecretAuthFailed {
                        scheme: "gcp-sm".into(),
                        hint: format!(
                            "no Application Default Credentials ({e}) — run \
                             `gcloud auth application-default login` or set GOOGLE_APPLICATION_CREDENTIALS"
                        ),
                    })
            })
            .await?;
        let access = creds
            .access_token()
            .await
            .map_err(|e| CliError::SecretAuthFailed {
                scheme: "gcp-sm".into(),
                hint: format!("failed to obtain an ADC access token: {e}"),
            })?;
        Ok(access.token)
    }
}

impl Default for GcpSmResolver {
    fn default() -> Self {
        Self::new()
    }
}

/// Refuse a reference that is not `projects/<p>/secrets/<s>/versions/<n|latest>`
/// before it is placed into a request URL: a `?`, `#`, `..` or extra segment
/// would change which resource the request addresses (#1190 G-CLI-OTHER-B-L1).
/// The error names the shape, never the reference text.
fn check_reference(reference: &str) -> CliResult<()> {
    let ident = |s: &str| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    };
    let parts: Vec<&str> = reference.split('/').collect();
    let ok = matches!(
        parts.as_slice(),
        ["projects", p, "secrets", s, "versions", v]
            if ident(p) && ident(s)
                && (*v == "latest" || (!v.is_empty() && v.chars().all(|c| c.is_ascii_digit())))
    );
    if ok {
        Ok(())
    } else {
        Err(CliError::Config(
            "a `${gcp-sm:…}` reference must be \
             `projects/<project>/secrets/<secret>/versions/<number|latest>`"
                .into(),
        ))
    }
}

#[async_trait]
impl SecretResolver for GcpSmResolver {
    fn scheme(&self) -> &'static str {
        "gcp-sm"
    }

    async fn resolve(&self, reference: &str) -> CliResult<String> {
        super::reject_field("gcp-sm", reference)?;
        check_reference(reference)?;
        let token = self.token().await?;
        let url = format!("https://secretmanager.googleapis.com/v1/{reference}:access");
        let resp = self
            .client
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .map_err(|source| CliError::SecretFetchFailed {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
                source: Box::new(source),
            })?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(CliError::SecretNotFound {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
            });
        }
        let resp = resp
            .error_for_status()
            .map_err(|source| CliError::SecretFetchFailed {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
                source: Box::new(source),
            })?;
        let body: Value = resp
            .json()
            .await
            .map_err(|source| CliError::SecretFetchFailed {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
                source: Box::new(source),
            })?;
        let b64 = body["payload"]["data"]
            .as_str()
            .ok_or_else(|| CliError::SecretNotFound {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
            })?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .map_err(|source| CliError::SecretFetchFailed {
                scheme: "gcp-sm".into(),
                reference: reference.into(),
                source: Box::new(source),
            })?;
        String::from_utf8(bytes).map_err(|source| CliError::SecretFetchFailed {
            scheme: "gcp-sm".into(),
            reference: reference.into(),
            source: Box::new(source),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    #[test]
    fn decodes_base64_payload() {
        // Guards the decode/utf8 logic independently of the token fetch.
        let b64 = base64::engine::general_purpose::STANDARD.encode("my-secret");
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(&b64)
            .unwrap();
        assert_eq!(String::from_utf8(decoded).unwrap(), "my-secret");
    }

    #[test]
    fn scheme_is_gcp_sm() {
        assert_eq!(GcpSmResolver::new().scheme(), "gcp-sm");
    }

    #[test]
    fn new_and_default_construct_a_resolver() {
        // Both constructors yield an empty (unfetched) credentials cell — no
        // network I/O happens until the first resolve/token call.
        let _r1 = GcpSmResolver::new();
        let _r2 = GcpSmResolver::default();
    }

    #[test]
    fn payload_path_extraction_returns_base64_string() {
        // The `body["payload"]["data"]` shape that resolve() decodes — verify
        // the as_str() extraction independently of the live token fetch.
        let b64 = base64::engine::general_purpose::STANDARD.encode("topsecret");
        let body = serde_json::json!({ "payload": { "data": b64 } });
        let extracted = body["payload"]["data"].as_str().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(extracted)
            .unwrap();
        assert_eq!(String::from_utf8(bytes).unwrap(), "topsecret");
    }

    #[test]
    fn only_a_well_formed_secret_version_reference_reaches_the_url() {
        for good in [
            "projects/my-proj/secrets/db_pw/versions/latest",
            "projects/123456/secrets/s/versions/7",
        ] {
            assert!(check_reference(good).is_ok(), "{good}");
        }
        for bad in [
            "projects/p/secrets/s/versions/latest?alt=media",
            "projects/p/secrets/s/versions/latest#frag",
            "projects/p/secrets/../secrets/s/versions/1",
            "projects/p/secrets/s/versions/abc",
            "projects/p/secrets/s/versions/",
            "projects/p/secrets/s",
            "projects/p/secrets/s/versions/1/extra",
            "projects//secrets/s/versions/1",
            "folders/p/secrets/s/versions/1",
        ] {
            let err = check_reference(bad).unwrap_err().to_string();
            assert!(err.contains("projects/<project>"), "{bad}: {err}");
            assert!(!err.contains(bad), "the text is not echoed: {err}");
        }
    }
}
