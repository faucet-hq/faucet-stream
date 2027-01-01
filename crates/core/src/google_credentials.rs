//! Google credential JSON (a service-account key, an `authorized_user` or
//! `external_account` file) a config hands to a Google client library.
//! Re-exported from [`crate::resolve`].
//!
//! A config the host does not trust (one run under a reference policy with
//! path roots) may use only a `service_account` key, and the key's
//! `token_uri` must pass that policy: the library posts to it while the
//! client is built, outside the policy's other checks.

use crate::error::FaucetError;
use crate::resolve::ReferencePolicy;
use std::sync::Arc;

/// The largest key file read to check it.
const MAX_KEY_FILE_BYTES: u64 = 1 << 20;

/// The policy a config the host does not trust runs under, if the current
/// task runs one.
fn caller_policy() -> Option<Arc<ReferencePolicy>> {
    match crate::http::current_reference_policy() {
        Some(p) => p.path_roots().is_some().then_some(p),
        None if crate::resolve::scoped_host_credentials().is_none()
            && crate::resolve::unscoped_host_credentials_denied() =>
        {
            Some(Arc::new(
                ReferencePolicy::deny_all().any_url_scheme().any_url_host(),
            ))
        }
        None => None,
    }
}

fn refused(connector: &str, field: &str, reason: impl std::fmt::Display) -> FaucetError {
    FaucetError::Config(format!("{connector}: `{field}`: {reason}"))
}

fn check_json(
    policy: &ReferencePolicy,
    connector: &str,
    field: &str,
    json: &str,
    object_store: bool,
) -> Result<(), FaucetError> {
    let Ok(key) = serde_json::from_str::<serde_json::Value>(json) else {
        return Err(refused(
            connector,
            field,
            "the credential JSON does not parse",
        ));
    };
    let kind = key.get("type").and_then(|t| t.as_str()).unwrap_or("");
    if kind != "service_account" {
        return Err(refused(
            connector,
            field,
            format!(
                "credentials of type `{kind}` are not accepted for this config; use a \
                 service-account key (`type: service_account`)"
            ),
        ));
    }
    if let Some(uri) = key.get("token_uri") {
        let Some(uri) = uri.as_str() else {
            return Err(refused(connector, field, "`token_uri` must be a string"));
        };
        policy
            .check_url(uri)
            .map_err(|e| refused(connector, field, format!("`token_uri` {}", e.reason)))?;
    }
    if object_store {
        if let Some(url) = key.get("gcs_base_url") {
            let Some(url) = url.as_str() else {
                return Err(refused(connector, field, "`gcs_base_url` must be a string"));
            };
            policy
                .check_url(url)
                .map_err(|e| refused(connector, field, format!("`gcs_base_url` {}", e.reason)))?;
        }
        if key
            .get("disable_oauth")
            .is_some_and(|v| v != &serde_json::Value::Bool(false))
        {
            return Err(refused(
                connector,
                field,
                "`disable_oauth` is not accepted for this config",
            ));
        }
    }
    Ok(())
}

/// Check Google credential JSON a `connector` was given in `field` before the
/// client is built. In a task running a config the host does not trust, only
/// a `service_account` key is accepted and its `token_uri` must pass that
/// task's reference policy; elsewhere nothing is checked.
pub fn check_google_credentials(
    connector: &str,
    field: &str,
    json: &str,
) -> Result<(), FaucetError> {
    match caller_policy() {
        Some(policy) => check_json(&policy, connector, field, json, false),
        None => Ok(()),
    }
}

/// [`check_google_credentials`] for a key file at `path`, read only when the
/// task runs a config the host does not trust.
pub fn check_google_credentials_file(
    connector: &str,
    field: &str,
    path: &std::path::Path,
) -> Result<(), FaucetError> {
    check_file(connector, field, path, false)
}

/// [`check_google_credentials`] for a key an `object_store` GCS client reads,
/// which also honours `gcs_base_url` (checked against the policy) and
/// `disable_oauth` (refused).
#[cfg_attr(not(feature = "staging"), allow(dead_code))]
pub(crate) fn check_object_store_credentials(
    connector: &str,
    field: &str,
    json: &str,
) -> Result<(), FaucetError> {
    match caller_policy() {
        Some(policy) => check_json(&policy, connector, field, json, true),
        None => Ok(()),
    }
}

/// [`read_google_credentials_file`] for a key an `object_store` GCS client
/// reads: the text returned is additionally checked the way
/// [`check_object_store_credentials`] checks it, and the client is built from
/// that text, never from the path.
#[cfg_attr(not(feature = "staging"), allow(dead_code))]
pub(crate) fn read_object_store_credentials_file(
    connector: &str,
    field: &str,
    path: &std::path::Path,
) -> Result<String, FaucetError> {
    let text = read_google_credentials_file(connector, field, path)?;
    check_object_store_credentials(connector, field, &text)?;
    Ok(text)
}

/// Read the Google key file at `path` once, for a client built from the text
/// returned: the file is opened under the path guard (and, in a task running a
/// config the host does not trust, through its reference policy's path roots,
/// refusing links), must be a regular file of at most 1 MiB, and, in such a
/// task, is validated as a `service_account` key on the very text returned.
/// A client built from this text never re-reads the path, so the key it uses is
/// the key that was checked, whatever the file becomes afterwards (#1168,
/// CORE-S04).
pub fn read_google_credentials_file(
    connector: &str,
    field: &str,
    path: &std::path::Path,
) -> Result<String, FaucetError> {
    use std::io::Read;
    let policy = caller_policy();
    // The path policy and the server's file guard speak first: nothing about a
    // path outside them (whether it exists, what kind of file it is) is read
    // or revealed by a stat.
    if let Some(p) = policy.as_deref().filter(|p| p.path_roots().is_some()) {
        p.check_path(&path.to_string_lossy())
            .map_err(|r| refused(connector, field, format!("'{}': {r}", path.display())))?;
    }
    crate::path_guard::check(path)?;
    // Stat before opening: opening a FIFO or device by name can block.
    if let Ok(meta) = std::fs::metadata(path)
        && !meta.is_file()
    {
        return Err(refused(
            connector,
            field,
            "the key file is not a regular file",
        ));
    }
    // A file that cannot be opened or read is an auth failure (the key is
    // missing); a refusal by the path policy stays a config error.
    let io_err = |e: &dyn std::fmt::Display| {
        FaucetError::Auth(format!("{connector}: `{field}`: reading the key file: {e}"))
    };
    let file = crate::path_guard::open_within(path, policy.as_deref()).map_err(|e| match e {
        FaucetError::Source(_) => io_err(&e),
        other => other,
    })?;
    let meta = file.metadata().map_err(|e| io_err(&e))?;
    if !meta.is_file() {
        return Err(refused(
            connector,
            field,
            "the key file is not a regular file",
        ));
    }
    let mut text = String::new();
    file.take(MAX_KEY_FILE_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|e| io_err(&e))?;
    if text.len() as u64 > MAX_KEY_FILE_BYTES {
        return Err(refused(
            connector,
            field,
            "the key file is larger than 1 MiB",
        ));
    }
    if let Some(policy) = policy {
        check_json(&policy, connector, field, &text, false)?;
    }
    Ok(text)
}

fn check_file(
    connector: &str,
    field: &str,
    path: &std::path::Path,
    object_store: bool,
) -> Result<(), FaucetError> {
    let Some(policy) = caller_policy() else {
        return Ok(());
    };
    let text = std::fs::File::open(path)
        .and_then(|f| {
            use std::io::Read;
            let mut text = String::new();
            f.take(MAX_KEY_FILE_BYTES).read_to_string(&mut text)?;
            Ok(text)
        })
        .map_err(|e| refused(connector, field, format!("reading the key file: {e}")))?;
    check_json(&policy, connector, field, &text, object_store)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caller() -> Arc<ReferencePolicy> {
        Arc::new(
            ReferencePolicy::deny_all()
                .with_path_roots(["/srv/data"])
                .any_url_scheme()
                .any_url_host(),
        )
    }

    const SA: &str =
        r#"{"type": "service_account", "token_uri": "https://oauth2.googleapis.com/token"}"#;

    #[tokio::test]
    async fn inline_credentials_other_than_service_accounts_are_refused() {
        let user =
            r#"{"type": "authorized_user", "token_uri": "https://oauth2.googleapis.com/token"}"#;
        let external = r#"{"type": "external_account", "credential_source": {"url": "http://169.254.169.254/x"}}"#;
        crate::http::with_reference_policy(caller(), async {
            for json in [user, external, "{}", "not json"] {
                let err = check_google_credentials("pubsub", "credentials", json)
                    .unwrap_err()
                    .to_string();
                assert!(err.contains("pubsub: `credentials`"), "{err}");
            }
            assert!(check_google_credentials("pubsub", "credentials", SA).is_ok());
            assert!(
                check_google_credentials("pubsub", "credentials", r#"{"type": "service_account"}"#)
                    .is_ok()
            );
        })
        .await;
        crate::http::with_reference_policy(Arc::new(ReferencePolicy::open()), async {
            assert!(check_google_credentials("pubsub", "credentials", user).is_ok());
        })
        .await;
    }

    /// #1168 CORE-S04: a key file is read once, as a regular file within the
    /// size bound; the text returned is what a client is built from.
    #[test]
    fn a_key_file_is_read_once_as_a_bounded_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let key = dir.path().join("key.json");
        std::fs::write(&key, SA).unwrap();
        assert_eq!(
            read_google_credentials_file("pubsub", "credentials", &key).unwrap(),
            SA
        );
        let err = read_google_credentials_file("pubsub", "credentials", dir.path())
            .unwrap_err()
            .to_string();
        assert!(err.contains("pubsub: `credentials`"), "{err}");
        let big = dir.path().join("big.json");
        std::fs::write(&big, vec![b' '; (MAX_KEY_FILE_BYTES + 1) as usize]).unwrap();
        let err = read_google_credentials_file("pubsub", "credentials", &big)
            .unwrap_err()
            .to_string();
        assert!(err.contains("larger than 1 MiB"), "{err}");
        let missing = dir.path().join("none.json");
        assert!(read_google_credentials_file("pubsub", "credentials", &missing).is_err());
    }

    /// For a caller's config the text returned is the text that was checked: a
    /// non-service-account key is refused from the same read.
    #[tokio::test]
    async fn a_callers_key_file_is_validated_on_the_text_read() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user.json");
        std::fs::write(&user, r#"{"type": "authorized_user"}"#).unwrap();
        let ok = dir.path().join("sa.json");
        std::fs::write(&ok, SA).unwrap();
        // The key's `token_uri` is held to the policy's URL rules too, so the
        // policy must allow Google's https token endpoint for the valid key.
        let policy = Arc::new(
            ReferencePolicy::deny_all()
                .with_path_roots([dir.path()])
                .any_url_scheme()
                .any_url_host(),
        );
        crate::http::with_reference_policy(policy, async {
            assert!(read_google_credentials_file("pubsub", "credentials", &user).is_err());
            assert_eq!(
                read_google_credentials_file("pubsub", "credentials", &ok).unwrap(),
                SA
            );
        })
        .await;
    }

    /// A path outside the caller's roots is refused by the policy before any
    /// stat, so the answer never says what kind of file it is.
    #[tokio::test]
    async fn a_path_outside_the_roots_is_refused_before_it_is_inspected() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let policy = Arc::new(ReferencePolicy::deny_all().with_path_roots([root.path()]));
        crate::http::with_reference_policy(policy, async {
            let err = read_google_credentials_file("pubsub", "credentials", outside.path())
                .unwrap_err()
                .to_string();
            assert!(!err.contains("regular file"), "{err}");
            assert!(err.contains("pubsub: `credentials`"), "{err}");
        })
        .await;
    }

    #[tokio::test]
    async fn a_service_account_token_uri_must_be_googles_for_callers() {
        let internal =
            r#"{"type": "service_account", "token_uri": "http://169.254.169.254/token"}"#;
        let listed = Arc::new(
            ReferencePolicy::deny_all()
                .with_path_roots(["/srv/data"])
                .any_url_scheme()
                .with_url_hosts(["oauth2.googleapis.com", "accounts.google.com"]),
        );
        crate::http::with_reference_policy(listed, async {
            let err = check_google_credentials("spanner", "auth", internal)
                .unwrap_err()
                .to_string();
            assert!(err.contains("`token_uri`"), "{err}");
            let elsewhere = r#"{"type": "service_account", "token_uri": "https://tokens.example/t"}"#;
            assert!(check_google_credentials("spanner", "auth", elsewhere).is_err());
            assert!(check_google_credentials("spanner", "auth", SA).is_ok());
            let legacy = r#"{"type": "service_account", "token_uri": "https://accounts.google.com/o/oauth2/token"}"#;
            assert!(check_google_credentials("spanner", "auth", legacy).is_ok());
            let numeric = r#"{"type": "service_account", "token_uri": 7}"#;
            assert!(check_google_credentials("spanner", "auth", numeric).is_err());
        })
        .await;
        crate::http::with_reference_policy(caller(), async {
            assert!(check_google_credentials("spanner", "auth", internal).is_err());
        })
        .await;
    }

    #[tokio::test]
    async fn key_files_are_read_only_for_callers() {
        let dir = std::env::temp_dir().join(format!("faucet-gcred-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let user = dir.join("user.json");
        std::fs::write(&user, r#"{"type": "authorized_user"}"#).unwrap();
        let sa = dir.join("sa.json");
        std::fs::write(&sa, SA).unwrap();
        let missing = dir.join("missing.json");
        let open = Arc::new(ReferencePolicy::open());
        crate::http::with_reference_policy(open, async {
            assert!(check_google_credentials_file("bigquery", "auth", &missing).is_ok());
            assert!(check_google_credentials_file("bigquery", "auth", &user).is_ok());
        })
        .await;
        crate::http::with_reference_policy(caller(), async {
            assert!(check_google_credentials_file("bigquery", "auth", &user).is_err());
            assert!(check_google_credentials_file("bigquery", "auth", &sa).is_ok());
            let err = check_google_credentials_file("bigquery", "auth", &missing)
                .unwrap_err()
                .to_string();
            assert!(err.contains("reading the key file"), "{err}");
        })
        .await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn object_store_keys_have_their_endpoint_and_oauth_switch_checked_for_callers() {
        let redirected = r#"{"type": "service_account", "gcs_base_url": "http://169.254.169.254"}"#;
        let no_oauth = r#"{"type": "service_account", "disable_oauth": true}"#;
        let google = r#"{"type": "service_account", "gcs_base_url": "https://storage.googleapis.com", "disable_oauth": false}"#;
        let listed = Arc::new(
            ReferencePolicy::deny_all()
                .with_path_roots(["/srv/data"])
                .any_url_scheme()
                .with_url_hosts(["storage.googleapis.com"]),
        );
        crate::http::with_reference_policy(listed, async {
            let err = check_object_store_credentials("staging", "credentials", redirected)
                .unwrap_err()
                .to_string();
            assert!(err.contains("`gcs_base_url`"), "{err}");
            let err = check_object_store_credentials("staging", "credentials", no_oauth)
                .unwrap_err()
                .to_string();
            assert!(err.contains("`disable_oauth`"), "{err}");
            let numeric = r#"{"type": "service_account", "gcs_base_url": 7}"#;
            assert!(check_object_store_credentials("staging", "credentials", numeric).is_err());
            assert!(check_object_store_credentials("staging", "credentials", google).is_ok());
            assert!(check_google_credentials("staging", "credentials", no_oauth).is_ok());
            let user = r#"{"type": "authorized_user"}"#;
            assert!(check_object_store_credentials("staging", "credentials", user).is_err());
        })
        .await;
        crate::http::with_reference_policy(Arc::new(ReferencePolicy::open()), async {
            assert!(check_object_store_credentials("staging", "credentials", no_oauth).is_ok());
        })
        .await;
        let dir = std::env::temp_dir().join(format!("faucet-oscred-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("sa.json");
        std::fs::write(&file, no_oauth).unwrap();
        crate::http::with_reference_policy(caller(), async {
            assert!(read_object_store_credentials_file("staging", "credentials", &file).is_err());
        })
        .await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
    #[test]
    fn a_missing_key_file_is_an_auth_error_naming_the_field() {
        let dir = tempfile::tempdir().unwrap();
        let err =
            read_google_credentials_file("pubsub", "credentials", &dir.path().join("nope.json"))
                .unwrap_err();
        match err {
            FaucetError::Auth(m) => {
                assert!(
                    m.contains("pubsub: `credentials`: reading the key file"),
                    "{m}"
                );
            }
            other => panic!("expected Auth, got {other:?}"),
        }
    }

    #[test]
    fn a_readable_key_file_is_returned_verbatim() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k.json");
        std::fs::write(&path, SA).unwrap();
        let text = read_google_credentials_file("pubsub", "credentials", &path).unwrap();
        assert_eq!(text, SA);
    }

    #[test]
    fn a_key_path_that_is_a_directory_is_refused_before_it_is_opened() {
        let dir = tempfile::tempdir().unwrap();
        let err = read_google_credentials_file("pubsub", "credentials", dir.path()).unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)), "{err:?}");
        assert!(err.to_string().contains("not a regular file"), "{err}");
    }
}
