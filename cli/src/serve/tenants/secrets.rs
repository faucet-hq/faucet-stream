//! The redaction set a tenant's connections hold (#1190 SERVE-API-M1).
//!
//! A tenant-chosen string under a credential-looking key is registered for
//! redaction process-wide, so it must be bounded and must go away with its
//! connection. Each connection's values are held through
//! [`crate::secrets::registry::hold_protected`] (reference-counted: two
//! connections sharing a value keep it until both are gone, and a value the
//! server pinned or registered itself is never removed by a release).
//!
//! Creating or replacing a connection is checked against the limits below;
//! a run that opens an already stored connection always registers its values
//! (refusing there would leave a credential unredacted), so an older, short
//! or over-budget connection keeps working.

use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, OnceLock};

/// Most credential values one provider spec may hold.
pub const MAX_VALUES_PER_CONNECTION: usize = 32;
/// Shortest credential value a new connection may hold: a shorter "secret"
/// cannot be redacted without rewriting ordinary words in every message.
pub const MIN_VALUE_LEN: usize = 8;
/// Longest credential value.
pub const MAX_VALUE_LEN: usize = 4_096;
/// Largest serialized provider spec.
pub const MAX_SPEC_BYTES: usize = 16 * 1024;
/// Most connections one tenant may hold.
pub const MAX_CONNECTIONS_PER_TENANT: usize = 100;
/// Most distinct protected values every tenant's connections may hold
/// together: the redaction matcher is rebuilt over all of them whenever one
/// changes, so the set is bounded for the process, not only per tenant.
pub const MAX_SERVER_SECRET_FORMS: usize = 65_536;
/// Most distinct protected values one tenant's connections may hold: a
/// per-tenant budget, so one tenant cannot use up another's.
pub const MAX_TENANT_SECRET_FORMS: usize = 4_096;

/// Values under a credential-looking key that are not credentials, and would
/// mask that word in every tenant's and admin's output if registered (the
/// redaction set is process-wide).
const NOT_SECRETS: &[&str] = &[
    "http", "https", "true", "false", "null", "none", "bearer", "basic", "token", "secret",
    "password", "default", "client", "admin", "user", "test", "oauth", "oauth2",
];

/// Whether a credential-keyed value is worth redacting: anything the
/// registry accepts except a common word.
pub fn plausible_secret(s: &str) -> bool {
    let t = s.trim();
    !NOT_SECRETS.iter().any(|w| t.eq_ignore_ascii_case(w))
}

/// Keys that name where a credential is (a path, a URL, a field), not the
/// credential itself.
fn is_locator_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    [
        "_path",
        "_url",
        "_uri",
        "_field",
        "_name",
        "_endpoint",
        "_header",
        "_pointer",
    ]
    .iter()
    .any(|s| k.ends_with(s))
}

/// Whether a provider-config key holds a credential.
pub fn is_secret_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    if is_locator_key(&k) || k == "client_id" || k == "token_type" {
        return false;
    }
    [
        "secret",
        "token",
        "password",
        "key",
        "credential",
        "assertion",
    ]
    .iter()
    .any(|needle| k.contains(needle))
}

/// Whether a provider-config key names a credential for the length check: an
/// explicit list, narrower than [`is_secret_key`] (which also redacts anything
/// containing `key`). A short value under a key that merely contains `key`
/// (a key id, a selector) is not a secret and is not refused.
pub fn is_credential_key(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    if is_locator_key(&k) || k == "client_id" || k == "token_type" {
        return false;
    }
    [
        "secret",
        "token",
        "password",
        "passphrase",
        "credential",
        "assertion",
        "api_key",
        "apikey",
        "private_key",
        "access_key",
    ]
    .iter()
    .any(|needle| k.contains(needle))
}

/// [`collect_secret_values`] restricted to [`is_credential_key`] keys.
pub fn collect_credential_values(value: &Value) -> Vec<String> {
    fn walk(v: &Value, credential: bool, out: &mut BTreeSet<String>) {
        match v {
            Value::String(s) if credential && plausible_secret(s) => {
                out.insert(s.clone());
            }
            Value::Object(m) => m
                .iter()
                .for_each(|(k, v)| walk(v, credential || is_credential_key(k), out)),
            Value::Array(a) => a.iter().for_each(|v| walk(v, credential, out)),
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    walk(value, false, &mut out);
    out.into_iter().collect()
}

/// Every credential-looking string in a provider spec, deduplicated.
pub fn collect_secret_values(value: &Value) -> Vec<String> {
    fn walk(v: &Value, secret: bool, out: &mut BTreeSet<String>) {
        match v {
            Value::String(s) if secret && plausible_secret(s) => {
                out.insert(s.clone());
            }
            Value::Object(m) => m
                .iter()
                .for_each(|(k, v)| walk(v, secret || is_secret_key(k), out)),
            Value::Array(a) => a.iter().for_each(|v| walk(v, secret, out)),
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    walk(value, false, &mut out);
    out.into_iter().collect()
}

#[derive(Default)]
struct Book {
    by_connection: HashMap<(String, String), Vec<String>>,
    /// Values whose connection was deleted or replaced while a run of the
    /// tenant may still be using them: still redacted, released once the
    /// tenant has no run in flight (E-S-3). One hold each.
    retired: Vec<(String, Vec<String>)>,
    /// Connections deleted since they were last stored: a run that opens one
    /// (it read the record just before the delete) must not re-add it to
    /// `by_connection`, where nothing would ever release it (E-C-7).
    deleted: std::collections::HashSet<(String, String)>,
}

fn book() -> &'static Mutex<Book> {
    static BOOK: OnceLock<Mutex<Book>> = OnceLock::new();
    BOOK.get_or_init(|| Mutex::new(Book::default()))
}

/// Make the held values of `tenant`'s connection `name` exactly `values`
/// because the connection was stored (created or replaced): new ones are
/// held, ones it no longer has are retired (released when the tenant's runs
/// are done). Idempotent.
pub fn set_connection(tenant: &str, name: &str, values: Vec<String>) {
    let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
    let key = (tenant.to_string(), name.to_string());
    b.deleted.remove(&key);
    replace_values(&mut b, key, tenant, values);
}

/// [`set_connection`] for a run that opened the stored connection. When the
/// connection was deleted meanwhile its values are retired at once instead of
/// being registered under a connection that no longer exists.
pub fn hold_for_run(tenant: &str, name: &str, values: Vec<String>) {
    let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
    let key = (tenant.to_string(), name.to_string());
    if b.deleted.contains(&key) {
        for v in &values {
            crate::secrets::registry::hold_protected(v);
        }
        if !values.is_empty() {
            b.retired.push((tenant.to_string(), values));
        }
        return;
    }
    replace_values(&mut b, key, tenant, values);
}

fn replace_values(b: &mut Book, key: (String, String), tenant: &str, values: Vec<String>) {
    let old = b.by_connection.get(&key).cloned().unwrap_or_default();
    for v in values.iter().filter(|v| !old.contains(v)) {
        crate::secrets::registry::hold_protected(v);
    }
    let dropped: Vec<String> = old.into_iter().filter(|v| !values.contains(v)).collect();
    if !dropped.is_empty() {
        b.retired.push((tenant.to_string(), dropped));
    }
    if values.is_empty() {
        b.by_connection.remove(&key);
    } else {
        b.by_connection.insert(key, values);
    }
}

/// The connection was deleted: its values are retired, and a run that opens
/// the deleted record afterwards retires its own values too.
pub fn clear_connection(tenant: &str, name: &str) {
    let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
    let key = (tenant.to_string(), name.to_string());
    b.deleted.insert(key.clone());
    replace_values(&mut b, key, tenant, Vec::new());
}

/// Whether `tenant` has retired values waiting for its runs to finish.
pub fn has_retired(tenant: &str) -> bool {
    let b = book().lock().unwrap_or_else(|e| e.into_inner());
    b.retired.iter().any(|(t, _)| t == tenant)
}

/// Release the retired values of `tenant` (its runs are done).
pub fn release_retired(tenant: &str) {
    let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
    let (mine, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut b.retired)
        .into_iter()
        .partition(|(t, _)| t == tenant);
    b.retired = rest;
    for (_, values) in mine {
        for v in values {
            crate::secrets::registry::release_protected(&v);
        }
    }
}

/// How often, and for how long, a tenant's retired values wait for its runs.
const RETIRE_POLL: std::time::Duration = std::time::Duration::from_secs(30);
const RETIRE_MAX_POLLS: u32 = 2 * 60 * 24;

/// Release `tenant`'s retired values at once when it has no run in flight, else
/// once it has none, polling in the background (one task per tenant); after a day they are released anyway.
pub async fn release_when_idle(state: &crate::serve::state::ServerState, tenant: &str) {
    if !has_retired(tenant) {
        return;
    }
    // No run in flight: nothing can still be using the old values.
    if matches!(
        crate::serve::tenants::active_run_count(state, tenant).await,
        Ok(0)
    ) {
        release_retired(tenant);
        return;
    }
    watch_until_idle(state, tenant);
}

/// Poll in the background until `tenant` has no run in flight, then release
/// its retired values (one task per tenant).
pub fn watch_until_idle(state: &crate::serve::state::ServerState, tenant: &str) {
    static WATCHING: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    let watching = WATCHING.get_or_init(Default::default);
    if !watching
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(tenant.to_string())
    {
        return;
    }
    let state = state.clone();
    let tenant = tenant.to_string();
    tokio::spawn(async move {
        for _ in 0..RETIRE_MAX_POLLS {
            #[allow(clippy::disallowed_methods)]
            // a background poll of our own state, not a backend call
            tokio::time::sleep(RETIRE_POLL).await;
            if matches!(
                crate::serve::tenants::active_run_count(&state, &tenant).await,
                Ok(0)
            ) {
                break;
            }
        }
        release_retired(&tenant);
        watching
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&tenant);
    });
}

/// Release everything every connection of `tenant` holds (the tenant is
/// deleted: its runs are gone with it).
pub fn clear_tenant(tenant: &str) {
    {
        let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
        b.deleted.retain(|(t, _)| t != tenant);
        let names: Vec<(String, String)> = b
            .by_connection
            .keys()
            .filter(|(t, _)| t == tenant)
            .cloned()
            .collect();
        for key in names {
            if let Some(values) = b.by_connection.remove(&key) {
                for v in values {
                    crate::secrets::registry::release_protected(&v);
                }
            }
        }
    }
    release_retired(tenant);
}

/// Distinct values `tenant` holds across its connections other than `name`.
fn tenant_values_except(tenant: &str, name: &str) -> BTreeSet<String> {
    let b = book().lock().unwrap_or_else(|e| e.into_inner());
    b.by_connection
        .iter()
        .filter(|((t, n), _)| t == tenant && n != name)
        .flat_map(|(_, v)| v.iter().cloned())
        .collect()
}

/// Distinct values held by every connection (and retired value) other than
/// `tenant`'s connection `name`, plus `extra`.
fn server_values_except(tenant: &str, name: &str, extra: &[String]) -> usize {
    let b = book().lock().unwrap_or_else(|e| e.into_inner());
    let mut all: BTreeSet<&String> = b
        .by_connection
        .iter()
        .filter(|((t, n), _)| !(t == tenant && n == name))
        .flat_map(|(_, v)| v.iter())
        .chain(b.retired.iter().flat_map(|(_, v)| v.iter()))
        .collect();
    all.extend(extra.iter());
    all.len()
}

/// Check a provider spec about to be stored for `tenant`'s connection `name`
/// against the limits (a refusal text names the limit).
pub fn check_new_spec(tenant: &str, name: &str, spec: &Value) -> Result<(), String> {
    check_new_spec_within(tenant, name, spec, MAX_TENANT_SECRET_FORMS)
}

fn check_new_spec_within(
    tenant: &str,
    name: &str,
    spec: &Value,
    tenant_budget: usize,
) -> Result<(), String> {
    let size = serde_json::to_vec(spec).map(|b| b.len()).unwrap_or(0);
    if size > MAX_SPEC_BYTES {
        return Err(format!(
            "provider: the spec is {size} bytes; the limit is {MAX_SPEC_BYTES}"
        ));
    }
    let values = collect_secret_values(spec);
    if values.len() > MAX_VALUES_PER_CONNECTION {
        return Err(format!(
            "provider: {} credential values; the limit is {MAX_VALUES_PER_CONNECTION} per connection",
            values.len()
        ));
    }
    if collect_credential_values(spec)
        .iter()
        .any(|v| v.trim().len() < MIN_VALUE_LEN)
    {
        return Err(format!(
            "provider: a credential value is shorter than {MIN_VALUE_LEN} characters; a value \
             that short cannot be redacted from logs without rewriting ordinary words"
        ));
    }
    if values.iter().any(|v| v.len() > MAX_VALUE_LEN) {
        return Err(format!(
            "provider: a credential value is longer than {MAX_VALUE_LEN} bytes"
        ));
    }
    let mut all = tenant_values_except(tenant, name);
    all.extend(values.iter().cloned());
    let server_total = server_values_except(tenant, name, &values);
    if server_total > MAX_SERVER_SECRET_FORMS {
        return Err(format!(
            "credential capacity reached on this server ({MAX_SERVER_SECRET_FORMS} distinct \
             credential values across all tenants); try again later or delete unused connections"
        ));
    }
    if all.len() > tenant_budget {
        return Err(format!(
            "credential capacity reached for tenant '{tenant}' ({tenant_budget} \
             distinct credential values across its connections); delete a connection first"
        ));
    }
    Ok(())
}

/// A stored connection holding a credential the limits would refuse today:
/// it keeps working, with one warning (and one count) per connection per
/// process, not one per run.
pub fn warn_if_over_limits(tenant: &str, name: &str, spec: &Value) {
    static WARNED: OnceLock<Mutex<std::collections::HashSet<(String, String)>>> = OnceLock::new();
    if !collect_credential_values(spec)
        .iter()
        .any(|v| v.trim().len() < MIN_VALUE_LEN)
    {
        return;
    }
    let first = WARNED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((tenant.to_string(), name.to_string()));
    if first {
        crate::serve::tenants::metrics::record_short_credential(tenant);
        tracing::warn!(
            tenant,
            connection = name,
            "a stored connection holds a credential shorter than {MIN_VALUE_LEN} characters; \
             it still works, but a new connection with one is refused"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(token: &str) -> Value {
        json!({"type": "static", "config": {"token": token, "token_path": "$.access_token"}})
    }

    #[test]
    fn values_are_collected_from_credential_keys_not_locators() {
        let v = collect_secret_values(&json!({
            "config": {"token": "abcdefgh1", "token_path": "$.a", "client_id": "cid",
                       "nested": {"password": ["pw-long-value-1"]}, "token": "https"}
        }));
        // The later duplicate `token` key wins in the JSON object, "https" is
        // a common word and not collected.
        assert_eq!(v, vec!["pw-long-value-1".to_string()]);
        assert!(!is_secret_key("token_path"));
        assert!(!is_secret_key("api_key_field"));
        assert!(is_secret_key("client_secret"));
    }

    #[test]
    fn a_connection_replaced_or_deleted_frees_its_values_and_sharing_is_counted() {
        let (t, a, b) = ("m1-acme", "a", "b");
        set_connection(
            t,
            a,
            vec!["m1-shared-secret-value".into(), "m1-a-only-value1".into()],
        );
        set_connection(t, b, vec!["m1-shared-secret-value".into()]);
        assert_eq!(crate::secrets::registry::redact("m1-a-only-value1"), "***");
        // Replace: a's old value is retired, not released at once: a run of
        // the tenant may still be using it (E-S-3). It stays redacted until
        // the tenant's runs are done.
        set_connection(t, a, vec!["m1-a-new-value22".into()]);
        assert_eq!(crate::secrets::registry::redact("m1-a-only-value1"), "***");
        assert!(has_retired(t));
        release_retired(t);
        assert_eq!(
            crate::secrets::registry::redact("m1-a-only-value1"),
            "m1-a-only-value1"
        );
        assert!(!has_retired(t));
        clear_connection(t, a);
        release_retired(t);
        assert_eq!(
            crate::secrets::registry::redact("m1-shared-secret-value"),
            "***"
        );
        clear_tenant(t);
        assert_eq!(
            crate::secrets::registry::redact("m1-shared-secret-value"),
            "m1-shared-secret-value"
        );
    }

    /// A run that opens a connection deleted a moment before does not leave
    /// its values registered under a connection that no longer exists; a
    /// connection stored again is live again (E-C-7).
    #[test]
    fn a_run_opening_a_deleted_connection_retires_its_values() {
        let (t, n) = ("e7-acme", "gone");
        set_connection(t, n, vec!["e7-first-secret-value".into()]);
        clear_connection(t, n);
        hold_for_run(t, n, vec!["e7-late-secret-value".into()]);
        assert_eq!(
            crate::secrets::registry::redact("e7-late-secret-value"),
            "***"
        );
        let held = book()
            .lock()
            .unwrap()
            .by_connection
            .contains_key(&(t.into(), n.into()));
        assert!(!held);
        release_retired(t);
        assert_eq!(
            crate::secrets::registry::redact("e7-late-secret-value"),
            "e7-late-secret-value"
        );
        set_connection(t, n, vec!["e7-again-secret-value".into()]);
        hold_for_run(t, n, vec!["e7-again-secret-value".into()]);
        assert!(
            book()
                .lock()
                .unwrap()
                .by_connection
                .contains_key(&(t.into(), n.into()))
        );
        clear_tenant(t);
    }

    #[test]
    fn only_credential_keys_are_held_to_the_length_minimum() {
        // A short value under a key that merely contains `key` is no secret.
        let spec = json!({"type": "api", "config": {"key_in": "header", "token": "abcdefgh-ok"}});
        assert!(check_new_spec("e7-t", "c", &spec).is_ok());
        let spec = json!({"config": {"api_key": "short"}});
        assert!(
            check_new_spec("e7-t", "c", &spec)
                .unwrap_err()
                .contains("shorter than 8")
        );
        assert!(is_credential_key("refresh_token") && is_credential_key("client_secret"));
        assert!(!is_credential_key("key_id") && !is_credential_key("token_path"));
    }

    #[test]
    fn limits_refuse_what_the_server_cannot_redact() {
        assert!(check_new_spec("m1-t", "c", &spec("abcdefgh-ok")).is_ok());
        assert!(
            check_new_spec("m1-t", "c", &spec("short7!"))
                .unwrap_err()
                .contains("shorter than 8")
        );
        let many: serde_json::Map<String, Value> = (0..=MAX_VALUES_PER_CONNECTION)
            .map(|i| (format!("key{i}"), json!(format!("value-number-{i:04}"))))
            .collect();
        assert!(
            check_new_spec("m1-t", "c", &json!({"config": many}))
                .unwrap_err()
                .contains("limit is 32")
        );
        let big = json!({"config": {"token": "x".repeat(MAX_SPEC_BYTES)}});
        assert!(
            check_new_spec("m1-t", "c", &big)
                .unwrap_err()
                .contains("bytes")
        );
        let long = json!({"config": {"token": "y".repeat(MAX_VALUE_LEN + 1)}});
        assert!(
            check_new_spec("m1-t", "c", &long)
                .unwrap_err()
                .contains("longer")
        );
    }

    #[test]
    fn the_per_tenant_budget_refuses_only_that_tenants_creates() {
        // A small budget: holding thousands of real forms would make every
        // concurrent redaction in the test process recompile its matcher.
        let held: Vec<String> = (0..6).map(|i| format!("m1-budget-value-{i:06}")).collect();
        set_connection("m1-full", "c0", held);
        let err = check_new_spec_within("m1-full", "new", &spec("another-value-1"), 6).unwrap_err();
        assert!(err.contains("capacity"), "{err}");
        // Another tenant is unaffected, and replacing a connection the full
        // tenant already holds (its own values leave the count) still works.
        assert!(check_new_spec_within("m1-other", "new", &spec("another-value-1"), 6).is_ok());
        assert!(check_new_spec_within("m1-full", "c0", &spec("another-value-1"), 6).is_ok());
        clear_tenant("m1-full");
        assert!(check_new_spec_within("m1-full", "new", &spec("another-value-1"), 6).is_ok());
    }
}
