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
}

fn book() -> &'static Mutex<Book> {
    static BOOK: OnceLock<Mutex<Book>> = OnceLock::new();
    BOOK.get_or_init(|| Mutex::new(Book::default()))
}

/// Make the held values of `tenant`'s connection `name` exactly `values`:
/// new ones are held, ones it no longer has are released. Idempotent.
pub fn set_connection(tenant: &str, name: &str, values: Vec<String>) {
    let mut b = book().lock().unwrap_or_else(|e| e.into_inner());
    let key = (tenant.to_string(), name.to_string());
    let old = b.by_connection.get(&key).cloned().unwrap_or_default();
    for v in values.iter().filter(|v| !old.contains(v)) {
        crate::secrets::registry::hold_protected(v);
    }
    for v in old.iter().filter(|v| !values.contains(v)) {
        crate::secrets::registry::release_protected(v);
    }
    if values.is_empty() {
        b.by_connection.remove(&key);
    } else {
        b.by_connection.insert(key, values);
    }
}

/// Release everything connection `name` of `tenant` holds.
pub fn clear_connection(tenant: &str, name: &str) {
    set_connection(tenant, name, Vec::new());
}

/// Release everything every connection of `tenant` holds.
pub fn clear_tenant(tenant: &str) {
    let names: Vec<String> = {
        let b = book().lock().unwrap_or_else(|e| e.into_inner());
        b.by_connection
            .keys()
            .filter(|(t, _)| t == tenant)
            .map(|(_, n)| n.clone())
            .collect()
    };
    for n in names {
        clear_connection(tenant, &n);
    }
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
    if let Some(v) = values.iter().find(|v| v.trim().len() < MIN_VALUE_LEN) {
        let _ = v;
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
    all.extend(values);
    if all.len() > tenant_budget {
        return Err(format!(
            "credential capacity reached for tenant '{tenant}' ({tenant_budget} \
             distinct credential values across its connections); delete a connection first"
        ));
    }
    Ok(())
}

/// A stored connection holding a value the limits would refuse today: it
/// keeps working, with a warning naming it.
pub fn warn_if_over_limits(tenant: &str, name: &str, values: &[String]) {
    if values.iter().any(|v| v.trim().len() < MIN_VALUE_LEN) {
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
        // Replace: a's old value goes, the shared one stays held by b.
        set_connection(t, a, vec!["m1-a-new-value22".into()]);
        assert_eq!(
            crate::secrets::registry::redact("m1-a-only-value1"),
            "m1-a-only-value1"
        );
        clear_connection(t, a);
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
