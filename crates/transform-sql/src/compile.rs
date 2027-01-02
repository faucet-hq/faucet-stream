//! Connection setup, reference-relation loading, and query validation.

use crate::config::{RelationSource, RelationSpec, SqlTransformConfig};
use crate::http::fetch_http_rows;
use crate::shovel::{records_to_record_batch, values_to_record_batch};
use duckdb::Connection;
use duckdb::vtab::arrow::{ArrowVTab, arrow_recordbatch_to_query_params};
use faucet_core::FaucetError;
use std::time::SystemTime;

const RESERVED: &str = "batch";

fn cfg_err(msg: impl Into<String>) -> FaucetError {
    FaucetError::Config(format!("sql transform: {}", msg.into()))
}

#[derive(PartialEq, Eq)]
pub(crate) struct FileStamp {
    pub(crate) modified: SystemTime,
    len: u64,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl FileStamp {
    pub(crate) fn read(path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path)?;
        Ok(Self {
            modified: metadata.modified()?,
            len: metadata.len(),
            #[cfg(unix)]
            identity: (
                metadata.dev(),
                metadata.ino(),
                metadata.ctime(),
                metadata.ctime_nsec(),
            ),
        })
    }
}

pub(crate) struct Reloadable {
    pub name: String,
    path: String,
    format: LookupFormat,
    pub last_stamp: FileStamp,
}

impl Reloadable {
    pub(crate) fn stamp(&self) -> std::io::Result<FileStamp> {
        FileStamp::read(&self.path)
    }

    pub(crate) fn statement(&self) -> String {
        self.format.statement(&self.name, &self.path)
    }
}

#[derive(Clone, Copy)]
enum LookupFormat {
    Csv { has_header: bool },
    Jsonl,
}

impl LookupFormat {
    fn statement(self, name: &str, path: &str) -> String {
        let path = sql_escape(path);
        let reader = match self {
            Self::Csv { has_header } => format!("read_csv_auto('{path}', header={has_header})"),
            Self::Jsonl => format!("read_json_auto('{path}', format='newline_delimited')"),
        };
        format!("CREATE OR REPLACE TABLE \"{name}\" AS SELECT * FROM {reader}")
    }
}

/// Largest `memory_limit` accepted, in bytes (16 GiB). A percentage is always
/// accepted; it is relative to the host.
pub const MAX_MEMORY_LIMIT_BYTES: u64 = 16 * 1024 * 1024 * 1024;

/// Most `threads` accepted.
pub const MAX_THREADS: usize = 256;

/// Validate a DuckDB `memory_limit` string (`<number>[ ]<unit>` with a unit of
/// B / KB / MB / GB / TB / KiB / MiB / GiB / TiB / bytes, or `<1..=100>%`)
/// and return its size in bytes (`0` for a percentage). The original string is
/// what DuckDB receives.
pub fn parse_memory_limit(text: &str) -> Result<u64, FaucetError> {
    let t = text.trim();
    let bad = || {
        cfg_err(format!(
            "memory_limit '{text}' is not a size like '512MB', '1 GiB' or '80%'"
        ))
    };
    if let Some(p) = t.strip_suffix('%') {
        let pct: u32 = p.trim().parse().map_err(|_| bad())?;
        if !(1..=100).contains(&pct) {
            return Err(bad());
        }
        return Ok(0);
    }
    let split = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .ok_or_else(bad)?;
    let (num, unit) = t.split_at(split);
    let value: f64 = num.parse().map_err(|_| bad())?;
    let factor: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "b" | "bytes" => 1.0,
        "kb" => 1e3,
        "mb" => 1e6,
        "gb" => 1e9,
        "tb" => 1e12,
        "kib" => 1024.0,
        "mib" => 1024.0 * 1024.0,
        "gib" => 1024.0 * 1024.0 * 1024.0,
        "tib" => 1024.0_f64.powi(4),
        _ => return Err(bad()),
    };
    let bytes = value * factor;
    if !bytes.is_finite() || bytes < 1.0 {
        return Err(bad());
    }
    if bytes > MAX_MEMORY_LIMIT_BYTES as f64 {
        return Err(cfg_err(format!(
            "memory_limit '{text}' exceeds the ceiling of 16 GiB"
        )));
    }
    Ok(bytes as u64)
}

/// Open an in-memory connection, apply pragmas, register the Arrow VTab, and
/// load every reference relation. Returns the connection + reload tracking.
pub(crate) fn build_connection(
    cfg: &SqlTransformConfig,
) -> Result<(Connection, Vec<Reloadable>), FaucetError> {
    validate_relation_names(&cfg.relations)?;
    let conn = Connection::open_in_memory().map_err(|e| cfg_err(format!("open duckdb: {e}")))?;
    let memory_limit = cfg.memory_limit.as_deref().unwrap_or("1GB");
    parse_memory_limit(memory_limit)?;
    if let Some(t) = cfg.threads
        && !(1..=MAX_THREADS).contains(&t)
    {
        return Err(cfg_err(format!(
            "threads must be between 1 and {MAX_THREADS}, got {t}"
        )));
    }
    conn.execute_batch(&format!("SET memory_limit='{}';", sql_escape(memory_limit)))
        .map_err(|e| cfg_err(format!("memory_limit: {e}")))?;
    if let Some(t) = cfg.threads {
        conn.execute_batch(&format!("SET threads={t};"))
            .map_err(|e| cfg_err(format!("threads: {e}")))?;
    }
    conn.register_table_function::<ArrowVTab>("arrow")
        .map_err(|e| cfg_err(format!("register arrow vtab: {e}")))?;

    let mut reloadables = Vec::new();
    for rel in &cfg.relations {
        if let Some(reloadable) = load_relation(&conn, rel)? {
            reloadables.push(reloadable);
        }
    }
    sandbox(&conn, &reloadables)?;
    Ok((conn, reloadables))
}

fn validate_relation_names(relations: &[RelationSpec]) -> Result<(), FaucetError> {
    let mut seen = std::collections::HashSet::new();
    for rel in relations {
        validate_ident(&rel.name)?;
        if rel.name.eq_ignore_ascii_case(RESERVED) {
            return Err(cfg_err("relation name 'batch' is reserved for the page"));
        }
        if !seen.insert(rel.name.to_ascii_lowercase()) {
            return Err(cfg_err(format!("duplicate relation name '{}'", rel.name)));
        }
    }
    Ok(())
}

/// Close the connection to the host: no file or network access beyond the
/// reloadable relation files, no extension install/autoload, and no further
/// `SET` (so a query cannot lift its own memory limit).
fn sandbox(conn: &Connection, reloadables: &[Reloadable]) -> Result<(), FaucetError> {
    let mut stmts = vec![
        "SET autoinstall_known_extensions=false;".to_string(),
        "SET autoload_known_extensions=false;".to_string(),
    ];
    if !reloadables.is_empty() {
        let paths: Vec<String> = reloadables
            .iter()
            .map(|r| format!("'{}'", sql_escape(&r.path)))
            .collect();
        stmts.push(format!("SET allowed_paths=[{}];", paths.join(", ")));
    }
    stmts.push("SET enable_external_access=false;".to_string());
    stmts.push("SET lock_configuration=true;".to_string());
    conn.execute_batch(&stmts.concat())
        .map_err(|e| cfg_err(format!("sandbox duckdb: {e}")))
}

fn validate_ident(name: &str) -> Result<(), FaucetError> {
    let ok = !name.is_empty()
        && name
            .chars()
            .next()
            .map(|c| c.is_ascii_alphabetic() || c == '_')
            .unwrap_or(false)
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ok {
        Ok(())
    } else {
        Err(cfg_err(format!("invalid relation name '{name}'")))
    }
}

fn load_relation(conn: &Connection, rel: &RelationSpec) -> Result<Option<Reloadable>, FaucetError> {
    match &rel.source {
        RelationSource::Csv { path, has_header } => load_file_relation(
            conn,
            rel,
            path,
            LookupFormat::Csv {
                has_header: *has_header,
            },
        ),
        RelationSource::Jsonl { path } => load_file_relation(conn, rel, path, LookupFormat::Jsonl),
        RelationSource::Values { columns, rows } => {
            if columns.is_empty() {
                return Err(cfg_err(format!(
                    "values relation '{}' has no columns",
                    rel.name
                )));
            }
            let batch = values_to_record_batch(columns, rows)?;
            let params = arrow_recordbatch_to_query_params(batch);
            conn.execute(
                &format!(
                    "CREATE OR REPLACE TABLE \"{}\" AS SELECT * FROM arrow(?, ?)",
                    rel.name
                ),
                params,
            )
            .map_err(|e| cfg_err(format!("load values relation '{}': {e}", rel.name)))?;
            Ok(None)
        }
        RelationSource::Http {
            url,
            method,
            headers,
            records_path,
        } => {
            // Fetch exactly once, here at compile time. The resulting DuckDB
            // table persists for the whole run (Http is never a Reloadable), so
            // no page re-hits the endpoint.
            let rows = fetch_http_rows(&rel.name, url, *method, headers, records_path.as_deref())?;
            if rows.is_empty() {
                return Err(cfg_err(format!(
                    "http relation '{}' fetched zero rows; a reference relation must have \
                     at least one row so its columns can be inferred",
                    rel.name
                )));
            }
            let batch = records_to_record_batch(&rows)
                .map_err(|e| cfg_err(format!("http relation '{}': {e}", rel.name)))?;
            crate::shovel::refuse_case_collisions(batch.schema_ref())
                .map_err(|e| cfg_err(format!("http relation '{}': {e}", rel.name)))?;
            let params = arrow_recordbatch_to_query_params(batch);
            conn.execute(
                &format!(
                    "CREATE OR REPLACE TABLE \"{}\" AS SELECT * FROM arrow(?, ?)",
                    rel.name
                ),
                params,
            )
            .map_err(|e| cfg_err(format!("load http relation '{}': {e}", rel.name)))?;
            Ok(None)
        }
    }
}

fn load_file_relation(
    conn: &Connection,
    rel: &RelationSpec,
    path: &str,
    format: LookupFormat,
) -> Result<Option<Reloadable>, FaucetError> {
    let path = relation_path(path)?;
    let stat = || {
        FileStamp::read(&path).map_err(|e| cfg_err(format!("stat relation '{}': {e}", rel.name)))
    };
    let before = rel.reload_on_change.then(stat).transpose()?;
    conn.execute_batch(&format.statement(&rel.name, &path))
        .map_err(|e| cfg_err(format!("load file relation '{}': {e}", rel.name)))?;
    let Some(last_stamp) = before else {
        return Ok(None);
    };
    if last_stamp != stat()? {
        return Err(cfg_err(format!(
            "relation '{}' changed while loading",
            rel.name
        )));
    }
    Ok(Some(Reloadable {
        name: rel.name.clone(),
        path,
        format,
        last_stamp,
    }))
}

/// The canonical absolute path DuckDB is given for a relation file. A leading
/// `~` is refused: DuckDB expands it to a home directory, while every other
/// reader takes it literally.
fn relation_path(path: &str) -> Result<String, FaucetError> {
    if path.starts_with('~') {
        return Err(cfg_err(format!(
            "reference relation path may not start with `~`; use an absolute path: {path}"
        )));
    }
    std::fs::canonicalize(path)
        .map(|p| p.to_string_lossy().into_owned())
        .map_err(|_| cfg_err(format!("reference relation file does not exist: {path}")))
}

/// Escape a string literal for safe interpolation inside a single-quoted SQL
/// string (e.g. a file path passed to `read_csv_auto('…')`).
pub(crate) fn sql_escape(s: &str) -> String {
    s.replace('\'', "''")
}

/// Whether a bind failure is about **column resolution** — the one class that
/// is genuinely unknowable at config-load time.
///
/// `batch`'s column schema comes from the first page at run time, so a query
/// selecting `batch` columns cannot be fully bound yet. Everything else —
/// syntax, a missing table, an unknown function — is a real defect and must
/// fail here rather than on page 1 of a production run.
///
/// This is the only residual text match in validation, scoped to one DuckDB
/// error family. It replaced a rule that fail-**opened**: it tolerated any
/// error whose text merely contained "batch", so a query joining a genuinely
/// missing `daily_batches` table was accepted (#654 H7).
fn is_column_resolution_error(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    // Both DuckDB wordings occur: unqualified ("Referenced column \"x\" not
    // found") and qualified/aliased ("Table \"b\" does not have a column
    // named \"x\"").
    m.contains("referenced column")
        || m.contains("does not have a column named")
        || (m.contains("binder error") && m.contains("group by"))
        // The placeholder's one column cannot match the page's column count.
        || m.contains("set operations can only apply to expressions with the same number")
}

#[allow(unsafe_code)]
pub(crate) fn validate_statement_count(query: &str) -> Result<(), FaucetError> {
    use duckdb::ffi;
    use std::ffi::{CStr, CString};
    use std::ptr::{null, null_mut};

    let query = CString::new(query).map_err(|_| cfg_err("query contains a NUL byte"))?;
    let mut db = null_mut();
    let mut conn = null_mut();
    let mut statements = null_mut();
    // SAFETY: DuckDB initializes each handle, and this call owns and releases them in reverse order.
    unsafe {
        if ffi::duckdb_open(null(), &mut db) != ffi::DuckDBSuccess {
            ffi::duckdb_close(&mut db);
            return Err(cfg_err("could not open the DuckDB query parser"));
        }
        if ffi::duckdb_connect(db, &mut conn) != ffi::DuckDBSuccess {
            ffi::duckdb_close(&mut db);
            return Err(cfg_err("could not connect the DuckDB query parser"));
        }
        let count = ffi::duckdb_extract_statements(conn, query.as_ptr(), &mut statements);
        let result = match count {
            1 => Ok(()),
            0 => {
                let error = ffi::duckdb_extract_statements_error(statements);
                if error.is_null() || CStr::from_ptr(error).to_bytes().is_empty() {
                    Err(cfg_err("query must contain exactly one SQL statement"))
                } else {
                    let message = CStr::from_ptr(error).to_string_lossy();
                    Err(FaucetError::Transform(format!(
                        "sql transform: invalid query: {message}"
                    )))
                }
            }
            _ => Err(cfg_err("query must contain exactly one SQL statement")),
        };
        ffi::duckdb_destroy_extracted(&mut statements);
        ffi::duckdb_disconnect(&mut conn);
        ffi::duckdb_close(&mut db);
        result
    }
}

/// Validate the query at config-load time, binding it against a
/// **placeholder** `batch` relation so table resolution actually happens.
///
/// Registering the placeholder is what lets this fail closed: previously no
/// `batch` existed during validation, so every "relation does not exist"
/// error had to be tolerated. Now only column resolution against the unknown
/// page schema is excused — see [`is_column_resolution_error`].
pub(crate) fn validate_query(conn: &Connection, query: &str) -> Result<(), FaucetError> {
    // Zero-row placeholder so `FROM batch` resolves. The real run replaces it
    // (`CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM arrow(...)`)
    // before the first page is transformed, so it cannot reach any output.
    conn.execute_batch(&format!(
        "CREATE OR REPLACE TEMP TABLE \"{RESERVED}\" AS \
         SELECT NULL AS __faucet_placeholder WHERE 1=0;"
    ))
    .map_err(|e| {
        FaucetError::Config(format!(
            "sql transform: could not register the `{RESERVED}` validation placeholder: {e}"
        ))
    })?;

    match conn.prepare(query) {
        Ok(_) => Ok(()),
        Err(e) => {
            let msg = e.to_string();
            if is_column_resolution_error(&msg) {
                Ok(())
            } else {
                Err(FaucetError::Transform(format!(
                    "sql transform: invalid query: {msg}"
                )))
            }
        }
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn memory_limits_are_parsed_and_capped() {
        for ok in ["512MB", "1 GiB", "1GB", "80%", "100%", "16GiB", "1.5GB"] {
            assert!(parse_memory_limit(ok).is_ok(), "{ok}");
        }
        for bad in [
            "0",
            "0MB",
            "-1",
            "abc",
            "17GiB",
            "101%",
            "0%",
            "",
            "12 parsecs",
        ] {
            assert!(parse_memory_limit(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn threads_are_bounded() {
        let cfg = |threads| crate::SqlTransformConfig {
            query: "SELECT 1".into(),
            relations: vec![],
            memory_limit: None,
            threads,
        };
        assert!(build_connection(&cfg(Some(0))).is_err());
        assert!(build_connection(&cfg(Some(257))).is_err());
        assert!(build_connection(&cfg(Some(2))).is_ok());
    }
}
