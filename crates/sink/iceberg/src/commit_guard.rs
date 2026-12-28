//! Fast-append guard for conforming REST catalogs and SQL catalogs with atomic metadata-pointer CAS.
//! Glue can omit its version condition. HMS has no fence on the final update.
//! Schema evolution's SDK action lacks the UUID requirement and cannot use this guard.

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use faucet_core::FaucetError;
use faucet_core::idempotency::{WatermarkCheck, check_watermark, parse_token_parts};
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};
use uuid::Uuid;

use crate::config::CatalogConfig;

pub(super) type ReadWatermark<'a> =
    dyn Fn(&TableMetadata, &str) -> std::result::Result<Option<String>, FaucetError> + Sync + 'a;

pub(super) struct Watermark<'a> {
    pub(super) scope: &'a str,
    pub(super) token: &'a str,
    pub(super) read: &'a ReadWatermark<'a>,
}

pub(super) enum CommitOutcome {
    Published(Table),
    AlreadyCommitted(Table),
}

pub(super) enum CommitFailure {
    Missing,
    Replaced,
    Ahead,
    Watermark(FaucetError),
    Catalog(Error),
    Interrupted(FaucetError),
}

pub(super) struct Resolution {
    pub(super) outcome: std::result::Result<CommitOutcome, CommitFailure>,
    pub(super) never_submitted: bool,
}

enum Stop {
    Match(Table),
    Failure(CommitFailure),
}

pub(super) struct CommitGuard<'a> {
    catalog: &'a dyn Catalog,
    ident: TableIdent,
    uuid: Uuid,
    watermark: Option<Watermark<'a>>,
    stop: Mutex<Option<Stop>>,
    loaded: AtomicBool,
    submitted: AtomicBool,
}

impl fmt::Debug for CommitGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommitGuard").finish_non_exhaustive()
    }
}

impl<'a> CommitGuard<'a> {
    /// Use for one SDK transaction containing fast append and optional watermark properties.
    pub(super) fn new(
        catalog: &'a dyn Catalog,
        config: &CatalogConfig,
        writer_table: &Table,
        watermark: Option<Watermark<'a>>,
    ) -> std::result::Result<Self, FaucetError> {
        if watermark.is_some() && !config.supports_guarded_tokens() {
            return Err(FaucetError::Config(
                "iceberg: guarded append requires atomic REST or SQL catalog updates".into(),
            ));
        }
        if watermark.as_ref().is_some_and(|w| !valid_token(w.token)) {
            return Err(FaucetError::Sink(
                "iceberg: invalid pending commit token".into(),
            ));
        }
        Ok(Self {
            catalog,
            ident: writer_table.identifier().clone(),
            uuid: writer_table.metadata().uuid(),
            watermark,
            stop: Mutex::new(None),
            loaded: AtomicBool::new(false),
            submitted: AtomicBool::new(false),
        })
    }

    fn stop(&self, decision: Stop) -> Error {
        *self.stop.lock().unwrap_or_else(|p| p.into_inner()) = Some(decision);
        Error::new(
            ErrorKind::PreconditionFailed,
            "iceberg: guarded append stopped",
        )
        .with_retryable(false)
    }

    pub(super) fn resolve(
        self,
        result: std::result::Result<Result<Table>, FaucetError>,
    ) -> Resolution {
        let never_submitted = result.is_ok() && !self.submitted.load(Ordering::Relaxed);
        let outcome = match result {
            Ok(Ok(_)) if never_submitted => Err(CommitFailure::Catalog(unsupported())),
            Ok(Ok(table)) => Ok(CommitOutcome::Published(table)),
            Ok(Err(err)) => match self.stop.into_inner().unwrap_or_else(|p| p.into_inner()) {
                Some(Stop::Match(table)) => Ok(CommitOutcome::AlreadyCommitted(table)),
                Some(Stop::Failure(failure)) => Err(failure),
                None => Err(CommitFailure::Catalog(err)),
            },
            Err(err) => Err(CommitFailure::Interrupted(err)),
        };
        Resolution {
            outcome,
            never_submitted,
        }
    }

    fn check_identity(&self, table: &Table) -> Result<()> {
        if table.identifier() != &self.ident || table.metadata().uuid() != self.uuid {
            return Err(self.stop(Stop::Failure(CommitFailure::Replaced)));
        }
        Ok(())
    }

    fn check_loaded(&self, table: &Table) -> Result<()> {
        self.check_identity(table)?;
        let Some(watermark) = &self.watermark else {
            return Ok(());
        };
        let stored = (watermark.read)(table.metadata(), watermark.scope)
            .map_err(|err| self.stop(Stop::Failure(CommitFailure::Watermark(err))))?;
        if stored.as_deref().is_some_and(|token| !valid_token(token)) {
            return Err(
                self.stop(Stop::Failure(CommitFailure::Watermark(FaucetError::Sink(
                    "iceberg: invalid visible commit token".into(),
                )))),
            );
        }
        match check_watermark(stored.as_deref(), watermark.token) {
            WatermarkCheck::Behind => Ok(()),
            WatermarkCheck::Committed
                if stored.as_deref().map(str::trim) == Some(watermark.token.trim()) =>
            {
                Err(self.stop(Stop::Match(table.clone())))
            }
            WatermarkCheck::Committed => Err(self.stop(Stop::Failure(CommitFailure::Ahead))),
            WatermarkCheck::Ahead => Err(self.stop(Stop::Failure(CommitFailure::Ahead))),
            _ => Err(
                self.stop(Stop::Failure(CommitFailure::Watermark(FaucetError::Sink(
                    "iceberg: unsupported watermark comparison".into(),
                )))),
            ),
        }
    }

    fn classify_missing(&self, err: Error) -> Error {
        if err.kind() == ErrorKind::TableNotFound {
            self.stop(Stop::Failure(CommitFailure::Missing))
        } else {
            err
        }
    }
}

fn valid_token(token: &str) -> bool {
    parse_token_parts(token).is_some_and(|(_, bookmark)| bookmark.is_some() || !token.contains('#'))
}

fn unsupported() -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        "iceberg: operation is outside the guarded append transaction",
    )
}

#[async_trait::async_trait]
impl Catalog for CommitGuard<'_> {
    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        self.loaded.store(false, Ordering::Relaxed);
        if ident != &self.ident {
            return Err(self.stop(Stop::Failure(CommitFailure::Replaced)));
        }
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|err| self.classify_missing(err))?;
        self.check_loaded(&table)?;
        self.loaded.store(true, Ordering::Relaxed);
        Ok(table)
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        if commit.identifier() != &self.ident || !self.loaded.swap(false, Ordering::Relaxed) {
            return Err(unsupported());
        }
        self.submitted.store(true, Ordering::Relaxed);
        let table = self
            .catalog
            .update_table(commit)
            .await
            .map_err(|err| self.classify_missing(err))?;
        self.check_identity(&table)?;
        Ok(table)
    }

    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        Err(unsupported())
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        Err(unsupported())
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        Err(unsupported())
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        Err(unsupported())
    }

    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        Err(unsupported())
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        Err(unsupported())
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        Err(unsupported())
    }

    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        Err(unsupported())
    }

    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        Err(unsupported())
    }

    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        Err(unsupported())
    }

    async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
        Err(unsupported())
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        Err(unsupported())
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::memory::MemoryCatalogBuilder;
    use iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema, Type,
    };
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::{CatalogBuilder, MemoryCatalog};
    use serde_json::json;

    async fn fixture() -> (MemoryCatalog, Table, CatalogConfig) {
        let catalog = MemoryCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([("warehouse".into(), "memory:///warehouse".into())]),
            )
            .await
            .unwrap();
        let ns = NamespaceIdent::new("ns".into());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let table = create_table(&catalog, &ns).await;
        let config = serde_json::from_value(json!({
            "type": "rest",
            "uri": "http://localhost:8181",
        }))
        .unwrap();
        (catalog, table, config)
    }

    async fn create_table(catalog: &MemoryCatalog, ns: &NamespaceIdent) -> Table {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        catalog
            .create_table(
                ns,
                TableCreation::builder()
                    .name("events".into())
                    .schema(schema)
                    .build(),
            )
            .await
            .unwrap()
    }

    fn append(table: &Table) -> Transaction {
        let tx = Transaction::new(table);
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!(
                "{}/data/{}.parquet",
                table.metadata().location(),
                Uuid::new_v4()
            ))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .build()
            .unwrap();
        tx.fast_append().add_data_files([file]).apply(tx).unwrap()
    }

    #[tokio::test]
    async fn append_and_match_use_the_loaded_main_snapshot() {
        let (catalog, table, config) = fixture().await;
        let token = faucet_core::idempotency::format_token_with_bookmark(1, Some(&json!(42)));
        let read = |meta: &TableMetadata, scope: &str| {
            assert_eq!(scope, "pipeline::row");
            Ok(meta.current_snapshot_id().map(|_| token.clone()))
        };
        let watermark = || Watermark {
            scope: "pipeline::row",
            token: &token,
            read: &read,
        };
        let guard = CommitGuard::new(&catalog, &config, &table, Some(watermark())).unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert!(!resolved.never_submitted);
        let Ok(CommitOutcome::Published(published)) = resolved.outcome else {
            panic!("expected append to publish");
        };
        assert_eq!(published.metadata().snapshots().len(), 1);

        let guard = CommitGuard::new(&catalog, &config, &table, Some(watermark())).unwrap();
        let result = append(&table).commit(&guard).await;
        assert!(!result.as_ref().unwrap_err().retryable());
        let resolved = guard.resolve(Ok(result));
        assert!(resolved.never_submitted);
        let Ok(CommitOutcome::AlreadyCommitted(matched)) = resolved.outcome else {
            panic!("expected match on current main");
        };
        assert_eq!(
            matched.metadata().current_snapshot_id(),
            published.metadata().current_snapshot_id()
        );
        assert_eq!(
            catalog
                .load_table(table.identifier())
                .await
                .unwrap()
                .metadata()
                .snapshots()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn same_sequence_with_a_different_bookmark_is_ahead() {
        let (catalog, table, config) = fixture().await;
        let token = faucet_core::idempotency::format_token_with_bookmark(1, Some(&json!(42)));
        let other = faucet_core::idempotency::format_token_with_bookmark(1, Some(&json!(43)));
        let read = |_: &TableMetadata, _: &str| Ok(Some(other.clone()));
        let guard = CommitGuard::new(
            &catalog,
            &config,
            &table,
            Some(Watermark {
                scope: "pipeline::row",
                token: &token,
                read: &read,
            }),
        )
        .unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert!(resolved.never_submitted);
        assert!(matches!(resolved.outcome, Err(CommitFailure::Ahead)));
    }

    #[tokio::test]
    async fn missing_and_replaced_tables_stop_even_without_a_watermark() {
        let (catalog, table, config) = fixture().await;
        catalog.drop_table(table.identifier()).await.unwrap();
        let guard = CommitGuard::new(&catalog, &config, &table, None).unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert!(resolved.never_submitted);
        assert!(matches!(resolved.outcome, Err(CommitFailure::Missing)));

        let replacement = create_table(&catalog, table.identifier().namespace()).await;
        assert_ne!(replacement.metadata().uuid(), table.metadata().uuid());
        let guard = CommitGuard::new(&catalog, &config, &table, None).unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert!(resolved.never_submitted);
        assert!(matches!(resolved.outcome, Err(CommitFailure::Replaced)));
    }

    #[tokio::test]
    async fn unproven_watermark_refuses_before_submission() {
        let (catalog, table, config) = fixture().await;
        let read = |_: &TableMetadata, _: &str| Err(FaucetError::Sink("unproven watermark".into()));
        let guard = CommitGuard::new(
            &catalog,
            &config,
            &table,
            Some(Watermark {
                scope: "pipeline::row",
                token: "0001",
                read: &read,
            }),
        )
        .unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert!(resolved.never_submitted);
        assert!(
            matches!(resolved.outcome, Err(CommitFailure::Watermark(FaucetError::Sink(message))) if message == "unproven watermark")
        );
    }

    #[tokio::test]
    async fn earlier_submission_and_interrupted_call_keep_files() {
        let (catalog, table, config) = fixture().await;
        let guard = CommitGuard::new(&catalog, &config, &table, None).unwrap();
        guard.submitted.store(true, Ordering::Relaxed);
        let resolved = guard.resolve(Ok(Err(Error::new(
            ErrorKind::CatalogCommitConflicts,
            "conflict",
        ))));
        assert!(!resolved.never_submitted);
        assert!(
            matches!(resolved.outcome, Err(CommitFailure::Catalog(err)) if err.kind() == ErrorKind::CatalogCommitConflicts)
        );

        let guard = CommitGuard::new(&catalog, &config, &table, None).unwrap();
        let resolved = guard.resolve(Err(FaucetError::Cancelled {
            operation: "commit".into(),
        }));
        assert!(!resolved.never_submitted);
        assert!(matches!(
            resolved.outcome,
            Err(CommitFailure::Interrupted(FaucetError::Cancelled { .. }))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_main_ref_conflict_reloads_and_checks_the_watermark_again() {
        let (catalog, table, config) = fixture().await;
        let token = faucet_core::idempotency::format_token_with_bookmark(1, Some(&json!(42)));
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let read = |meta: &TableMetadata, _: &str| {
            if reads.fetch_add(1, Ordering::Relaxed) == 0 {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current()
                        .block_on(append(&table).commit(&catalog))
                        .unwrap();
                });
            }
            Ok(meta.current_snapshot_id().map(|_| token.clone()))
        };
        let guard = CommitGuard::new(
            &catalog,
            &config,
            &table,
            Some(Watermark {
                scope: "pipeline::row",
                token: &token,
                read: &read,
            }),
        )
        .unwrap();
        let result = append(&table).commit(&guard).await;
        let resolved = guard.resolve(Ok(result));
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert!(!resolved.never_submitted);
        let Ok(CommitOutcome::AlreadyCommitted(table)) = resolved.outcome else {
            panic!("expected the retry to find the committed watermark");
        };
        assert_eq!(table.metadata().snapshots().len(), 1);
    }

    #[test]
    fn malformed_tokens_cannot_be_used_as_evidence() {
        assert!(valid_token("0001"));
        assert!(valid_token("0001#null"));
        assert!(!valid_token("0001#"));
        assert!(!valid_token("0001#invalid"));
        assert!(!valid_token("invalid#42"));
    }
}
