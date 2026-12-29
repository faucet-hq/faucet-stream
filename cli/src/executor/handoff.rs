use super::Projection;
use crate::pipeline_state::lease::LeaseGuard;
use async_trait::async_trait;
use chrono::{DateTime, FixedOffset};
use faucet_core::{FaucetError, KeySuffix, StateKey, StateStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;

const VERSION: u32 = 1;
const MAX_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct CaptureSpec {
    pub(super) projection: Projection,
    pub(super) children: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Pending {
    version: u32,
    generation: String,
    capture: CaptureSpec,
    pub(super) clock: DateTime<FixedOffset>,
    previous: Option<Bookmark>,
    next: Option<Bookmark>,
    pub(super) records: Vec<Value>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Bookmark {
    value: Value,
}

pub(super) fn key(base: &str) -> String {
    StateKey::from_rendered(base)
        .with_suffix(KeySuffix::FanOut)
        .render()
}

pub(super) struct Journal {
    store: Arc<dyn StateStore>,
    base: String,
    key: String,
}

impl Journal {
    pub(super) fn new(store: Arc<dyn StateStore>, base: &str) -> Self {
        Self {
            store,
            base: base.into(),
            key: key(base),
        }
    }

    fn conflict(&self) -> FaucetError {
        FaucetError::State(format!(
            "fan-out handoff for '{}' changed concurrently",
            self.base
        ))
    }

    pub(super) fn check_backend(&self) -> Result<(), FaucetError> {
        if !self.store.supports_compare_and_put() || !self.store.supports_compare_and_delete() {
            return Err(FaucetError::State(format!(
                "fan-out handoff for '{}' needs atomic conditional state writes and deletes",
                self.base
            )));
        }
        faucet_core::state::validate_state_key(&self.key)
    }

    pub(super) async fn load(
        &self,
        spec: Option<&CaptureSpec>,
    ) -> Result<Option<(Pending, Value)>, FaucetError> {
        let Some(raw) = self.store.get(&self.key).await? else {
            return Ok(None);
        };
        let pending: Pending = serde_json::from_value(raw.clone()).map_err(|_| {
            FaucetError::State(format!("fan-out handoff for '{}' is unreadable", self.base))
        })?;
        if pending.version != VERSION || spec != Some(&pending.capture) {
            return Err(FaucetError::State(format!(
                "fan-out handoff for '{}' requires the saved child selection and projection",
                self.base
            )));
        }
        self.check_bookmark(&pending).await?;
        Ok(Some((pending, raw)))
    }

    async fn check_bookmark(&self, pending: &Pending) -> Result<(), FaucetError> {
        let current = self.store.get(&self.base).await?;
        if !bookmark_matches(&current, pending.previous.as_ref())
            && !pending
                .next
                .as_ref()
                .is_some_and(|next| current.as_ref() == Some(&next.value))
        {
            return Err(self.conflict());
        }
        Ok(())
    }

    pub(super) async fn publish(
        &self,
        spec: CaptureSpec,
        generation: &str,
        clock: DateTime<FixedOffset>,
        held: &HeldBookmark,
        records: Vec<Value>,
    ) -> Result<(Pending, Value), FaucetError> {
        let pending = Pending {
            version: VERSION,
            generation: generation.into(),
            capture: spec,
            clock,
            previous: held
                .previous
                .lock()
                .await
                .clone()
                .map(|value| Bookmark { value }),
            next: held
                .next
                .lock()
                .await
                .clone()
                .map(|value| Bookmark { value }),
            records,
        };
        self.check_bookmark(&pending).await?;
        let mut size = JournalSize(0);
        let serialized = serde_json::to_writer(&mut size, &pending);
        if size.0 > MAX_JOURNAL_BYTES {
            return Err(FaucetError::BudgetExceeded {
                budget: "fan-out handoff bytes".into(),
                limit: MAX_JOURNAL_BYTES,
                actual: size.0,
            });
        }
        serialized.map_err(|_| self.serialization_error())?;
        let raw = serde_json::to_value(&pending).map_err(|_| self.serialization_error())?;
        if !self.store.compare_and_put(&self.key, None, &raw).await? {
            return Err(self.conflict());
        }
        Ok((pending, raw))
    }

    fn serialization_error(&self) -> FaucetError {
        FaucetError::State(format!(
            "fan-out handoff for '{}' cannot be serialized",
            self.base
        ))
    }
}

fn bookmark_matches(current: &Option<Value>, expected: Option<&Bookmark>) -> bool {
    current.as_ref() == expected.map(|value| &value.value)
}

pub(super) struct Settlement {
    pub(super) row: String,
    pub(super) parent_key: Option<String>,
    journal: Journal,
    previous: Option<Bookmark>,
    next: Option<Bookmark>,
    raw: Value,
    lease: LeaseGuard,
    _watcher: Option<tokio_util::sync::DropGuard>,
}

impl Settlement {
    pub(super) fn new(
        (row, parent_key): (String, Option<String>),
        journal: Journal,
        pending: Pending,
        raw: Value,
        lease: LeaseGuard,
        watcher: Option<tokio_util::sync::DropGuard>,
    ) -> Self {
        Self {
            row,
            parent_key,
            journal,
            previous: pending.previous,
            next: pending.next,
            raw,
            lease,
            _watcher: watcher,
        }
    }

    pub(super) fn lost(&self) -> tokio_util::sync::CancellationToken {
        self.lease.lost()
    }

    pub(super) async fn settle(
        &self,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<(), FaucetError> {
        let journal = &self.journal;
        if self.lost().is_cancelled()
            || journal.store.get(&journal.key).await?.as_ref() != Some(&self.raw)
        {
            return Err(journal.conflict());
        }
        let current = journal.store.get(&journal.base).await?;
        if self.lost().is_cancelled() || cancel.is_cancelled() {
            return Err(journal.conflict());
        }
        if let Some(next) = &self.next {
            if current.as_ref() != Some(&next.value)
                && (!bookmark_matches(&current, self.previous.as_ref())
                    || !journal
                        .store
                        .compare_and_put(&journal.base, current.as_ref(), &next.value)
                        .await?)
            {
                return Err(journal.conflict());
            }
        } else if !bookmark_matches(&current, self.previous.as_ref()) {
            return Err(journal.conflict());
        }
        if self.lost().is_cancelled()
            || !journal
                .store
                .compare_and_delete(&journal.key, &self.raw)
                .await?
        {
            return Err(journal.conflict());
        }
        Ok(())
    }

    pub(super) async fn release(self) {
        self.lease.release().await;
    }
}

#[derive(Default)]
pub(super) struct HeldBookmark {
    previous: Mutex<Option<Value>>,
    next: Mutex<Option<Value>>,
}

impl HeldBookmark {
    pub(super) async fn hold(&self, previous: Option<Value>) {
        *self.previous.lock().await = previous;
    }
}

#[async_trait]
impl StateStore for HeldBookmark {
    async fn get(&self, _key: &str) -> Result<Option<Value>, FaucetError> {
        let next = self.next.lock().await;
        match &*next {
            Some(value) => Ok(Some(value.clone())),
            None => Ok(self.previous.lock().await.clone()),
        }
    }

    async fn put(&self, _key: &str, value: &Value) -> Result<(), FaucetError> {
        *self.next.lock().await = Some(value.clone());
        Ok(())
    }

    async fn delete(&self, _key: &str) -> Result<(), FaucetError> {
        Err(FaucetError::State(
            "cannot delete a held fan-out bookmark".into(),
        ))
    }
}

struct JournalSize(u64);

impl std::io::Write for JournalSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len() as u64);
        if self.0 > MAX_JOURNAL_BYTES {
            return Err(std::io::Error::other(
                "fan-out handoff exceeds its size limit",
            ));
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::MemoryStateStore;
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn retirement_after_bookmark_write_is_retryable() {
        let store: Arc<dyn StateStore> = Arc::new(MemoryStateStore::new());
        let base = "pipeline::parent";
        let clock = "2026-12-28T00:00:00Z".parse().unwrap();
        let spec = CaptureSpec {
            projection: Projection::Paths(vec![vec!["id".into()]]),
            children: vec![("child".into(), "id".into())],
        };
        let held = HeldBookmark::default();
        held.hold(Some(Value::Null)).await;
        store.put(base, &Value::Null).await.unwrap();
        held.put(base, &json!(2)).await.unwrap();
        let journal = Journal::new(store.clone(), base);
        journal
            .publish(
                spec.clone(),
                "generation",
                clock,
                &held,
                vec![json!({"id": "one"})],
            )
            .await
            .unwrap();
        assert!(journal.load(None).await.is_err());
        assert_eq!(store.get(base).await.unwrap(), Some(Value::Null));

        store.put(base, &json!(2)).await.unwrap();
        let (pending, raw) = journal.load(Some(&spec)).await.unwrap().unwrap();
        assert_eq!(pending.records, [json!({"id":"one"})]);
        let lease = crate::pipeline_state::lease::try_acquire(store.clone(), base, "retry", false)
            .await
            .unwrap()
            .unwrap();
        let settlement =
            Settlement::new(("parent".into(), None), journal, pending, raw, lease, None);
        settlement.settle(&CancellationToken::new()).await.unwrap();
        settlement.release().await;
        assert!(store.get(&key(base)).await.unwrap().is_none());
        assert_eq!(store.get(base).await.unwrap(), Some(json!(2)));
    }
}
