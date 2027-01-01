//! Transaction assembly over LogMiner rows. Pure.
//!
//! Rows arrive in SCN order without `COMMITTED_DATA_ONLY`, so changes are
//! buffered per transaction and released only when its `COMMIT` arrives; a
//! `ROLLBACK` discards the buffer. Within a transaction, the follow-up
//! `UPDATE` / `LOB_WRITE` rows LogMiner emits for LOB columns are folded into
//! the row's earlier change, and savepoint-rollback undo rows remove the
//! change they undo.

use std::collections::HashMap;

use faucet_common_oracle::{TypeFamily, normalize_datetime_text, typed_text_to_json_at};
use faucet_core::FaucetError;
use serde_json::{Map, Value, json};

use crate::config::OnUnsupported;
use crate::redo::{
    DmlKind, Image, LobChange, Resolved, apply_lob_all, is_full_rewrite_all, parse_dml,
    parse_lob_change,
};

/// `V$LOGMNR_CONTENTS.OPERATION_CODE` values the miner acts on.
pub mod op {
    /// `INSERT`.
    pub const INSERT: i64 = 1;
    /// `DELETE`.
    pub const DELETE: i64 = 2;
    /// `UPDATE`.
    pub const UPDATE: i64 = 3;
    /// `DDL`.
    pub const DDL: i64 = 5;
    /// `START`.
    pub const START: i64 = 6;
    /// `COMMIT`.
    pub const COMMIT: i64 = 7;
    /// `LOB_WRITE`.
    pub const LOB_WRITE: i64 = 10;
    /// `LOB_TRIM`.
    pub const LOB_TRIM: i64 = 11;
    /// `LOB_ERASE`.
    pub const LOB_ERASE: i64 = 29;
    /// `MISSING_SCN`: LogMiner found a gap in the redo it was given.
    pub const MISSING_SCN: i64 = 34;
    /// `ROLLBACK`.
    pub const ROLLBACK: i64 = 36;
    /// `XML DOC BEGIN` (binary XMLType).
    pub const XML_DOC_BEGIN: i64 = 68;
    /// `XML DOC WRITE` (binary XMLType).
    pub const XML_DOC_WRITE: i64 = 70;
    /// `XML DOC END` (binary XMLType).
    pub const XML_DOC_END: i64 = 71;
    /// `UNSUPPORTED`.
    pub const UNSUPPORTED: i64 = 255;
}

/// One (continuation-assembled) `V$LOGMNR_CONTENTS` row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LogRow {
    /// `SCN`.
    pub scn: u64,
    /// `OPERATION_CODE`.
    pub op: i64,
    /// `RAWTOHEX(XID)`.
    pub xid: String,
    /// `SEG_OWNER`.
    pub owner: Option<String>,
    /// `TABLE_NAME`.
    pub table: Option<String>,
    /// `SQL_REDO`, with `CSF` continuation rows joined.
    pub redo: String,
    /// `ROW_ID`.
    pub row_id: Option<String>,
    /// `ROLLBACK = 1`: the row undoes an earlier change (savepoint rollback).
    pub rollback: bool,
    /// `TIMESTAMP`, rendered by the session NLS format.
    pub timestamp: Option<String>,
    /// `INFO`.
    pub info: Option<String>,
}

/// Joins `CSF = 1` continuation rows (a `SQL_REDO` longer than 4000 bytes is
/// split across consecutive rows) into one [`LogRow`].
#[derive(Debug, Default)]
pub struct Assembler {
    pending: Option<LogRow>,
}

impl Assembler {
    /// Feed a raw row; returns the completed row once its last piece arrives.
    pub fn push(&mut self, row: LogRow, continues: bool) -> Option<LogRow> {
        let row = match self.pending.take() {
            Some(mut head) => {
                head.redo.push_str(&row.redo);
                head
            }
            None => row,
        };
        if continues {
            self.pending = Some(row);
            None
        } else {
            Some(row)
        }
    }
}

/// Column types of one table, by column name.
pub type TableColumns = HashMap<String, ColumnType>;

/// Column types per `(owner, table)`, for typing redo literals. Nested by
/// owner then table so an event's table is found with borrowed names, not a
/// cloned `(String, String)` key per event (CDC-L11).
#[derive(Debug, Default, Clone)]
pub struct TableMeta {
    owners: HashMap<String, HashMap<String, TableColumns>>,
}

impl TableMeta {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one column of `owner.table`.
    pub fn insert_column(&mut self, owner: String, table: String, column: String, ty: ColumnType) {
        self.owners
            .entry(owner)
            .or_default()
            .entry(table)
            .or_default()
            .insert(column, ty);
    }

    /// Whether `owner.table` has any column metadata.
    pub fn contains(&self, owner: &str, table: &str) -> bool {
        self.get(owner, table).is_some()
    }

    /// The columns of `owner.table`.
    pub fn get(&self, owner: &str, table: &str) -> Option<&TableColumns> {
        self.owners.get(owner)?.get(table)
    }

    #[cfg(test)]
    pub fn with_table(
        mut self,
        owner: &str,
        table: &str,
        columns: impl IntoIterator<Item = (String, ColumnType)>,
    ) -> Self {
        for (c, ty) in columns {
            self.insert_column(owner.into(), table.into(), c, ty);
        }
        self
    }
}

/// A column's type family and, for a timestamp, its fractional digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnType {
    pub family: TypeFamily,
    pub digits: Option<u8>,
}

impl From<TypeFamily> for ColumnType {
    fn from(family: TypeFamily) -> Self {
        Self {
            family,
            digits: None,
        }
    }
}

/// The kind of a captured change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOp {
    /// Row inserted.
    Insert,
    /// Row updated.
    Update,
    /// Row deleted.
    Delete,
    /// DDL on a captured table.
    Ddl,
    /// `TRUNCATE` of a captured table.
    Truncate,
}

impl EventOp {
    fn code(self) -> &'static str {
        match self {
            EventOp::Insert => "i",
            EventOp::Update => "u",
            EventOp::Delete => "d",
            EventOp::Ddl => "ddl",
            EventOp::Truncate => "truncate",
        }
    }
}

/// One change inside a transaction.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Identity within the miner (for savepoint undo).
    pub id: u64,
    /// Kind.
    pub op: EventOp,
    /// Owner.
    pub owner: String,
    /// Table.
    pub table: String,
    /// Before image (`update` / `delete`).
    pub before: Option<Image>,
    /// After image (`insert` / `update`).
    pub after: Option<Image>,
    /// `ROW_ID`, for folding follow-up rows.
    pub row_id: Option<String>,
    /// SCN of the change.
    pub scn: u64,
    /// Statement text (`ddl` / `truncate`).
    pub sql: Option<String>,
}

/// A committed transaction ready to emit.
#[derive(Debug, Clone, PartialEq)]
pub struct Committed {
    /// Transaction id.
    pub xid: String,
    /// Commit SCN.
    pub commit_scn: u64,
    /// Commit timestamp.
    pub timestamp: Option<String>,
    /// Captured changes, in order.
    pub events: Vec<Event>,
}

/// How one redo row changed the transaction's events, so a savepoint
/// rollback's undo row can revert exactly that step.
#[derive(Debug, Clone)]
enum PieceKind {
    Created(DmlKind),
    Folded { prev_after: Image },
}

#[derive(Debug, Clone)]
struct Piece {
    event_id: u64,
    row_id: Option<String>,
    kind: PieceKind,
}

/// The LOB changes a transaction made to one column of one event, applied
/// together when the transaction next needs that row: LogMiner logs one write
/// as several rows, in no guaranteed order.
#[derive(Debug)]
struct PendingLob {
    event_id: u64,
    column: String,
    /// The value the changes apply to; `None` when it predates the window.
    base: Option<Resolved>,
    /// The event was created for these changes alone.
    synthesized: bool,
    changes: Vec<LobChange>,
    /// The first row, for error context.
    row: LogRow,
}

#[derive(Debug, Default)]
struct Txn {
    first_scn: u64,
    events: Vec<Event>,
    pieces: Vec<Piece>,
    lobs: Vec<PendingLob>,
    lob_changes: usize,
    index: FoldIndex,
}

/// Finds the event an update folds into without scanning the whole
/// transaction. Only insert / update events can be folded into. Events that
/// carry a `ROW_ID` are found through `by_row_id` (the latest position for each
/// `(owner, table, row id)`); events without one (`no_row_id`) are matched by
/// their after image, as before. The result is exactly the latest matching
/// event the linear scan found: the two candidates are compared by position.
#[derive(Debug, Default)]
struct FoldIndex {
    /// Events `0..indexed` are reflected in the maps.
    indexed: usize,
    by_row_id: HashMap<(String, String, String), usize>,
    no_row_id: Vec<usize>,
    /// An event was removed: positions moved, rebuild before the next lookup.
    stale: bool,
}

impl FoldIndex {
    fn add(&mut self, pos: usize, e: &Event) {
        if !matches!(e.op, EventOp::Insert | EventOp::Update) {
            return;
        }
        match e.row_id.as_deref() {
            Some(r) => {
                let slot = self
                    .by_row_id
                    .entry((e.owner.clone(), e.table.clone(), r.to_string()))
                    .or_insert(pos);
                *slot = (*slot).max(pos);
            }
            None => self.no_row_id.push(pos),
        }
    }

    fn sync(&mut self, events: &[Event]) {
        if self.stale {
            *self = Self::default();
        }
        for (pos, e) in events.iter().enumerate().skip(self.indexed) {
            self.add(pos, e);
        }
        self.indexed = events.len();
    }

    /// `events[pos]` just got its `ROW_ID` (it had none).
    fn adopted_row_id(&mut self, pos: usize, e: &Event) {
        if self.stale || pos >= self.indexed {
            return;
        }
        if let Ok(i) = self.no_row_id.binary_search(&pos) {
            self.no_row_id.remove(i);
        }
        if let Some(r) = e.row_id.as_deref() {
            let slot = self
                .by_row_id
                .entry((e.owner.clone(), e.table.clone(), r.to_string()))
                .or_insert(pos);
            *slot = (*slot).max(pos);
        }
    }
}

impl Txn {
    fn staged(&self) -> usize {
        self.events.len() + self.pieces.len() + self.lob_changes
    }

    /// The position of the latest insert / update event of `owner.table` that
    /// [`same_row`] accepts for an update addressing `row_id` / `conditions`.
    fn fold_target(
        &mut self,
        owner: &str,
        table: &str,
        row_id: Option<&str>,
        conditions: &Image,
    ) -> Option<usize> {
        let accepts = |e: &Event| {
            matches!(e.op, EventOp::Insert | EventOp::Update)
                && e.owner == owner
                && e.table == table
                && same_row(e, row_id, conditions)
        };
        let Some(rid) = row_id else {
            // No `ROW_ID` to look up: every candidate is judged by its image.
            return self.events.iter().rposition(accepts);
        };
        self.index.sync(&self.events);
        let by_rid = self
            .index
            .by_row_id
            .get(&(owner.to_string(), table.to_string(), rid.to_string()))
            .copied();
        // Events without a `ROW_ID` are judged by their after image; an event
        // that has one is only ever a candidate through the map above.
        let by_image = self
            .index
            .no_row_id
            .iter()
            .rev()
            .copied()
            .find(|&p| accepts(&self.events[p]));
        // An event with a different `ROW_ID` is never accepted, so the map
        // entry is exact; the larger position is the latest match.
        by_rid.into_iter().chain(by_image).max()
    }

    /// Revert the latest change of `original` kind on row `rid`.
    fn undo(&mut self, rid: &str, original: DmlKind) {
        let events = &self.events;
        let targets_row = |p: &Piece| {
            p.row_id.as_deref() == Some(rid)
                || events
                    .iter()
                    .any(|e| e.id == p.event_id && e.row_id.as_deref() == Some(rid))
        };
        let compatible = |p: &Piece| match (&p.kind, original) {
            (PieceKind::Created(k), o) => *k == o,
            (PieceKind::Folded { .. }, DmlKind::Update) => true,
            _ => false,
        };
        let Some(i) = self
            .pieces
            .iter()
            .rposition(|p| targets_row(p) && compatible(p))
        else {
            return;
        };
        let piece = self.pieces.remove(i);
        match piece.kind {
            PieceKind::Created(_) => {
                self.events.retain(|e| e.id != piece.event_id);
                self.pieces.retain(|p| p.event_id != piece.event_id);
                self.index.stale = true;
            }
            PieceKind::Folded { prev_after } => {
                if let Some(e) = self.events.iter_mut().find(|e| e.id == piece.event_id) {
                    e.after = Some(prev_after);
                }
            }
        }
    }
}

/// Buffers in-flight transactions.
#[derive(Debug)]
pub struct Miner {
    open: HashMap<String, Txn>,
    on_unsupported: OnUnsupported,
    max_staged: Option<usize>,
    max_staged_total: Option<usize>,
    staged_total: usize,
    ddl_seen: Vec<(String, String)>,
    next_id: u64,
}

fn valid_row_id(r: &Option<String>) -> Option<&str> {
    r.as_deref()
        .filter(|s| !s.is_empty() && !s.chars().all(|c| c == 'A'))
}

fn overlay(base: &mut Image, set: &Image) {
    for (col, v) in set {
        match base.iter_mut().find(|(c, _)| c == col) {
            Some(slot) => slot.1 = v.clone(),
            None => base.push((col.clone(), v.clone())),
        }
    }
}

fn matches(image: &Image, conditions: &Image) -> bool {
    conditions
        .iter()
        .all(|(c, v)| image.iter().any(|(ic, iv)| ic == c && iv == v))
}

impl Miner {
    /// A miner with the given policies.
    pub fn new(on_unsupported: OnUnsupported, max_staged: Option<usize>) -> Self {
        Self {
            open: HashMap::new(),
            on_unsupported,
            max_staged,
            max_staged_total: None,
            staged_total: 0,
            ddl_seen: Vec::new(),
            next_id: 0,
        }
    }

    /// Also cap the changes all open transactions buffer together.
    pub fn with_max_staged_total(mut self, max: Option<usize>) -> Self {
        self.max_staged_total = max;
        self
    }

    fn staged_in(&self, xid: &str) -> usize {
        self.open.get(xid).map_or(0, Txn::staged)
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// First SCN of the oldest transaction still buffered.
    pub fn oldest_open(&self) -> Option<u64> {
        self.open.values().map(|t| t.first_scn).min()
    }

    /// Tables whose DDL was seen since the last call (their column metadata
    /// must be reloaded).
    pub fn take_ddl_tables(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.ddl_seen)
    }

    fn txn(&mut self, xid: &str, scn: u64) -> &mut Txn {
        self.open.entry(xid.to_string()).or_insert_with(|| Txn {
            first_scn: scn,
            ..Txn::default()
        })
    }

    fn unsupported(&self, row: &LogRow, reason: &str) -> Result<Option<Committed>, FaucetError> {
        let table = format!(
            "{}.{}",
            row.owner.as_deref().unwrap_or("?"),
            row.table.as_deref().unwrap_or("?")
        );
        match self.on_unsupported {
            OnUnsupported::Fail => Err(FaucetError::Source(format!(
                "oracle-cdc: cannot decode the change at SCN {} on {table}: {reason}. A \
                 dictionary mismatch means the table's structure changed after this redo was \
                 written (mining uses the current dictionary); re-snapshot the table and restart \
                 capture, or set `on_unsupported: skip` to drop such changes",
                row.scn
            ))),
            OnUnsupported::Skip => {
                tracing::warn!(scn = row.scn, table = %table, reason, "oracle-cdc: skipping undecodable change");
                Ok(None)
            }
        }
    }

    fn check_staged(&self, xid: &str) -> Result<(), FaucetError> {
        if let (Some(max), Some(t)) = (self.max_staged, self.open.get(xid))
            && t.events.len() > max
        {
            return Err(FaucetError::Source(format!(
                "oracle-cdc: transaction {xid} exceeded max_staged_records ({max}); raise the \
                 limit or split the source transaction"
            )));
        }
        Ok(())
    }

    /// Feed one row; returns a transaction when this row committed it.
    pub fn apply(&mut self, row: &LogRow) -> Result<Option<Committed>, FaucetError> {
        let before = self.staged_in(&row.xid);
        let result = self.apply_row(row);
        self.staged_total = self.staged_total - before + self.staged_in(&row.xid);
        let result = result?;
        if let Some(max) = self.max_staged_total
            && self.staged_total > max
        {
            return Err(FaucetError::Source(format!(
                "oracle-cdc: open transactions buffer more than max_staged_records_total ({max}) \
                 changes; raise the limit or commit source transactions sooner"
            )));
        }
        Ok(result)
    }

    fn apply_row(&mut self, row: &LogRow) -> Result<Option<Committed>, FaucetError> {
        match row.op {
            op::START => {
                self.txn(&row.xid, row.scn);
                Ok(None)
            }
            op::COMMIT => {
                self.settle_lobs(&row.xid)?;
                Ok(self.open.remove(&row.xid).map(|t| Committed {
                    xid: row.xid.clone(),
                    commit_scn: row.scn,
                    timestamp: row.timestamp.clone(),
                    events: t.events,
                }))
            }
            op::ROLLBACK => {
                self.open.remove(&row.xid);
                Ok(None)
            }
            op::INSERT | op::DELETE | op::UPDATE => self.dml(row),
            op::DDL => {
                let (owner, table) = (
                    row.owner.clone().unwrap_or_default(),
                    row.table.clone().unwrap_or_default(),
                );
                let kind = if row
                    .redo
                    .trim_start()
                    .to_ascii_lowercase()
                    .starts_with("truncate")
                {
                    EventOp::Truncate
                } else {
                    EventOp::Ddl
                };
                self.ddl_seen.push((owner.clone(), table.clone()));
                let event = Event {
                    id: self.id(),
                    op: kind,
                    owner,
                    table,
                    before: None,
                    after: None,
                    row_id: None,
                    scn: row.scn,
                    sql: Some(row.redo.trim().to_string()),
                };
                self.txn(&row.xid, row.scn).events.push(event);
                self.check_staged(&row.xid)?;
                Ok(None)
            }
            op::LOB_WRITE | op::LOB_TRIM => match parse_lob_change(&row.redo) {
                Ok(change) if !is_mismatch(row) => {
                    self.lob(row, change);
                    self.check_staged(&row.xid)?;
                    Ok(None)
                }
                Ok(_) => self.unsupported(row, "dictionary mismatch"),
                Err(e) => self.unsupported(row, &e),
            },
            // A gap in the mined redo is lost data, so it is never skipped:
            // `on_unsupported: skip` must not hide it (R95).
            op::MISSING_SCN => Err(FaucetError::Source(format!(
                "oracle-cdc: LogMiner reported missing redo (MISSING_SCN) at SCN {}: the \
                 changes in that range were not mined. Make every redo and archived log of the \
                 window available, or re-snapshot the captured tables and restart capture",
                row.scn
            ))),
            op::LOB_ERASE => self.unsupported(row, "a LOB erase, which the connector cannot apply"),
            op::XML_DOC_BEGIN | op::XML_DOC_WRITE | op::XML_DOC_END => self.unsupported(
                row,
                "a binary XMLType change, which LogMiner cannot reconstruct as SQL",
            ),
            op::UNSUPPORTED => {
                let info = row
                    .info
                    .clone()
                    .unwrap_or_else(|| "unsupported operation".into());
                self.unsupported(row, &info)
            }
            _ => Ok(None),
        }
    }

    fn dml(&mut self, row: &LogRow) -> Result<Option<Committed>, FaucetError> {
        self.settle_lobs(&row.xid)?;
        if row.rollback {
            let original = match row.op {
                op::DELETE => DmlKind::Insert,
                op::INSERT => DmlKind::Delete,
                _ => DmlKind::Update,
            };
            if let Some(rid) = valid_row_id(&row.row_id).map(str::to_string) {
                self.txn(&row.xid, row.scn).undo(&rid, original);
            }
            return Ok(None);
        }
        if is_mismatch(row) {
            return self.unsupported(row, "dictionary mismatch");
        }
        let dml = match parse_dml(&row.redo) {
            Ok(d) => d,
            Err(e) => return self.unsupported(row, &e),
        };
        if dml.kind != DmlKind::Insert && dml.conditions.is_empty() {
            return self.unsupported(
                row,
                "no key columns are logged for this row — enable supplemental logging for the \
                 table (ALTER TABLE <table> ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS)",
            );
        }
        let row_id = valid_row_id(&row.row_id).map(str::to_string);
        let id = self.id();
        let txn = self.txn(&row.xid, row.scn);
        if dml.kind == DmlKind::Update
            && let Some(pos) =
                txn.fold_target(&dml.owner, &dml.table, row_id.as_deref(), &dml.conditions)
        {
            let had_row_id = txn.events[pos].row_id.is_some();
            let prev = &mut txn.events[pos];
            let after = prev.after.get_or_insert_with(Vec::new);
            let prev_after = after.clone();
            overlay(after, &dml.set);
            if prev.row_id.is_none() {
                prev.row_id.clone_from(&row_id);
            }
            let prev_id = prev.id;
            if !had_row_id {
                let e = txn.events[pos].clone();
                txn.index.adopted_row_id(pos, &e);
            }
            txn.pieces.push(Piece {
                event_id: prev_id,
                row_id,
                kind: PieceKind::Folded { prev_after },
            });
            return Ok(None);
        }
        let base = base_event(id, &dml.owner, &dml.table, row_id.clone(), row.scn);
        let event = match dml.kind {
            DmlKind::Insert => Event {
                op: EventOp::Insert,
                after: Some(dml.set),
                ..base
            },
            DmlKind::Update => {
                let mut after = dml.conditions.clone();
                overlay(&mut after, &dml.set);
                Event {
                    op: EventOp::Update,
                    before: Some(dml.conditions),
                    after: Some(after),
                    ..base
                }
            }
            DmlKind::Delete => Event {
                op: EventOp::Delete,
                before: Some(dml.conditions),
                ..base
            },
        };
        txn.pieces.push(Piece {
            event_id: id,
            row_id,
            kind: PieceKind::Created(dml.kind),
        });
        txn.events.push(event);
        self.check_staged(&row.xid)?;
        Ok(None)
    }

    /// Stage a LOB change on the row it targets; [`Self::settle_lobs`] applies
    /// it. A change to a row not otherwise in the transaction becomes an
    /// update of that row.
    fn lob(&mut self, row: &LogRow, change: LobChange) {
        let id = self.id();
        let txn = self.txn(&row.xid, row.scn);
        let target = txn.events.iter().rev().find(|e| {
            matches!(e.op, EventOp::Insert | EventOp::Update)
                && e.owner == change.owner
                && e.table == change.table
                && e.after
                    .as_ref()
                    .is_some_and(|a| matches(a, &change.conditions))
        });
        let (event_id, base, synthesized) = match target {
            Some(e) => {
                if let Some(p) = txn
                    .lobs
                    .iter_mut()
                    .find(|p| p.event_id == e.id && p.column == change.column)
                {
                    p.changes.push(change);
                    txn.lob_changes += 1;
                    return;
                }
                let base = e
                    .after
                    .as_ref()
                    .and_then(|a| a.iter().find(|(c, _)| c == &change.column))
                    .map(|(_, v)| v.clone());
                (e.id, base, false)
            }
            None => {
                txn.events.push(Event {
                    op: EventOp::Update,
                    before: Some(change.conditions.clone()),
                    after: Some(change.conditions.clone()),
                    ..base_event(id, &change.owner, &change.table, None, row.scn)
                });
                (id, None, true)
            }
        };
        txn.lob_changes += 1;
        txn.lobs.push(PendingLob {
            event_id,
            column: change.column.clone(),
            base,
            synthesized,
            changes: vec![change],
            row: row.clone(),
        });
    }

    /// Apply a transaction's staged LOB changes. A change whose base value is
    /// not known here is applied only when the changes together rewrite the
    /// whole value; otherwise it goes through `on_unsupported`, since
    /// synthesising it would emit a padded or truncated LOB.
    fn settle_lobs(&mut self, xid: &str) -> Result<(), FaucetError> {
        let Some(pending) = self.open.get_mut(xid).map(|t| {
            t.lob_changes = 0;
            std::mem::take(&mut t.lobs)
        }) else {
            return Ok(());
        };
        for p in pending {
            let base = match p.base {
                Some(b) => b,
                None if is_full_rewrite_all(&p.changes) => Resolved::Null,
                None => {
                    self.unsupported(
                        &p.row,
                        "a partial LOB write (append, offset write or trim) on a LOB whose \
                         current value is not in this transaction",
                    )?;
                    if p.synthesized
                        && let Some(t) = self.open.get_mut(xid)
                    {
                        t.events.retain(|e| e.id != p.event_id);
                        t.index.stale = true;
                    }
                    continue;
                }
            };
            let value = apply_lob_all(&base, &p.changes);
            if let Some(e) = self
                .open
                .get_mut(xid)
                .and_then(|t| t.events.iter_mut().find(|e| e.id == p.event_id))
            {
                overlay(
                    e.after.get_or_insert_with(Vec::new),
                    &vec![(p.column, value)],
                );
            }
        }
        Ok(())
    }
}

/// Whether an update addresses the row an earlier change in the same
/// transaction produced: by `ROW_ID` when both carry one, else by its `where`
/// clause matching that change's after image (inserts carry no `ROW_ID`).
fn same_row(prev: &Event, row_id: Option<&str>, conditions: &Image) -> bool {
    match (prev.row_id.as_deref(), row_id) {
        (Some(a), Some(b)) => a == b,
        _ => !conditions.is_empty() && prev.after.as_ref().is_some_and(|a| matches(a, conditions)),
    }
}

fn base_event(id: u64, owner: &str, table: &str, row_id: Option<String>, scn: u64) -> Event {
    Event {
        id,
        op: EventOp::Insert,
        owner: owner.to_string(),
        table: table.to_string(),
        before: None,
        after: None,
        row_id,
        scn,
        sql: None,
    }
}

fn is_mismatch(row: &LogRow) -> bool {
    row.info.as_deref().is_some_and(|i| {
        i.to_ascii_lowercase().contains("dictionary") && i.to_ascii_lowercase().contains("mismatch")
    })
}

/// Shape an image as JSON, typing each literal by its column's family.
pub fn image_to_json(image: &Image, families: Option<&HashMap<String, ColumnType>>) -> Value {
    let mut out = Map::with_capacity(image.len());
    for (col, v) in image {
        let column = families
            .and_then(|f| f.get(col))
            .copied()
            .unwrap_or(ColumnType::from(TypeFamily::Other));
        let family = column.family;
        let json = match v {
            Resolved::Null | Resolved::EmptyLob => Value::Null,
            Resolved::Text(t) => typed_text_to_json_at(t, family, column.digits),
            Resolved::Bytes(b) => match family {
                TypeFamily::Clob | TypeFamily::Text | TypeFamily::NationalText => {
                    Value::String(String::from_utf8_lossy(b).into_owned())
                }
                _ => {
                    use base64::Engine;
                    Value::String(base64::engine::general_purpose::STANDARD.encode(b))
                }
            },
        };
        out.insert(col.clone(), json);
    }
    Value::Object(out)
}

/// The change envelope for one event (`cdc_unwrap`-compatible).
pub fn to_envelope(event: &Event, txn: &Committed, meta: &TableMeta) -> Value {
    let families = meta.get(&event.owner, &event.table);
    let img = |i: &Option<Image>| {
        i.as_ref()
            .map_or(Value::Null, |i| image_to_json(i, families))
    };
    let mut env = json!({
        "op": event.op.code(),
        "schema": event.owner,
        "table": event.table,
        "before": img(&event.before),
        "after": img(&event.after),
        "scn": event.scn,
        "commit_scn": txn.commit_scn,
        "xid": txn.xid,
        "ts": txn.timestamp.as_deref().map(normalize_datetime_text),
    });
    if let Some(sql) = &event.sql {
        env["sql"] = Value::String(sql.clone());
    }
    env
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_common_oracle::typed_text_to_json;

    /// CDC-L11: the nested metadata answers for exactly the tables it holds.
    #[test]
    fn table_meta_is_found_by_borrowed_owner_and_table() {
        let meta = TableMeta::new()
            .with_table("APP", "T", [("ID".to_string(), TypeFamily::Integer.into())])
            .with_table("APP", "U", [("X".to_string(), TypeFamily::Clob.into())])
            .with_table("OTHER", "T", [("Y".to_string(), TypeFamily::Blob.into())]);
        assert!(meta.get("APP", "T").unwrap().contains_key("ID"));
        assert!(meta.get("APP", "U").unwrap().contains_key("X"));
        assert!(meta.get("OTHER", "T").unwrap().contains_key("Y"));
        assert!(meta.contains("APP", "T"));
        assert!(!meta.contains("APP", "V"));
        assert!(!meta.contains("NOPE", "T"));
        assert!(meta.get("OTHER", "U").is_none());
    }

    #[test]
    fn the_fold_index_finds_what_the_linear_scan_finds() {
        // A deterministic pseudo-random mix of events with and without ROW_IDs,
        // removals and later adopted ROW_IDs: every lookup must equal the scan.
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut txn = Txn::default();
        let img = |k: u64| -> Image { vec![("ID".to_string(), Resolved::Text(k.to_string()))] };
        for step in 0..600u64 {
            let key = next(40);
            let rid = (next(3) > 0).then(|| format!("AAA{}", next(25)));
            let table = if next(2) == 0 { "T1" } else { "T2" };
            let want = txn.events.iter().rposition(|e| {
                matches!(e.op, EventOp::Insert | EventOp::Update)
                    && e.owner == "O"
                    && e.table == table
                    && same_row(e, rid.as_deref(), &img(key))
            });
            assert_eq!(
                txn.fold_target("O", table, rid.as_deref(), &img(key)),
                want,
                "step {step}"
            );
            match next(10) {
                0 if !txn.events.is_empty() => {
                    let at = next(txn.events.len() as u64) as usize;
                    txn.events.remove(at);
                    txn.index.stale = true;
                }
                1 if !txn.events.is_empty() => {
                    let at = next(txn.events.len() as u64) as usize;
                    if txn.events[at].row_id.is_none() {
                        txn.events[at].row_id = rid.clone();
                        let e = txn.events[at].clone();
                        txn.index.adopted_row_id(at, &e);
                    }
                }
                _ => {
                    let mut e = base_event(step, "O", table, rid.clone(), step);
                    e.op = if next(4) == 0 {
                        EventOp::Delete
                    } else {
                        EventOp::Insert
                    };
                    e.after = Some(img(next(40)));
                    txn.events.push(e);
                }
            }
        }
    }

    /// The value-fidelity corpus (#885): the wide row as the literals LogMiner
    /// renders for each column family decodes back unchanged. An Oracle
    /// `NUMBER` carries no scale in its value, so `1.50` reads as `1.5`; a
    /// zero-length string is `NULL`; there is no negative zero.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::flat_corpus();
        let mut landed = serde_json::Map::new();
        for (name, v) in sent.as_object().unwrap() {
            let back = match v {
                Value::Null => Value::Null,
                Value::Bool(b) => {
                    typed_text_to_json(if *b { "1" } else { "0" }, TypeFamily::Boolean)
                }
                Value::Number(n) if n.is_f64() => {
                    typed_text_to_json(&n.to_string(), TypeFamily::BinaryFloat)
                }
                Value::Number(n) => typed_text_to_json(&n.to_string(), TypeFamily::Integer),
                Value::String(s) if name.starts_with("canonical_decimal") => {
                    typed_text_to_json(s, TypeFamily::Decimal)
                }
                Value::String(s) if name == "canonical_big_integer" => {
                    typed_text_to_json(s, TypeFamily::Integer)
                }
                Value::String(s) => typed_text_to_json(s, TypeFamily::Text),
                other => typed_text_to_json(&other.to_string(), TypeFamily::Json),
            };
            landed.insert(name.clone(), back);
        }
        fidelity::assert_round_trip(
            &[sent],
            &[Value::Object(landed)],
            fidelity::Tolerance::exact()
                .skipping("canonical_decimal_scale")
                .skipping("floats_negative_zero"),
        );
        assert_eq!(
            typed_text_to_json("1.50", TypeFamily::Decimal),
            serde_json::json!(1.5)
        );
    }

    fn row(scn: u64, op: i64, xid: &str, redo: &str) -> LogRow {
        LogRow {
            scn,
            op,
            xid: xid.into(),
            owner: Some("APP".into()),
            table: Some("T".into()),
            redo: redo.into(),
            row_id: Some(format!("ROW{scn}")),
            ..Default::default()
        }
    }

    fn miner() -> Miner {
        Miner::new(OnUnsupported::Fail, None)
    }

    #[test]
    fn continuation_rows_are_joined() {
        let mut a = Assembler::default();
        assert!(
            a.push(
                row(
                    1,
                    op::INSERT,
                    "X",
                    "insert into \"A\".\"T\"(\"C\") values ('ab"
                ),
                true
            )
            .is_none()
        );
        assert!(a.push(row(1, op::INSERT, "X", "cd"), true).is_none());
        let done = a.push(row(1, op::INSERT, "X", "ef')"), false).unwrap();
        assert!(done.redo.ends_with("'abcdef')"), "{}", done.redo);
        let single = a.push(row(2, op::COMMIT, "X", "commit"), false).unwrap();
        assert_eq!(single.redo, "commit");
    }

    #[test]
    fn commit_releases_buffered_changes_in_order() {
        let mut m = miner();
        assert!(
            m.apply(&row(10, op::START, "X", "set transaction read write"))
                .unwrap()
                .is_none()
        );
        m.apply(&row(
            11,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID","V") values ('1','a')"#,
        ))
        .unwrap();
        m.apply(&row(
            12,
            op::UPDATE,
            "X",
            r#"update "APP"."T" set "V" = 'b' where "ID" = '2' and "V" = 'z'"#,
        ))
        .unwrap();
        m.apply(&row(
            13,
            op::DELETE,
            "X",
            r#"delete from "APP"."T" where "ID" = '3'"#,
        ))
        .unwrap();
        assert_eq!(m.oldest_open(), Some(10));
        let mut commit = row(14, op::COMMIT, "X", "commit");
        commit.timestamp = Some("2024-01-02 03:04:05".into());
        let c = m.apply(&commit).unwrap().unwrap();
        assert_eq!(m.oldest_open(), None);
        assert_eq!(c.commit_scn, 14);
        let ops: Vec<EventOp> = c.events.iter().map(|e| e.op).collect();
        assert_eq!(ops, vec![EventOp::Insert, EventOp::Update, EventOp::Delete]);
        let upd = &c.events[1];
        assert_eq!(
            upd.before.as_ref().unwrap()[1].1,
            Resolved::Text("z".into())
        );
        assert_eq!(upd.after.as_ref().unwrap()[1].1, Resolved::Text("b".into()));

        let meta = TableMeta::new().with_table(
            "APP",
            "T",
            [("ID".to_string(), TypeFamily::Integer.into())],
        );
        let env = to_envelope(&c.events[0], &c, &meta);
        assert_eq!(env["op"], "i");
        assert_eq!(env["after"], json!({"ID": 1, "V": "a"}));
        assert_eq!(env["before"], Value::Null);
        assert_eq!(env["commit_scn"], 14);
        assert_eq!(env["ts"], "2024-01-02T03:04:05");
        let del = to_envelope(&c.events[2], &c, &meta);
        assert_eq!(del["op"], "d");
        assert_eq!(del["before"], json!({"ID": 3}));
    }

    #[test]
    fn rollback_discards_and_unknown_commit_is_empty() {
        let mut m = miner();
        m.apply(&row(
            1,
            op::INSERT,
            "Y",
            r#"insert into "APP"."T"("ID") values ('1')"#,
        ))
        .unwrap();
        assert_eq!(m.oldest_open(), Some(1), "a DML row opens its transaction");
        m.apply(&row(2, op::ROLLBACK, "Y", "rollback")).unwrap();
        assert_eq!(m.oldest_open(), None);
        assert!(
            m.apply(&row(3, op::COMMIT, "Z", "commit"))
                .unwrap()
                .is_none()
        );
        assert!(m.apply(&row(4, 99, "Z", "")).unwrap().is_none());
    }

    fn with_rid(mut r: LogRow, rid: &str) -> LogRow {
        r.row_id = Some(rid.into());
        r
    }

    fn undo(mut r: LogRow, rid: &str) -> LogRow {
        r.row_id = Some(rid.into());
        r.rollback = true;
        r
    }

    #[test]
    fn savepoint_undo_reverts_folds_and_removes_created_rows() {
        let mut m = miner();
        m.apply(&with_rid(
            row(
                1,
                op::INSERT,
                "X",
                r#"insert into "APP"."T"("ID","V") values ('1','a')"#,
            ),
            "R1",
        ))
        .unwrap();
        m.apply(&with_rid(
            row(
                2,
                op::INSERT,
                "X",
                r#"insert into "APP"."T"("ID","V") values ('2','b')"#,
            ),
            "R2",
        ))
        .unwrap();
        m.apply(&with_rid(
            row(
                3,
                op::UPDATE,
                "X",
                r#"update "APP"."T" set "V" = 'c' where "ID" = '1' and "V" = 'a'"#,
            ),
            "R1",
        ))
        .unwrap();
        m.apply(&with_rid(
            row(
                4,
                op::DELETE,
                "X",
                r#"delete from "APP"."T" where "ID" = '5'"#,
            ),
            "R5",
        ))
        .unwrap();
        m.apply(&undo(
            row(
                5,
                op::INSERT,
                "X",
                r#"insert into "APP"."T"("ID") values ('5')"#,
            ),
            "R5",
        ))
        .unwrap();
        m.apply(&undo(
            row(6, op::UPDATE, "X", r#"update "APP"."T" set "V" = 'a'"#),
            "R1",
        ))
        .unwrap();
        m.apply(&undo(
            row(
                7,
                op::DELETE,
                "X",
                r#"delete from "APP"."T" where ROWID = 'R2'"#,
            ),
            "R2",
        ))
        .unwrap();
        m.apply(&undo(row(8, op::DELETE, "X", ""), "R9")).unwrap();
        m.apply(&undo(row(9, op::DELETE, "X", ""), "AAAAAAAAAAAAAAAAAA"))
            .unwrap();
        let c = m
            .apply(&row(10, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 1);
        assert_eq!(
            image_to_json(c.events[0].after.as_ref().unwrap(), None),
            json!({"ID": "1", "V": "a"})
        );
    }

    #[test]
    fn lob_insert_undo_uses_the_adopted_row_id() {
        let mut m = miner();
        m.apply(&row(
            1,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID") values ('4')"#,
        ))
        .unwrap();
        let mut ins = row(
            2,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID","NOTE") values ('91',EMPTY_CLOB())"#,
        );
        ins.row_id = Some("AAAAAAAAAAAAAAAAAA".into());
        m.apply(&ins).unwrap();
        m.apply(&with_rid(
            row(
                3,
                op::UPDATE,
                "X",
                r#"update "APP"."T" set "NOTE" = NULL where "ID" = '91'"#,
            ),
            "R91",
        ))
        .unwrap();
        m.apply(&undo(row(4, op::DELETE, "X", ""), "R91")).unwrap();
        let c = m
            .apply(&row(5, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 1);
        assert_eq!(
            image_to_json(c.events[0].after.as_ref().unwrap(), None),
            json!({"ID": "4"})
        );
    }

    #[test]
    fn keyless_updates_are_unsupported() {
        let err = miner()
            .apply(&row(
                1,
                op::UPDATE,
                "X",
                r#"update "APP"."T" set "V" = 'x'"#,
            ))
            .unwrap_err();
        assert!(err.to_string().contains("no key columns"), "{err}");
    }

    #[test]
    fn follow_up_update_without_row_id_folds_by_key() {
        let mut m = miner();
        let mut ins = row(
            1,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID","NOTE") values ('1',EMPTY_CLOB())"#,
        );
        ins.row_id = Some("AAAAAAAAAAAAAAAAAA".into());
        m.apply(&ins).unwrap();
        let upd = row(
            2,
            op::UPDATE,
            "X",
            r#"update "APP"."T" set "NOTE" = 'n' where "ID" = '1'"#,
        );
        m.apply(&upd).unwrap();
        let other = row(
            3,
            op::UPDATE,
            "X",
            r#"update "APP"."T" set "NOTE" = 'o' where "ID" = '2'"#,
        );
        m.apply(&other).unwrap();
        let c = m
            .apply(&row(4, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 2);
        assert_eq!(
            image_to_json(c.events[0].after.as_ref().unwrap(), None),
            json!({"ID": "1", "NOTE": "n"})
        );
        assert_eq!(c.events[1].op, EventOp::Update);
    }

    #[test]
    fn lob_writes_fill_the_row_or_become_updates() {
        let mut m = miner();
        m.apply(&row(
            1,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID","NOTE","B") values ('1',EMPTY_CLOB(),EMPTY_BLOB())"#,
        ))
        .unwrap();
        let write = |col: &str, buf: &str, off: u64| {
            format!(
                "DECLARE loc_c CLOB; BEGIN select \"{col}\" into loc_c from \"APP\".\"T\" where \"ID\" = '1' for update; buf_c := {buf}; dbms_lob.write(loc_c, 3, {off}, buf_c); END;"
            )
        };
        m.apply(&row(2, op::LOB_WRITE, "X", &write("NOTE", "'abc'", 1)))
            .unwrap();
        m.apply(&row(3, op::LOB_WRITE, "X", &write("NOTE", "'def'", 4)))
            .unwrap();
        m.apply(&row(
            4,
            op::LOB_WRITE,
            "X",
            &write("B", "HEXTORAW('0102')", 1),
        ))
        .unwrap();
        let orphan = "DECLARE loc_c CLOB; BEGIN select \"NOTE\" into loc_c from \"APP\".\"T\" where \"ID\" = '9' for update; buf_c := 'zz'; dbms_lob.write(loc_c, 2, 1, buf_c); END;";
        m.apply(&row(5, op::LOB_WRITE, "X", orphan)).unwrap();
        let c = m
            .apply(&row(6, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 2);
        let meta = TableMeta::new().with_table(
            "APP",
            "T",
            [
                ("ID".to_string(), TypeFamily::Integer.into()),
                ("NOTE".to_string(), TypeFamily::Clob.into()),
                ("B".to_string(), TypeFamily::Blob.into()),
            ],
        );
        let env = to_envelope(&c.events[0], &c, &meta);
        assert_eq!(
            env["after"],
            json!({"ID": 1, "NOTE": "abcdef", "B": "AQI="})
        );
        let upd = to_envelope(&c.events[1], &c, &meta);
        assert_eq!(upd["op"], "u");
        assert_eq!(upd["after"], json!({"ID": 9, "NOTE": "zz"}));
        assert_eq!(upd["before"], json!({"ID": 9}));
    }

    /// LogMiner logs one CLOB write as several rows, out of offset order, and
    /// advances each piece after a supplementary-plane character by its
    /// character count (#862 L-058).
    #[test]
    fn lob_pieces_settle_together_in_any_order() {
        let piece = |id: &str, buf: &str, off: u64| {
            format!(
                "DECLARE loc_c CLOB; BEGIN select \"NOTE\" into loc_c from \"APP\".\"T\" where \"ID\" = '{id}' for update; buf_c := '{buf}'; dbms_lob.write(loc_c, {}, {off}, buf_c); END;",
                buf.chars().count()
            )
        };
        let meta = TableMeta::new().with_table(
            "APP",
            "T",
            [
                ("ID".to_string(), TypeFamily::Integer.into()),
                ("NOTE".to_string(), TypeFamily::Clob.into()),
            ],
        );
        let mut m = miner();
        let mut ins = row(
            1,
            op::INSERT,
            "X",
            r#"insert into "APP"."T"("ID","NOTE") values ('1',EMPTY_CLOB())"#,
        );
        ins.row_id = Some("AAAAAAAAAAAAAAAAAA".into());
        m.apply(&ins).unwrap();
        for (scn, buf, off) in [(2, "c😀d", 3), (3, "ef", 6), (4, "ab", 1)] {
            m.apply(&row(scn, op::LOB_WRITE, "X", &piece("1", buf, off)))
                .unwrap();
        }
        // A row not otherwise in the transaction, rewritten out of order.
        for (scn, buf, off) in [(5, "yz", 3), (6, "wx", 1)] {
            m.apply(&row(scn, op::LOB_WRITE, "X", &piece("2", buf, off)))
                .unwrap();
        }
        // A later update of row 1 sees the settled value and folds onto it.
        m.apply(&row(
            7,
            op::UPDATE,
            "X",
            r#"update "APP"."T" set "V" = 'v' where "ID" = '1'"#,
        ))
        .unwrap();
        m.apply(&row(8, op::LOB_WRITE, "X", &piece("1", "!", 9)))
            .unwrap();
        let c = m
            .apply(&row(9, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 2);
        let first = to_envelope(&c.events[0], &c, &meta);
        assert_eq!(first["after"]["NOTE"], "abc😀def!");
        assert_eq!(first["after"]["V"], "v");
        let second = to_envelope(&c.events[1], &c, &meta);
        assert_eq!(second["op"], "u");
        assert_eq!(second["after"], json!({"ID": 2, "NOTE": "wxyz"}));
    }

    #[test]
    fn binary_xmltype_rows_go_through_on_unsupported() {
        for code in [op::XML_DOC_BEGIN, op::XML_DOC_WRITE, op::XML_DOC_END] {
            let err = miner().apply(&row(1, code, "X", "")).unwrap_err();
            assert!(err.to_string().contains("XMLType"), "{err}");
            let mut skip = Miner::new(OnUnsupported::Skip, None);
            assert!(skip.apply(&row(1, code, "X", "")).unwrap().is_none());
        }
    }

    #[test]
    fn a_partial_lob_write_without_a_known_value_is_unsupported() {
        let append = "DECLARE loc_c CLOB; BEGIN select \"NOTE\" into loc_c from \"APP\".\"T\" where \"ID\" = '9' for update; buf_c := 'zz'; dbms_lob.write(loc_c, 2, 5, buf_c); END;";
        // Decided when the transaction is settled: a later row may complete it.
        let mut m = miner();
        assert!(
            m.apply(&row(1, op::LOB_WRITE, "X", append))
                .unwrap()
                .is_none()
        );
        let err = m.apply(&row(2, op::COMMIT, "X", "commit")).unwrap_err();
        assert!(err.to_string().contains("partial LOB write"), "{err}");
        assert!(err.to_string().contains("SCN 1"), "{err}");

        let mut dropped = Miner::new(OnUnsupported::Skip, None);
        dropped.apply(&row(1, op::LOB_WRITE, "X", append)).unwrap();
        let c = dropped
            .apply(&row(2, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert!(c.events.is_empty(), "the synthesised update is dropped");

        let mut skip = Miner::new(OnUnsupported::Skip, None);
        skip.apply(&row(
            1,
            op::UPDATE,
            "X",
            r#"update "APP"."T" set "N" = '2' where "ID" = '9'"#,
        ))
        .unwrap();
        assert!(
            skip.apply(&row(2, op::LOB_WRITE, "X", append))
                .unwrap()
                .is_none()
        );
        let c = skip
            .apply(&row(3, op::COMMIT, "X", "commit"))
            .unwrap()
            .unwrap();
        assert_eq!(c.events.len(), 1, "no event is synthesised");
        assert!(
            !c.events[0]
                .after
                .as_ref()
                .unwrap()
                .iter()
                .any(|(col, _)| col == "NOTE"),
            "the LOB column is not fabricated"
        );
    }

    #[test]
    fn ddl_and_truncate_events() {
        let mut m = miner();
        m.apply(&row(1, op::DDL, "D", "alter table app.t add (x number)"))
            .unwrap();
        m.apply(&row(2, op::DDL, "D", "truncate table app.t"))
            .unwrap();
        assert_eq!(
            m.take_ddl_tables(),
            vec![("APP".into(), "T".into()), ("APP".into(), "T".into())]
        );
        assert!(m.take_ddl_tables().is_empty());
        let c = m
            .apply(&row(3, op::COMMIT, "D", "commit"))
            .unwrap()
            .unwrap();
        let env = to_envelope(&c.events[1], &c, &TableMeta::new());
        assert_eq!(env["op"], "truncate");
        assert_eq!(env["sql"], "truncate table app.t");
        assert_eq!(
            to_envelope(&c.events[0], &c, &TableMeta::new())["op"],
            "ddl"
        );
    }

    #[test]
    fn a_missing_scn_row_always_fails_and_a_lob_erase_follows_on_unsupported() {
        let missing = row(40, op::MISSING_SCN, "U", "");
        let err = Miner::new(OnUnsupported::Fail, None)
            .apply(&missing)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("MISSING_SCN") && err.contains("SCN 40"),
            "{err}"
        );
        // `skip` must not hide lost redo.
        let err = Miner::new(OnUnsupported::Skip, None)
            .apply(&missing)
            .unwrap_err()
            .to_string();
        assert!(err.contains("MISSING_SCN"), "{err}");

        let erase = row(41, op::LOB_ERASE, "U", "");
        let err = Miner::new(OnUnsupported::Fail, None)
            .apply(&erase)
            .unwrap_err()
            .to_string();
        assert!(err.contains("a LOB erase"), "{err}");
        assert!(
            Miner::new(OnUnsupported::Skip, None)
                .apply(&erase)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn unsupported_rows_fail_or_skip() {
        let mut m = miner();
        let mut bad = row(1, op::UNSUPPORTED, "U", "");
        bad.info = Some("Unsupported datatype".into());
        let err = m.apply(&bad).unwrap_err();
        assert!(err.to_string().contains("Unsupported datatype"), "{err}");
        let mut mismatch = row(
            2,
            op::INSERT,
            "U",
            r#"insert into "APP"."T"("COL 1") values (HEXTORAW('c102'))"#,
        );
        mismatch.info = Some("Dictionary Mismatch".into());
        assert!(m.apply(&mismatch).is_err());
        let mut lob_mismatch = row(
            3,
            op::LOB_WRITE,
            "U",
            "DECLARE BEGIN select \"N\" into loc_c from \"APP\".\"T\" for update; END;",
        );
        lob_mismatch.info = Some("Dictionary Version Mismatch".into());
        assert!(m.apply(&lob_mismatch).is_err());
        assert!(m.apply(&row(4, op::LOB_WRITE, "U", "garbage(")).is_err());
        assert!(m.apply(&row(5, op::UPDATE, "U", "not sql")).is_err());

        let mut skip = Miner::new(OnUnsupported::Skip, None);
        assert!(skip.apply(&bad).unwrap().is_none());
        let mut no_owner = row(6, op::UNSUPPORTED, "U", "");
        no_owner.owner = None;
        no_owner.table = None;
        assert!(skip.apply(&no_owner).unwrap().is_none());
    }

    #[test]
    fn the_staging_cap_counts_every_open_transaction() {
        let ins = |scn, xid: &str| {
            row(
                scn,
                op::INSERT,
                xid,
                r#"insert into "APP"."T"("ID") values ('1')"#,
            )
        };
        let mut m = Miner::new(OnUnsupported::Fail, Some(10)).with_max_staged_total(Some(5));
        m.apply(&ins(1, "A")).unwrap();
        m.apply(&ins(2, "B")).unwrap();
        let err = m.apply(&ins(3, "C")).unwrap_err();
        assert!(
            err.to_string().contains("max_staged_records_total (5)"),
            "{err}"
        );

        let mut m = Miner::new(OnUnsupported::Fail, None).with_max_staged_total(Some(5));
        m.apply(&ins(1, "A")).unwrap();
        m.apply(&ins(2, "B")).unwrap();
        m.apply(&row(3, op::COMMIT, "A", ""))
            .unwrap()
            .expect("committed");
        m.apply(&row(4, op::ROLLBACK, "B", "")).unwrap();
        assert_eq!(m.staged_total, 0);
        m.apply(&ins(5, "C")).unwrap();
        m.apply(&ins(6, "D")).unwrap();

        let lob = |scn, off| {
            row(
                scn,
                op::LOB_WRITE,
                "L",
                &format!(
                    "DECLARE loc_c CLOB; BEGIN select \"N\" into loc_c from \"APP\".\"T\" where \"ID\" = '7' for update; buf_c := 'x'; dbms_lob.write(loc_c, 1, {off}, buf_c); END;"
                ),
            )
        };
        let mut m = Miner::new(OnUnsupported::Fail, None).with_max_staged_total(Some(3));
        m.apply(&lob(1, 1)).unwrap();
        m.apply(&lob(2, 2)).unwrap();
        let err = m.apply(&lob(3, 3)).unwrap_err();
        assert!(
            err.to_string().contains("max_staged_records_total"),
            "{err}"
        );
    }

    #[test]
    fn max_staged_bounds_memory() {
        let mut m = Miner::new(OnUnsupported::Fail, Some(1));
        let ins = |scn| {
            row(
                scn,
                op::INSERT,
                "M",
                r#"insert into "APP"."T"("ID") values ('1')"#,
            )
        };
        m.apply(&ins(1)).unwrap();
        let err = m.apply(&ins(2)).unwrap_err();
        assert!(err.to_string().contains("max_staged_records"), "{err}");
        let mut d = Miner::new(OnUnsupported::Fail, Some(0));
        assert!(d.apply(&row(1, op::DDL, "Q", "alter table x")).is_err());
        let lob = "DECLARE BEGIN select \"N\" into loc_c from \"APP\".\"T\" where \"ID\" = '1' for update; END;";
        assert!(
            Miner::new(OnUnsupported::Fail, Some(0))
                .apply(&row(1, op::LOB_WRITE, "Q", lob))
                .is_err()
        );
    }

    #[test]
    fn image_bytes_follow_the_column_family() {
        let img = vec![
            ("R".to_string(), Resolved::Bytes(vec![0xff])),
            ("S".to_string(), Resolved::Bytes(b"hi".to_vec())),
            ("E".to_string(), Resolved::EmptyLob),
        ];
        let fam = HashMap::from([("S".to_string(), TypeFamily::Text.into())]);
        assert_eq!(
            image_to_json(&img, Some(&fam)),
            json!({"R": "/w==", "S": "hi", "E": null})
        );
    }

    #[test]
    fn timestamps_render_at_the_columns_declared_precision() {
        let img = vec![
            (
                "T".to_string(),
                Resolved::Text("2024-01-02 03:04:05.500000000".into()),
            ),
            (
                "Z".to_string(),
                Resolved::Text("2024-01-02 03:04:05.500000000 +00:00".into()),
            ),
        ];
        let cols: HashMap<String, ColumnType> = HashMap::from([
            (
                "T".to_string(),
                ColumnType {
                    family: TypeFamily::Timestamp,
                    digits: Some(6),
                },
            ),
            (
                "Z".to_string(),
                ColumnType {
                    family: TypeFamily::TimestampTz,
                    digits: Some(3),
                },
            ),
        ]);
        assert_eq!(
            image_to_json(&img, Some(&cols)),
            json!({"T": "2024-01-02T03:04:05.500000", "Z": "2024-01-02T03:04:05.500Z"})
        );
    }
}
