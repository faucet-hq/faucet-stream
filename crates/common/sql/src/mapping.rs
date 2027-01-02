//! Column mapping: which record field lands in which table column.
//!
//! Every SQL sink maps a JSON record onto the live columns of its target. The
//! rules differ only in how a field's spelling is compared with a column name
//! ([`ColumnMatching`]); everything else — a record matching no column, a
//! field present in only some records, rows carrying different column sets —
//! is decided here once.

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

/// How a record field is compared with a table column name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnMatching {
    /// A field names a column only when spelled exactly the same
    /// (PostgreSQL's quoted identifiers).
    Exact,
    /// The exactly-named field first, else the first field equal to the
    /// column ignoring ASCII case (MySQL, SQLite).
    CaseInsensitive,
    /// A field with no exactly-named column folds to the one column equal to
    /// it ignoring ASCII case, unless the record already carries that column
    /// exactly or several columns match it (SQL Server's default collation).
    FoldUnique,
    /// The exactly-named field first, else the field whose upper-case form
    /// names an all-upper-case column (Oracle stores unquoted identifiers
    /// upper-cased).
    UpperFold,
}

impl From<ColumnMatching> for faucet_core::ColumnMatching {
    fn from(m: ColumnMatching) -> Self {
        match m {
            ColumnMatching::Exact => Self::Exact,
            ColumnMatching::CaseInsensitive => Self::CaseInsensitive,
            ColumnMatching::FoldUnique => Self::FoldUnique,
            ColumnMatching::UpperFold => Self::UpperFold,
        }
    }
}

/// The column `field` addresses among `columns` under `matching`, looked up
/// from the field's side ([`faucet_core::column_for_field`]).
pub fn column_for_field<'a>(
    field: &str,
    columns: &'a [String],
    matching: ColumnMatching,
) -> Option<&'a str> {
    faucet_core::column_for_field(field, columns, matching.into())
}

/// One live column of a target table.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TableColumn {
    /// The column name as the database reports it.
    pub name: String,
    /// The dialect's type name for the column (PostgreSQL `udt_name`, MySQL
    /// `DATA_TYPE`, …), or empty when the backend binds without one.
    pub sql_type: String,
}

impl TableColumn {
    /// A column with a type.
    pub fn new(name: impl Into<String>, sql_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            sql_type: sql_type.into(),
        }
    }

    /// A column whose type the backend does not need.
    pub fn untyped(name: impl Into<String>) -> Self {
        Self::new(name, String::new())
    }

    /// The type to bind with, or `None` when the column carries none.
    pub fn sql_type(&self) -> Option<&str> {
        (!self.sql_type.is_empty()).then_some(self.sql_type.as_str())
    }
}

/// The value a record carries for `column`, under `matching`.
pub fn field_for<'a>(
    column: &str,
    columns: &[TableColumn],
    obj: &'a Map<String, Value>,
    matching: ColumnMatching,
) -> Option<&'a Value> {
    if let Some(v) = obj.get(column) {
        return Some(v);
    }
    match matching {
        ColumnMatching::Exact => None,
        ColumnMatching::CaseInsensitive => obj
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(column))
            .map(|(_, v)| v),
        ColumnMatching::FoldUnique => obj
            .iter()
            .rfind(|(k, _)| {
                k.eq_ignore_ascii_case(column)
                    && !columns.iter().any(|c| c.name == **k)
                    && columns
                        .iter()
                        .filter(|c| c.name.eq_ignore_ascii_case(k))
                        .count()
                        == 1
            })
            .map(|(_, v)| v),
        ColumnMatching::UpperFold => {
            if column != column.to_uppercase() {
                return None;
            }
            obj.iter()
                .find(|(k, _)| k.to_uppercase() == column && !columns.iter().any(|c| c.name == **k))
                .map(|(_, v)| v)
        }
    }
}

/// The `(column index, value)` cells a record carries, in table order.
pub fn match_record<'a>(
    columns: &[TableColumn],
    obj: &'a Map<String, Value>,
    matching: ColumnMatching,
) -> Vec<(usize, &'a Value)> {
    ColumnIndex::new(columns, matching).match_record(obj)
}

/// Record fields that land in no column.
pub fn unmatched_fields<'a>(
    obj: &'a Map<String, Value>,
    columns: &[TableColumn],
    matching: ColumnMatching,
) -> Vec<&'a str> {
    ColumnIndex::new(columns, matching).unmatched_fields(obj)
}

/// A target's columns indexed once for a [`ColumnMatching`], so mapping a
/// record costs O(columns + fields) instead of a scan of the record for every
/// column it lacks. Build it once per page and reuse it for every record.
#[derive(Debug, Clone)]
pub struct ColumnIndex<'c> {
    columns: &'c [TableColumn],
    matching: ColumnMatching,
    exact: HashSet<&'c str>,
    /// Number of columns per ASCII-lower-cased name.
    folded: HashMap<String, usize>,
    /// Upper-cased names (`UpperFold` only).
    upper: Vec<String>,
    /// ASCII-lower-cased names, by column (`CaseInsensitive` / `FoldUnique`).
    lower: Vec<String>,
}

impl<'c> ColumnIndex<'c> {
    /// Index `columns` for `matching`.
    pub fn new(columns: &'c [TableColumn], matching: ColumnMatching) -> Self {
        let exact = columns.iter().map(|c| c.name.as_str()).collect();
        let mut folded: HashMap<String, usize> = HashMap::new();
        let mut lower = Vec::new();
        if matches!(
            matching,
            ColumnMatching::CaseInsensitive | ColumnMatching::FoldUnique
        ) {
            lower.reserve(columns.len());
            for c in columns {
                let name = c.name.to_ascii_lowercase();
                *folded.entry(name.clone()).or_default() += 1;
                lower.push(name);
            }
        }
        let upper = if matching == ColumnMatching::UpperFold {
            columns.iter().map(|c| c.name.clone()).collect()
        } else {
            Vec::new()
        };
        Self {
            columns,
            matching,
            exact,
            folded,
            upper,
            lower,
        }
    }

    /// The `(column index, value)` cells `obj` carries, in table order; the
    /// same result as [`field_for`] per column.
    pub fn match_record<'a>(&self, obj: &'a Map<String, Value>) -> Vec<(usize, &'a Value)> {
        let mut alternate: Option<HashMap<String, &'a Value>> = None;
        let mut cells = Vec::with_capacity(self.columns.len().min(obj.len()));
        for (i, c) in self.columns.iter().enumerate() {
            if let Some(v) = obj.get(&c.name) {
                cells.push((i, v));
                continue;
            }
            let v = match self.matching {
                ColumnMatching::Exact => None,
                ColumnMatching::CaseInsensitive | ColumnMatching::FoldUnique => alternate
                    .get_or_insert_with(|| self.alternate(obj))
                    .get(&self.lower[i])
                    .copied(),
                ColumnMatching::UpperFold => {
                    if c.name != c.name.to_uppercase() {
                        None
                    } else {
                        alternate
                            .get_or_insert_with(|| self.alternate(obj))
                            .get(&c.name)
                            .copied()
                    }
                }
            };
            if let Some(v) = v {
                cells.push((i, v));
            }
        }
        cells
    }

    /// Two fields of `obj` that map onto one column (`abc` and `ABC` under a
    /// case-insensitive match), as `(field, column)` of the second one found.
    /// `cells_len` is the number of cells [`match_record`](Self::match_record)
    /// returned for `obj`: when every field produced a cell no two can share a
    /// column, so the check costs nothing on the common path.
    pub fn collision(
        &self,
        obj: &Map<String, Value>,
        cells_len: usize,
    ) -> Option<(String, String)> {
        if self.matching == ColumnMatching::Exact || cells_len >= obj.len() {
            return None;
        }
        let unmatched = obj.keys().filter(|k| self.unmatched_fields_one(k)).count();
        if cells_len + unmatched >= obj.len() {
            return None;
        }
        let mut taken: HashMap<&str, &str> = HashMap::new();
        for k in obj.keys() {
            if self.unmatched_fields_one(k) {
                continue;
            }
            let column = if self.exact.contains(k.as_str()) {
                k.as_str()
            } else {
                let found = match self.matching {
                    ColumnMatching::UpperFold => self
                        .columns
                        .iter()
                        .find(|c| c.name == k.to_uppercase())
                        .map(|c| c.name.as_str()),
                    _ => {
                        let lk = k.to_ascii_lowercase();
                        self.lower
                            .iter()
                            .position(|l| *l == lk)
                            .map(|i| self.columns[i].name.as_str())
                    }
                };
                match found {
                    Some(c) => c,
                    None => continue,
                }
            };
            if let Some(first) = taken.insert(column, k.as_str()) {
                let _ = first;
                return Some((k.clone(), column.to_owned()));
            }
        }
        None
    }

    fn unmatched_fields_one(&self, k: &str) -> bool {
        match self.matching {
            ColumnMatching::Exact => !self.exact.contains(k),
            ColumnMatching::CaseInsensitive => !self.folded.contains_key(&k.to_ascii_lowercase()),
            ColumnMatching::FoldUnique => {
                !self.exact.contains(k) && self.folded.get(&k.to_ascii_lowercase()) != Some(&1)
            }
            ColumnMatching::UpperFold => {
                column_for_field(k, &self.upper, ColumnMatching::UpperFold).is_none()
            }
        }
    }

    /// `obj`'s fields under their folded names, for the columns no field
    /// names exactly.
    fn alternate<'a>(&self, obj: &'a Map<String, Value>) -> HashMap<String, &'a Value> {
        match self.matching {
            ColumnMatching::Exact => HashMap::new(),
            ColumnMatching::CaseInsensitive => {
                let mut m = HashMap::with_capacity(obj.len());
                for (k, v) in obj {
                    m.entry(k.to_ascii_lowercase()).or_insert(v);
                }
                m
            }
            ColumnMatching::FoldUnique => {
                let mut m = HashMap::with_capacity(obj.len());
                for (k, v) in obj {
                    let lower = k.to_ascii_lowercase();
                    if !self.exact.contains(k.as_str()) && self.folded.get(&lower) == Some(&1) {
                        m.insert(lower, v);
                    }
                }
                m
            }
            ColumnMatching::UpperFold => {
                let mut m = HashMap::with_capacity(obj.len());
                for (k, v) in obj {
                    if !self.exact.contains(k.as_str()) {
                        m.entry(k.to_uppercase()).or_insert(v);
                    }
                }
                m
            }
        }
    }

    /// Record fields that land in no column.
    pub fn unmatched_fields<'a>(&self, obj: &'a Map<String, Value>) -> Vec<&'a str> {
        obj.keys()
            .filter(|k| match self.matching {
                ColumnMatching::Exact => !self.exact.contains(k.as_str()),
                ColumnMatching::CaseInsensitive => {
                    !self.folded.contains_key(&k.to_ascii_lowercase())
                }
                ColumnMatching::FoldUnique => {
                    !self.exact.contains(k.as_str())
                        && self.folded.get(&k.to_ascii_lowercase()) != Some(&1)
                }
                ColumnMatching::UpperFold => {
                    column_for_field(k, &self.upper, ColumnMatching::UpperFold).is_none()
                }
            })
            .map(String::as_str)
            .collect()
    }
}

/// `obj` with every field renamed to the column it maps to under
/// [`ColumnMatching::FoldUnique`]; fields matching no column keep their name.
pub fn fold_record(columns: &[String], obj: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::with_capacity(obj.len());
    for (key, value) in obj {
        let column = if columns.iter().any(|c| c == key) {
            key.clone()
        } else {
            let mut folded = columns.iter().filter(|c| c.eq_ignore_ascii_case(key));
            match (folded.next(), folded.next()) {
                (Some(c), None) if !obj.contains_key(c.as_str()) => c.clone(),
                _ => key.clone(),
            }
        };
        out.insert(column, value.clone());
    }
    out
}

/// One record matched to the target's columns.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct MatchedRow<'a> {
    /// The record's position in the page.
    pub index: usize,
    /// `(column index, value)` in table order.
    pub cells: Vec<(usize, &'a Value)>,
}

impl<'a> MatchedRow<'a> {
    /// The value for the column at `column`, if the record carries it.
    /// `cells` is built in table order, so this is a binary search; cells a
    /// caller reordered are still found (by a scan).
    pub fn value(&self, column: usize) -> Option<&'a Value> {
        self.position(column).map(|i| self.cells[i].1)
    }

    /// Whether the record carries the column at `column`.
    pub fn carries(&self, column: usize) -> bool {
        self.position(column).is_some()
    }

    fn position(&self, column: usize) -> Option<usize> {
        match self.cells.binary_search_by_key(&column, |(c, _)| *c) {
            Ok(i) => Some(i),
            Err(_) if self.cells.is_sorted_by_key(|(c, _)| *c) => None,
            Err(_) => self.cells.iter().position(|(c, _)| *c == column),
        }
    }
}

/// Why a page could not be mapped.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MapError {
    /// The record at `index` is not a JSON object.
    NotObject {
        /// The record's position in the page.
        index: usize,
    },
    /// The record at `index` carries no field naming a column.
    NoMatch {
        /// The record's position in the page.
        index: usize,
    },
}

/// Match every record of a page, failing on the first record that is not an
/// object or matches no column.
pub fn map_records<'a>(
    columns: &[TableColumn],
    records: &'a [Value],
    matching: ColumnMatching,
) -> Result<Vec<MatchedRow<'a>>, MapError> {
    let index_of = ColumnIndex::new(columns, matching);
    records
        .iter()
        .enumerate()
        .map(|(index, record)| {
            let obj = record.as_object().ok_or(MapError::NotObject { index })?;
            let cells = index_of.match_record(obj);
            if cells.is_empty() {
                return Err(MapError::NoMatch { index });
            }
            Ok(MatchedRow { index, cells })
        })
        .collect()
}

/// Column indices carried by at least one row, in table order: the column set
/// of an append, where a row missing one binds NULL.
pub fn union_columns(rows: &[MatchedRow<'_>], width: usize) -> Vec<usize> {
    let mut seen = vec![false; width];
    for row in rows {
        for (c, _) in &row.cells {
            if let Some(s) = seen.get_mut(*c) {
                *s = true;
            }
        }
    }
    (0..width).filter(|i| seen[*i]).collect()
}

/// Rows grouped by the exact column set each carries, in first-seen order:
/// an upsert of one group never names a column its rows omit, so an absent
/// column keeps its stored value instead of becoming NULL.
pub fn group_by_present<'r, 'a>(
    rows: &'r [MatchedRow<'a>],
    width: usize,
) -> Vec<(Vec<usize>, Vec<&'r MatchedRow<'a>>)> {
    let mut groups: Vec<(Vec<usize>, Vec<&'r MatchedRow<'a>>)> = Vec::new();
    let mut slot: HashMap<Vec<usize>, usize> = HashMap::new();
    for row in rows {
        let present: Vec<usize> = row
            .cells
            .iter()
            .map(|(c, _)| *c)
            .filter(|c| *c < width)
            .collect();
        match slot.get(&present) {
            Some(&i) => groups[i].1.push(row),
            None => {
                slot.insert(present.clone(), groups.len());
                groups.push((present, vec![row]));
            }
        }
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cols(names: &[&str]) -> Vec<TableColumn> {
        names.iter().map(|n| TableColumn::untyped(*n)).collect()
    }

    fn obj(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn two_fields_on_one_column_are_a_collision() {
        let c = cols(&["abc", "id"]);
        let o = obj(json!({"abc": 1, "ABC": 2, "id": 3}));
        for m in [ColumnMatching::CaseInsensitive, ColumnMatching::FoldUnique] {
            let idx = ColumnIndex::new(&c, m);
            let cells = idx.match_record(&o);
            let (field, column) = idx.collision(&o, cells.len()).expect("collision");
            assert_eq!(column, "abc", "{m:?}");
            assert!(field.eq_ignore_ascii_case("abc"), "{m:?}");
        }
        let c = cols(&["ABC"]);
        let o = obj(json!({"abc": 1, "ABC": 2}));
        let idx = ColumnIndex::new(&c, ColumnMatching::UpperFold);
        let cells = idx.match_record(&o);
        assert!(idx.collision(&o, cells.len()).is_some());
    }

    #[test]
    fn a_case_variant_of_an_exact_field_collides_beside_unknown_fields() {
        let c = cols(&["abc"]);
        let o = obj(json!({"abc": 1, "ABC": 2, "zzz": 3}));
        for m in [ColumnMatching::CaseInsensitive, ColumnMatching::FoldUnique] {
            let idx = ColumnIndex::new(&c, m);
            let cells = idx.match_record(&o);
            let (field, column) = idx.collision(&o, cells.len()).expect("collision");
            // Which of the two is found second depends on the map's key order
            // (sorted without `preserve_order`), so accept either spelling.
            assert!(["abc", "ABC"].contains(&field.as_str()), "{m:?}");
            assert_eq!(column.as_str(), "abc", "{m:?}");
        }
    }

    #[test]
    fn an_unknown_extra_field_is_not_a_collision() {
        let c = cols(&["abc"]);
        let o = obj(json!({"abc": 1, "zzz": 2}));
        let idx = ColumnIndex::new(&c, ColumnMatching::CaseInsensitive);
        let cells = idx.match_record(&o);
        assert!(idx.collision(&o, cells.len()).is_none());
        let exact = ColumnIndex::new(&c, ColumnMatching::Exact);
        let o = obj(json!({"abc": 1, "ABC": 2}));
        assert!(exact.collision(&o, 1).is_none());
    }

    #[test]
    fn exact_matching_ignores_case_variants() {
        let c = cols(&["id", "Name"]);
        let o = obj(json!({"id": 1, "name": "x"}));
        let m = match_record(&c, &o, ColumnMatching::Exact);
        assert_eq!(m, vec![(0, &json!(1))]);
        assert_eq!(
            unmatched_fields(&o, &c, ColumnMatching::Exact),
            vec!["name"]
        );
    }

    #[test]
    fn case_insensitive_prefers_the_exact_field() {
        let c = cols(&["Name"]);
        let o = obj(json!({"name": "lower", "Name": "exact"}));
        assert_eq!(
            match_record(&c, &o, ColumnMatching::CaseInsensitive),
            vec![(0, &json!("exact"))]
        );
        let o = obj(json!({"NAME": "upper"}));
        assert_eq!(
            match_record(&c, &o, ColumnMatching::CaseInsensitive),
            vec![(0, &json!("upper"))]
        );
        assert!(unmatched_fields(&o, &c, ColumnMatching::CaseInsensitive).is_empty());
    }

    #[test]
    fn fold_unique_refuses_ambiguous_and_shadowed_fields() {
        let c = cols(&["UserID", "a", "A"]);
        let o = obj(json!({"userid": 1, "a": 2}));
        assert_eq!(
            match_record(&c, &o, ColumnMatching::FoldUnique),
            vec![(0, &json!(1)), (1, &json!(2))]
        );
        let o = obj(json!({"userid": 1, "UserID": 2}));
        assert_eq!(
            match_record(&c, &o, ColumnMatching::FoldUnique),
            vec![(0, &json!(2))]
        );
        let o = obj(json!({"zz": 1}));
        assert_eq!(
            unmatched_fields(&o, &c, ColumnMatching::FoldUnique),
            vec!["zz"]
        );
        let names: Vec<String> = c.iter().map(|c| c.name.clone()).collect();
        assert_eq!(
            Value::Object(fold_record(&names, &obj(json!({"userid": 1, "kind": 2})))),
            json!({"UserID": 1, "kind": 2})
        );
    }

    #[test]
    fn upper_fold_reaches_only_all_upper_columns() {
        let c = cols(&["ID", "Mixed"]);
        let o = obj(json!({"id": 1, "mixed": 2}));
        assert_eq!(
            match_record(&c, &o, ColumnMatching::UpperFold),
            vec![(0, &json!(1))]
        );
        assert_eq!(
            unmatched_fields(&o, &c, ColumnMatching::UpperFold),
            vec!["mixed"]
        );
        let names: Vec<String> = c.iter().map(|c| c.name.clone()).collect();
        assert_eq!(
            column_for_field("id", &names, ColumnMatching::UpperFold),
            Some("ID")
        );
        assert_eq!(
            column_for_field("mixed", &names, ColumnMatching::UpperFold),
            None
        );
        assert_eq!(
            column_for_field("ID", &names, ColumnMatching::Exact),
            Some("ID")
        );
        assert_eq!(column_for_field("id", &names, ColumnMatching::Exact), None);
        assert_eq!(
            column_for_field("mixed", &names, ColumnMatching::CaseInsensitive),
            Some("Mixed")
        );
        let dup = vec!["a".to_string(), "A".to_string()];
        assert_eq!(
            column_for_field("x", &dup, ColumnMatching::FoldUnique),
            None
        );
        assert_eq!(
            column_for_field("aa", &dup, ColumnMatching::FoldUnique),
            None
        );
        assert_eq!(
            column_for_field("mixed", &names, ColumnMatching::FoldUnique),
            Some("Mixed")
        );
    }

    #[test]
    fn mapping_refuses_non_objects_and_unmatched_records() {
        let c = cols(&["id"]);
        let ok = vec![json!({"id": 1})];
        assert_eq!(
            map_records(&c, &ok, ColumnMatching::Exact).unwrap().len(),
            1
        );
        let bad = vec![json!({"id": 1}), json!(3)];
        assert_eq!(
            map_records(&c, &bad, ColumnMatching::Exact),
            Err(MapError::NotObject { index: 1 })
        );
        let none = vec![json!({"zz": 1})];
        assert_eq!(
            map_records(&c, &none, ColumnMatching::Exact),
            Err(MapError::NoMatch { index: 0 })
        );
    }

    #[test]
    fn union_and_groups_follow_carried_columns() {
        let c = cols(&["id", "a", "b"]);
        let records = vec![
            json!({"id": 1, "a": 1}),
            json!({"id": 2, "b": null}),
            json!({"id": 3, "a": 3}),
        ];
        let rows = map_records(&c, &records, ColumnMatching::Exact).unwrap();
        assert_eq!(union_columns(&rows, 3), vec![0, 1, 2]);
        let groups = group_by_present(&rows, 3);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, vec![0, 1]);
        assert_eq!(groups[0].1.len(), 2);
        assert_eq!(groups[1].0, vec![0, 2]);
        assert_eq!(rows[1].value(2), Some(&Value::Null));
        assert!(rows[1].value(1).is_none());
        assert_eq!(TableColumn::new("x", "int4").sql_type(), Some("int4"));
        assert_eq!(TableColumn::untyped("x").sql_type(), None);
    }

    #[test]
    fn column_index_agrees_with_field_for_under_every_matching() {
        let c = cols(&["id", "Name", "NAME", "Total", "CODE", "Mixed"]);
        let records = [
            json!({"id": 1, "name": "a", "total": 2, "code": "x", "mixed": 3}),
            json!({"ID": 1, "Name": "b", "TOTAL": 2, "Code": "y", "MIXED": 4}),
            json!({"Id": 1, "nAmE": "c", "Total": 5, "total": 6, "CODE": "z"}),
            json!({"other": 1}),
            json!({}),
        ];
        for matching in [
            ColumnMatching::Exact,
            ColumnMatching::CaseInsensitive,
            ColumnMatching::FoldUnique,
            ColumnMatching::UpperFold,
        ] {
            let index = ColumnIndex::new(&c, matching);
            for r in &records {
                let o = r.as_object().unwrap();
                let expected: Vec<(usize, &Value)> = c
                    .iter()
                    .enumerate()
                    .filter_map(|(i, col)| field_for(&col.name, &c, o, matching).map(|v| (i, v)))
                    .collect();
                assert_eq!(index.match_record(o), expected, "{matching:?} {r}");
                assert_eq!(match_record(&c, o, matching), expected);
            }
        }
    }

    #[test]
    fn matched_row_lookups_and_grouping_follow_cells() {
        let (a, b) = (json!(1), json!(2));
        let rows = vec![
            MatchedRow {
                index: 0,
                cells: vec![(0, &a), (3, &b)],
            },
            MatchedRow {
                index: 1,
                cells: vec![(1, &a)],
            },
            MatchedRow {
                index: 2,
                cells: vec![(0, &b), (3, &a)],
            },
        ];
        assert_eq!(rows[0].value(3), Some(&b));
        assert_eq!(rows[0].value(1), None);
        assert!(rows[1].carries(1) && !rows[1].carries(0));
        assert_eq!(union_columns(&rows, 4), vec![0, 1, 3]);
        let groups = group_by_present(&rows, 4);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, vec![0, 3]);
        assert_eq!(
            groups[0].1.iter().map(|r| r.index).collect::<Vec<_>>(),
            vec![0, 2]
        );
        assert_eq!(groups[1].0, vec![1]);
        // Cells a caller reordered are still found.
        let mut row = rows[2].clone();
        row.cells.reverse();
        assert_eq!(row.value(0), Some(&b));
        assert_eq!(row.value(3), Some(&a));
        assert!(row.carries(0) && !row.carries(1));
    }
}
