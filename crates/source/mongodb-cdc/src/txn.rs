//! Keeping the transaction fields of a change event intact (pure).
//!
//! The page cut keeps one source transaction on one page by reading the
//! event's `lsid` and `txnNumber`. A user pipeline stage can remove them; the
//! functions here add them back to an inclusion `$project`, recognise the other
//! stages that can drop them, and decide where a page may be cut when they
//! cannot be trusted.

use mongodb::bson::{Bson, Document};

/// The event fields that identify a multi-document transaction.
pub(crate) const TXN_FIELDS: [&str; 2] = ["lsid", "txnNumber"];

/// Largest buffer a source with unreliable transaction identity may hold
/// before it cuts a page anyway (capped further by `max_staged_records`).
pub(crate) const DEGRADE_CAP: usize = 100_000;

/// Whether projection key `key` is `field`, a path below it, or a parent of it.
fn overlaps(key: &str, field: &str) -> bool {
    key == field
        || key
            .strip_prefix(field)
            .is_some_and(|rest| rest.starts_with('.'))
        || field
            .strip_prefix(key)
            .is_some_and(|rest| rest.starts_with('.'))
}

/// A projection value that includes its field (`1`, `true`, a non-zero number).
fn includes(v: &Bson) -> bool {
    match v {
        Bson::Boolean(b) => *b,
        Bson::Int32(n) => *n != 0,
        Bson::Int64(n) => *n != 0,
        Bson::Double(n) => *n != 0.0,
        _ => false,
    }
}

/// A projection value that excludes its field (`0`, `false`).
fn excludes(v: &Bson) -> bool {
    match v {
        Bson::Boolean(b) => !*b,
        Bson::Int32(n) => *n == 0,
        Bson::Int64(n) => *n == 0,
        Bson::Double(n) => *n == 0.0,
        _ => false,
    }
}

/// Whether a `$project` body is in inclusion mode: some field other than
/// `_id` is included or computed. A body with only exclusions (or only
/// `_id: 0`) keeps every other field.
fn is_inclusion(body: &Document) -> bool {
    body.iter().any(|(k, v)| k != "_id" && !excludes(v))
}

/// Add `lsid: 1` / `txnNumber: 1` to every inclusion `$project` stage that
/// names neither (nor a path below or above it), so a custom projection cannot
/// remove the transaction identity. Every other stage is left as written.
pub(crate) fn augment_projection(stage: &mut Document) {
    let Some(Bson::Document(body)) = stage.get_mut("$project") else {
        return;
    };
    if !is_inclusion(body) {
        return;
    }
    for field in TXN_FIELDS {
        if !body.keys().any(|k| overlaps(k, field)) {
            body.insert(field, 1);
        }
    }
}

/// Whether `stage` can remove or rewrite `lsid` / `txnNumber`: an exclusion
/// `$project` or `$unset` naming either, a computed or non-inclusion
/// `$project` entry for either, `$replaceRoot` / `$replaceWith`, or
/// `$set` / `$addFields` assigning either.
pub(crate) fn stage_may_drop_txn_fields(stage: &Document) -> bool {
    let Some((name, body)) = stage.iter().next() else {
        return false;
    };
    let names_txn = |k: &str| TXN_FIELDS.iter().any(|f| overlaps(k, f));
    match (name.as_str(), body) {
        ("$project", Bson::Document(d)) => {
            let inclusion = is_inclusion(d);
            d.iter()
                .any(|(k, v)| names_txn(k) && !(inclusion && includes(v)))
        }
        ("$unset", Bson::String(s)) => names_txn(s),
        ("$unset", Bson::Array(a)) => a
            .iter()
            .any(|v| matches!(v, Bson::String(s) if names_txn(s))),
        ("$replaceRoot" | "$replaceWith", _) => true,
        ("$set" | "$addFields", Bson::Document(d)) => d.keys().any(|k| names_txn(k)),
        _ => false,
    }
}

/// Whether any stage of a pipeline can drop the transaction fields.
pub(crate) fn pipeline_drops_txn_fields(stages: &[Document]) -> bool {
    stages.iter().any(stage_may_drop_txn_fields)
}

/// Where a page may be cut once the buffer holds `buffered` records.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Cut {
    /// Keep buffering.
    No,
    /// Cut here: the buffer is full and the transaction is complete.
    Yes,
    /// Cut here although the transaction identity cannot be trusted: the
    /// buffer reached its degrade threshold.
    Degraded,
}

/// The page-cut decision. With a reliable transaction identity a page is cut
/// when the buffer is full (`chunk`) and the transaction boundary holds
/// (`boundary`). With an unreliable one a size-based cut could split a
/// transaction, so pages are cut only when the server has nothing more to
/// deliver (handled by the caller) or when the buffer reaches `degrade_at`.
pub(crate) fn cut_decision(
    unreliable: bool,
    buffered: usize,
    chunk: usize,
    degrade_at: usize,
    boundary: bool,
) -> Cut {
    if buffered < chunk {
        return Cut::No;
    }
    if !unreliable {
        return if boundary { Cut::Yes } else { Cut::No };
    }
    if buffered >= degrade_at {
        Cut::Degraded
    } else {
        Cut::No
    }
}

/// The buffer size at which an unreliable-identity source degrades.
pub(crate) fn degrade_threshold(max_staged: Option<usize>) -> usize {
    max_staged
        .map_or(DEGRADE_CAP, |m| m.min(DEGRADE_CAP))
        .max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::doc;

    #[test]
    fn projection_values_include_or_exclude_by_every_numeric_type() {
        for v in [
            Bson::Boolean(true),
            Bson::Int32(1),
            Bson::Int64(2),
            Bson::Double(0.5),
        ] {
            assert!(includes(&v), "{v:?}");
            assert!(!excludes(&v), "{v:?}");
        }
        for v in [
            Bson::Boolean(false),
            Bson::Int32(0),
            Bson::Int64(0),
            Bson::Double(0.0),
        ] {
            assert!(excludes(&v), "{v:?}");
            assert!(!includes(&v), "{v:?}");
        }
        // An expression is neither: it can drop the field either way.
        let expr = Bson::String("$x".into());
        assert!(!includes(&expr) && !excludes(&expr));
    }

    fn project(body: Document) -> Document {
        doc! { "$project": body }
    }

    fn augmented(stage: Document) -> Document {
        let mut s = stage;
        augment_projection(&mut s);
        s
    }

    #[test]
    fn an_inclusion_project_keeps_the_transaction_fields() {
        let out = augmented(project(doc! { "fullDocument": 1, "ns": 1 }));
        assert_eq!(
            out,
            project(doc! { "fullDocument": 1, "ns": 1, "lsid": 1, "txnNumber": 1 })
        );
    }

    #[test]
    fn a_stage_that_already_names_the_fields_is_left_alone() {
        // Adding `lsid: 1` next to `lsid.id` would be a path collision.
        let dotted = project(doc! { "ns": 1, "lsid.id": 1 });
        let out = augmented(dotted.clone());
        assert_eq!(out, project(doc! { "ns": 1, "lsid.id": 1, "txnNumber": 1 }));
        let named = project(doc! { "ns": 1, "lsid": 1, "txnNumber": 1 });
        assert_eq!(augmented(named.clone()), named);
        let computed = project(doc! { "ns": 1, "lsid": "$other" });
        assert_eq!(
            augmented(computed),
            project(doc! { "ns": 1, "lsid": "$other", "txnNumber": 1 })
        );
    }

    #[test]
    fn exclusion_projects_and_other_stages_are_not_augmented() {
        for stage in [
            project(doc! { "fullDocument": 0 }),
            project(doc! { "_id": 0 }),
            doc! { "$match": { "a": 1 } },
            doc! { "$set": { "x": 1 } },
        ] {
            assert_eq!(augmented(stage.clone()), stage);
        }
        // A project that only drops `_id` while including a field is inclusion.
        assert_eq!(
            augmented(project(doc! { "_id": 0, "ns": 1 })),
            project(doc! { "_id": 0, "ns": 1, "lsid": 1, "txnNumber": 1 })
        );
    }

    #[test]
    fn stages_that_can_drop_the_fields_are_recognised() {
        let drops = [
            project(doc! { "lsid": 0 }),
            project(doc! { "txnNumber": 0, "fullDocument": 0 }),
            project(doc! { "ns": 1, "lsid": "$x" }),
            doc! { "$unset": "lsid" },
            doc! { "$unset": ["a", "txnNumber"] },
            doc! { "$replaceRoot": { "newRoot": "$fullDocument" } },
            doc! { "$replaceWith": "$fullDocument" },
            doc! { "$set": { "lsid": null } },
            doc! { "$addFields": { "txnNumber": 1 } },
        ];
        for stage in &drops {
            assert!(stage_may_drop_txn_fields(stage), "{stage}");
        }
        let keeps = [
            project(doc! { "ns": 1, "lsid": 1, "txnNumber": 1 }),
            project(doc! { "ns": 1, "lsid.id": 1 }),
            project(doc! { "fullDocument": 0 }),
            doc! { "$unset": "fullDocument" },
            doc! { "$set": { "x": 1 } },
            doc! { "$match": { "a": 1 } },
            doc! {},
        ];
        for stage in &keeps {
            assert!(!stage_may_drop_txn_fields(stage), "{stage}");
        }
        assert!(pipeline_drops_txn_fields(&[
            keeps[0].clone(),
            drops[3].clone()
        ]));
        assert!(!pipeline_drops_txn_fields(&keeps));
    }

    #[test]
    fn an_unreliable_identity_cuts_only_at_the_degrade_threshold() {
        // Reliable: the boundary decides.
        assert_eq!(cut_decision(false, 5, 5, 100, true), Cut::Yes);
        assert_eq!(cut_decision(false, 5, 5, 100, false), Cut::No);
        assert_eq!(cut_decision(false, 4, 5, 100, true), Cut::No);
        // Unreliable: a full buffer is not enough, the threshold is.
        assert_eq!(cut_decision(true, 5, 5, 100, true), Cut::No);
        assert_eq!(cut_decision(true, 100, 5, 100, false), Cut::Degraded);
        assert_eq!(cut_decision(true, 3, 5, 2, true), Cut::No);
    }

    #[test]
    fn the_degrade_threshold_is_the_smaller_of_the_cap_and_the_staging_cap() {
        assert_eq!(degrade_threshold(None), DEGRADE_CAP);
        assert_eq!(degrade_threshold(Some(10)), 10);
        assert_eq!(degrade_threshold(Some(10_000_000)), DEGRADE_CAP);
        assert_eq!(degrade_threshold(Some(0)), 1);
    }
}
