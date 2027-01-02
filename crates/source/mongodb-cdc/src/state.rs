//! State key derivation and resume-token bookmark serialization.
//!
//! Bookmark shape (round-trips through `serde_json::Value`):
//!
//! ```json
//! { "resume_token": { "_data": "8264..." } }
//! ```

use crate::config::Scope;
use faucet_core::FaucetError;
use mongodb::bson::{self, Bson};
use mongodb::change_stream::event::ResumeToken;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// State key for a given watch scope.
///
/// `cluster` → `mongodb-cdc:cluster`
/// `database` → `mongodb-cdc:db:<database>`
/// `collection` → `mongodb-cdc:coll:<database>.<collection>`
pub fn state_key(scope: &Scope) -> String {
    match scope {
        Scope::Cluster => "mongodb-cdc:cluster".to_string(),
        Scope::Database { database } => format!("mongodb-cdc:db:{database}"),
        Scope::Collection {
            database,
            collection,
        } => {
            format!("mongodb-cdc:coll:{database}.{collection}")
        }
    }
}

/// The cluster identity of a connection string: the `replicaSet` name when
/// there is one (`rs..<name>`, stable when a member is replaced, the host list
/// edited, or the URI switched to `mongodb+srv://`), otherwise its sorted,
/// lower-cased `host[:port]` list. Never credentials or other options.
/// Characters outside letters, digits, `.`, `-` and `_` become `_`, and hosts
/// join with `+`.
pub fn cluster_identity(uri: &str) -> String {
    let rest = uri.split_once("://").map_or(uri, |(_, r)| r);
    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let hosts = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let mut hosts: Vec<String> = hosts
        .split(',')
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();
    hosts.sort();
    let out = match uri
        .split_once('?')
        .and_then(|(_, q)| q.split('&').find_map(|kv| kv.strip_prefix("replicaSet=")))
        .filter(|rs| !rs.is_empty())
    {
        Some(rs) => format!("rs..{rs}"),
        None => hosts.join(".."),
    };
    out.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// [`state_key`] with the cluster identity in it: `mongodb-cdc:<cluster>:<scope part>`.
pub fn scoped_state_key(uri: &str, scope: &Scope) -> String {
    let base = state_key(scope);
    let part = base.strip_prefix("mongodb-cdc:").unwrap_or(&base);
    format!("mongodb-cdc:{}:{part}", cluster_identity(uri))
}

/// Durable bookmark wrapping a resume token.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Bookmark {
    /// The opaque resume token as relaxed extended JSON (e.g. `{"_data": "..."}`).
    pub resume_token: Value,
    /// True when this token was captured from an **Invalidate** change event
    /// (the collection was dropped/renamed, or a dropDatabase for db scope).
    /// MongoDB forbids `resumeAfter` on an invalidate token — only `startAfter`
    /// — so on resume the source must open the next stream with `start_after`,
    /// or every subsequent watch open fails and the CDC pipeline wedges
    /// permanently (audit #321 M3). Absent from schema-0 bookmarks (defaults
    /// `false`); always written from schema 1 (#736).
    #[serde(default)]
    pub invalidate: bool,
}

/// The bookmark shape version (#736). Schema 1 always writes `invalidate`;
/// schema 0 omitted it when `false`, so an absent flag was ambiguous.
pub const STATE_SCHEMA: u32 = 1;

/// Bring a bookmark stored at shape version `from` up to [`STATE_SCHEMA`].
pub fn migrate_state(from: u32, data: Value) -> Result<Value, FaucetError> {
    match from {
        0 => Bookmark::from_value(data)?.to_value(),
        STATE_SCHEMA => Ok(data),
        other => Err(FaucetError::State(format!(
            "mongodb-cdc has no bookmark schema {other} (this release reads up to {STATE_SCHEMA})"
        ))),
    }
}

impl Bookmark {
    /// Build a bookmark from a driver `ResumeToken`.
    pub fn from_token(token: &ResumeToken) -> Result<Self, FaucetError> {
        let bson = bson::to_bson(token)
            .map_err(|e| FaucetError::State(format!("mongodb-cdc resume token serialize: {e}")))?;
        Ok(Self {
            resume_token: bson.into_relaxed_extjson(),
            invalidate: false,
        })
    }

    /// Parse a bookmark previously emitted by `to_value`.
    pub fn from_value(v: Value) -> Result<Self, FaucetError> {
        serde_json::from_value(v)
            .map_err(|e| FaucetError::State(format!("mongodb-cdc bookmark parse: {e}")))
    }

    /// Serialize for the state store.
    pub fn to_value(&self) -> Result<Value, FaucetError> {
        serde_json::to_value(self)
            .map_err(|e| FaucetError::State(format!("mongodb-cdc bookmark serialize: {e}")))
    }

    /// Decode the stored resume token back into a driver `ResumeToken`.
    pub fn to_token(&self) -> Result<ResumeToken, FaucetError> {
        let bson: Bson = bson::to_bson(&self.resume_token)
            .map_err(|e| FaucetError::State(format!("mongodb-cdc resume token to bson: {e}")))?;
        bson::from_bson(bson)
            .map_err(|e| FaucetError::State(format!("mongodb-cdc resume token decode: {e}")))
    }
}

#[cfg(test)]
mod scoped_tests {
    use super::*;

    #[test]
    fn the_identity_names_hosts_and_replica_set_but_never_credentials() {
        let a = cluster_identity(
            "mongodb://user:secret@B.example:27017,a.example:27018/db?replicaSet=rs0&tls=true",
        );
        assert_eq!(a, "rs..rs0");
        assert!(!a.contains("secret") && !a.contains("user"));
        assert_eq!(
            cluster_identity("mongodb://a.example:27018,b.example:27017"),
            "a.example_27018..b.example_27017"
        );
        // C1: with a replica-set name the hosts are not part of the identity, so
        // replacing a member or switching to srv keeps the key (and the bookmark).
        assert_eq!(
            scoped_state_key("mongodb://a,b,c/?replicaSet=rs0", &Scope::Cluster),
            scoped_state_key(
                "mongodb+srv://cluster.example/?replicaSet=rs0",
                &Scope::Cluster
            )
        );
        assert_ne!(
            scoped_state_key("mongodb://a/?replicaSet=rs0", &Scope::Cluster),
            scoped_state_key("mongodb://a/?replicaSet=rs1", &Scope::Cluster)
        );
        assert_ne!(
            scoped_state_key("mongodb://h1/", &Scope::Cluster),
            scoped_state_key("mongodb://h2/", &Scope::Cluster)
        );
        // Every rendering is a legal state key (no `+` or `=`).
        for uri in [
            "mongodb://h1:1/?replicaSet=r",
            "mongodb://a:1,b:2,c:3/",
            "mongodb+srv://cluster.example/",
        ] {
            faucet_core::state::validate_state_key(&scoped_state_key(uri, &Scope::Cluster))
                .unwrap_or_else(|e| panic!("{uri}: {e}"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn state_key_cluster() {
        assert_eq!(state_key(&Scope::Cluster), "mongodb-cdc:cluster");
    }

    #[test]
    fn state_key_database() {
        assert_eq!(
            state_key(&Scope::Database {
                database: "app".into()
            }),
            "mongodb-cdc:db:app"
        );
    }

    #[test]
    fn state_key_collection() {
        assert_eq!(
            state_key(&Scope::Collection {
                database: "app".into(),
                collection: "users".into()
            }),
            "mongodb-cdc:coll:app.users"
        );
    }

    #[test]
    fn bookmark_value_round_trip() {
        let b = Bookmark {
            resume_token: json!({ "_data": "8264AB" }),
            ..Default::default()
        };
        let v = b.to_value().unwrap();
        let parsed = Bookmark::from_value(v).unwrap();
        assert_eq!(parsed, b);
    }

    #[test]
    fn bookmark_token_round_trip() {
        let b = Bookmark {
            resume_token: json!({ "_data": "8264AB00" }),
            ..Default::default()
        };
        let token = b.to_token().unwrap();
        let b2 = Bookmark::from_token(&token).unwrap();
        assert_eq!(b2.resume_token["_data"], json!("8264AB00"));
    }

    #[test]
    fn from_value_rejects_garbage() {
        assert!(Bookmark::from_value(json!({})).is_err());
        assert!(Bookmark::from_value(json!("bare")).is_err());
    }

    #[test]
    fn invalidate_flag_serde_is_backward_compatible() {
        // #321 M3: a legacy bookmark without the field parses as invalidate=false
        // and a non-invalidate bookmark omits the field entirely (compact state).
        let legacy = Bookmark::from_value(json!({ "resume_token": { "_data": "AA" } })).unwrap();
        assert!(!legacy.invalidate);
        let normal = Bookmark {
            resume_token: json!({ "_data": "AA" }),
            invalidate: false,
        };
        let v = normal.to_value().unwrap();
        // Schema 1 (#736) writes the flag explicitly; versioned state replaces
        // the byte-compatibility schema 0 kept by omitting it.
        assert_eq!(v["invalidate"], json!(false), "{v}");
        // An invalidate bookmark serializes the flag and round-trips.
        let inv = Bookmark {
            resume_token: json!({ "_data": "BB" }),
            invalidate: true,
        };
        let back = Bookmark::from_value(inv.to_value().unwrap()).unwrap();
        assert!(back.invalidate);
    }

    #[test]
    fn schema_zero_bookmarks_migrate_to_an_explicit_flag() {
        let migrated = migrate_state(0, json!({ "resume_token": { "_data": "AA" } })).unwrap();
        assert_eq!(
            migrated,
            json!({ "resume_token": { "_data": "AA" }, "invalidate": false })
        );
        let inv = migrate_state(
            0,
            json!({ "resume_token": { "_data": "AA" }, "invalidate": true }),
        )
        .unwrap();
        assert_eq!(inv["invalidate"], json!(true));
        assert_eq!(migrate_state(1, json!({"x": 1})).unwrap(), json!({"x": 1}));
        assert!(migrate_state(0, json!("garbage")).is_err());
        assert!(migrate_state(2, json!({})).is_err());
    }
}
