//! A `_bulk` responder that answers every action line with its own `201`
//! item, as a conforming Elasticsearch does.

use serde_json::{Value, json};
use wiremock::{Request, Respond, ResponseTemplate};

/// Answers a bulk request with one `{ <action>: { status: 201 } }` item per
/// action line.
pub struct BulkOk;

impl Respond for BulkOk {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let body = String::from_utf8_lossy(&req.body);
        let items: Vec<Value> = body
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter_map(|v| {
                let o = v.as_object()?;
                let (k, inner) = o.iter().next()?;
                (o.len() == 1
                    && matches!(k.as_str(), "index" | "create" | "update" | "delete")
                    && inner.is_object())
                .then(|| json!({ k.clone(): {"status": 201} }))
            })
            .collect();
        ResponseTemplate::new(200)
            .set_body_json(json!({"took": 1, "errors": false, "items": items}))
    }
}
