//! `/mcp` HTTP route for `faucet serve --mcp` (issue #420).
//!
//! A Streamable-HTTP MCP transport: one JSON-RPC 2.0 request per POST, the
//! response returned as the body. The route is mounted inside the
//! bearer-auth/RBAC `route_layer`, so every call is authenticated and lands in
//! the audit log like any other control-plane action. Mutating tools
//! additionally require the caller to hold the `RunWrite` scope — ANDed with
//! the server's `--mcp-allow-mutations` flag — so a `Viewer` token can never
//! mutate even on a mutation-enabled server.

use crate::serve::rbac::{AuthContext, Permission};
use crate::serve::state::ServerState;
use axum::Extension;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;

/// Per-route MCP flags injected in `build_router`.
#[derive(Clone, Copy)]
pub struct McpRouteFlags {
    pub allow_mutations: bool,
}

pub async fn handle(
    State(state): State<ServerState>,
    Extension(actor): Extension<AuthContext>,
    Extension(flags): Extension<McpRouteFlags>,
    headers: axum::http::HeaderMap,
    body: String,
) -> axum::response::Response {
    if !crate::serve::guard::content_type_accepted(
        &headers,
        false,
        &["application/json".to_string()],
    ) {
        return crate::serve::error::ServeError::UnsupportedMediaType(
            "the MCP endpoint takes a JSON-RPC body sent as `Content-Type: application/json`"
                .into(),
        )
        .into_response();
    }
    // Mutating tools require BOTH the server flag and the caller's RunWrite scope.
    let can_mutate = flags.allow_mutations && actor.role.grants(Permission::RunWrite);
    // The config-executing tools (`validate_config`, `preview`) build the
    // connectors the caller describes and resolve `${env:}` / `${file:}` /
    // `${secret:}` against this process's environment and filesystem. That is
    // server-side file read plus outbound network reach, so it takes the same
    // scope as `POST /v1/doctor` — which submits a config to be probed — rather
    // than the route's baseline read scope. Without this a `viewer` token could
    // read arbitrary server files via a `csv` source (#456 C4).
    let can_execute_config = actor.role.grants(Permission::Doctor);

    // The context a caller sees (its tools depend on its permissions), and the
    // same context with every permission, which names every tool this server
    // has: a refused call to a real tool is still audited by its name.
    let build_ctx = |mutate: bool, execute: bool, template_admin: bool, changes: bool| {
        let auth = crate::auth_catalog::build_auth_catalog(None)
            .map_err(|e| format!("failed to build auth catalog: {e}"))?;
        // The server's run-history backend doubles as the pipeline-template
        // registry (#444), so an agent on `/mcp` sees the same templates the
        // `/v1/templates` endpoints and `faucet template` do.
        let ctx = crate::mcp::McpContext::new(auth, mutate)
            .with_config_execution(execute)
            .with_template_admin(template_admin)
            .with_submitted_origin(state.caller_origin())
            .with_approval_required(state.require_approval().to_vec());
        let ctx = ctx.with_server(crate::mcp::ChangeProposer {
            state: state.clone(),
            actor: actor.clone(),
        });
        #[cfg(feature = "templates")]
        let ctx = ctx.with_templates(state.history());
        // Change requests (#703): an agent that may submit a run may propose
        // one.
        Ok::<_, String>(if changes {
            ctx.with_changes(crate::mcp::ChangeProposer {
                state: state.clone(),
                actor: actor.clone(),
            })
        } else {
            ctx
        })
    };
    let ctx = match build_ctx(
        can_mutate,
        can_execute_config,
        actor.role.grants(Permission::TemplateAdmin),
        actor.role.grants(Permission::ChangeRequest),
    ) {
        Ok(c) => c,
        Err(message) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, message).into_response();
        }
    };
    let known_tools: std::collections::HashSet<&'static str> =
        match build_ctx(true, true, true, true) {
            Ok(full) => crate::mcp::tools::tool_defs(&full)
                .iter()
                .map(|d| d.name)
                .collect(),
            Err(_) => Default::default(),
        };
    // The call and its audit row run in one spawned task, so a client that
    // disconnects mid-call (axum drops this future) cannot cancel the run the
    // tool already started, or lose the record of it.
    let task_state = state.clone();
    let task_actor = actor.clone();
    let task = tokio::spawn(async move {
        let state = task_state;
        let actor = task_actor;
        let request = match crate::mcp::parse_message(&body) {
            Ok(request) => request,
            Err(error) => {
                crate::serve::audit::write(&state, &actor, "mcp", None, None, "error").await;
                return (StatusCode::OK, Some(error));
            }
        };
        // A `tools/call` with no id is a notification, which is never
        // answered, so the tool would silently not run: refuse it instead of
        // reporting a success that did nothing.
        if request.method == "tools/call" && request.id.is_none() {
            crate::serve::audit::write_target(
                &state,
                &actor,
                "mcp",
                "mcp:<unknown>".to_string(),
                "error",
            )
            .await;
            return (
                StatusCode::BAD_REQUEST,
                Some(crate::mcp::protocol::error_no_id(
                    -32600,
                    "a tools/call request needs an `id`; a call without one is a notification and is not run",
                )),
            );
        }
        let tool = request
            .params
            .get("name")
            .and_then(|name| name.as_str())
            .filter(|_| request.method == "tools/call")
            .map(str::to_string);
        let advertised = tool
            .as_deref()
            .is_some_and(|name| known_tools.contains(name));
        let response = crate::mcp::dispatch(&ctx, request).await;
        // The outcome is what the response says: a tool error or a JSON-RPC
        // error is a failure, whichever way it was produced.
        let failed = response.as_ref().is_some_and(|r| {
            r.pointer("/result/isError").and_then(|e| e.as_bool()) == Some(true)
                || r.get("error").is_some()
        });
        let result = if failed { "error" } else { "ok" };
        match tool {
            Some(name) if advertised => {
                crate::serve::audit::write_target(
                    &state,
                    &actor,
                    "mcp",
                    format!("mcp:{name}"),
                    result,
                )
                .await;
            }
            Some(name) => {
                // Not a tool this server advertises: the name is the caller's
                // text, so the audit row never stores it as a target.
                let shown: String = name.chars().filter(|c| !c.is_control()).take(64).collect();
                let detail = serde_json::json!({ "tool": shown }).to_string();
                crate::serve::audit::write_target_detail(
                    &state,
                    &actor,
                    "mcp",
                    "mcp:<unknown>".to_string(),
                    detail,
                    result,
                )
                .await;
            }
            // A notification (no tool) runs nothing; it gets no tool row.
            None => crate::serve::audit::write(&state, &actor, "mcp", None, None, result).await,
        }
        (StatusCode::OK, response)
    });
    let (status, response) = match task.await {
        Ok(done) => done,
        Err(_) => {
            crate::serve::audit::write(&state, &actor, "mcp", None, None, "error").await;
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };

    match response {
        Some(response) => (
            status,
            [(header::CONTENT_TYPE, "application/json")],
            crate::mcp::render(response),
        )
            .into_response(),
        // A notification (no id) gets no body.
        None => StatusCode::ACCEPTED.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::AuditFilter;
    use crate::serve::rbac::Role;
    use crate::serve::test_support::test_state;

    fn actor(role: Role) -> AuthContext {
        AuthContext {
            principal: "tester".into(),
            role,
            source_ip: None,
            tenant: None,
        }
    }

    fn json_headers() -> axum::http::HeaderMap {
        let mut h = axum::http::HeaderMap::new();
        h.insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        h
    }

    #[tokio::test]
    async fn a_body_not_sent_as_json_is_refused() {
        let mut plain = axum::http::HeaderMap::new();
        plain.insert(header::CONTENT_TYPE, "text/plain".parse().unwrap());
        for headers in [plain, axum::http::HeaderMap::new()] {
            let resp = handle(
                State(test_state()),
                Extension(actor(Role::Admin)),
                Extension(McpRouteFlags {
                    allow_mutations: true,
                }),
                headers,
                r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
    }

    async fn body_text(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn admin_with_flag_sees_run_pipeline() {
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Admin)),
            Extension(McpRouteFlags {
                allow_mutations: true,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
        )
        .await;
        assert!(body_text(resp).await.contains("run_pipeline"));
    }

    #[tokio::test]
    async fn viewer_cannot_see_run_pipeline_even_with_flag() {
        // RBAC gate: a Viewer lacks RunWrite, so the mutating tool stays hidden
        // even on a mutation-enabled server.
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Viewer)),
            Extension(McpRouteFlags {
                allow_mutations: true,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
        )
        .await;
        assert!(!body_text(resp).await.contains("run_pipeline"));
    }

    /// #456 C4: `/mcp`'s baseline scope is `SchemaRead` (Viewer), but `preview`
    /// builds the source a caller names and returns its records — so a Viewer
    /// could read any file the server can (`csv` with `path: /etc/passwd`) and
    /// reach any host it can. Those two tools now need the `Doctor` scope, the
    /// same one `POST /v1/doctor` requires for submitting a config to be probed.
    #[tokio::test]
    async fn viewer_cannot_reach_the_config_executing_tools() {
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Viewer)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
        )
        .await;
        let body = body_text(resp).await;
        assert!(!body.contains("validate_config"), "{body}");
        assert!(!body.contains("\"preview\""), "{body}");
        assert!(body.contains("list_connectors"), "{body}");
    }

    /// …and calling one anyway is refused rather than executed.
    #[tokio::test]
    async fn viewer_calling_preview_is_refused() {
        let state = test_state();
        let resp = handle(
            State(state.clone()),
            Extension(actor(Role::Viewer)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"preview","arguments":{"config":"version: 1\npipeline:\n  source: { type: csv, config: { path: /etc/passwd } }\n  sink: { type: stdout, config: {} }\n"}}}"#.to_string(),
        )
        .await;
        let body = body_text(resp).await;
        assert!(body.contains("\"isError\":true"), "{body}");
        assert!(body.contains("operator"), "{body}");
        assert!(!body.contains("root:"), "no file content may leak: {body}");
        let entries = state
            .history()
            .list_audit(&AuditFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(entries.iter().any(|entry| entry.action == "mcp"
            && entry.target.as_deref() == Some("mcp:preview")
            && entry.result == "error"));
    }

    /// An operator holds `Doctor`, so the tools are available to them.
    #[tokio::test]
    async fn operator_can_see_the_config_executing_tools() {
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Operator)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
        )
        .await;
        let body = body_text(resp).await;
        assert!(body.contains("validate_config"), "{body}");
        assert!(body.contains("preview"), "{body}");
    }

    #[tokio::test]
    async fn flag_off_hides_run_pipeline_for_admin() {
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Admin)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.to_string(),
        )
        .await;
        assert!(!body_text(resp).await.contains("run_pipeline"));
    }

    #[tokio::test]
    async fn tools_call_is_dispatched_and_audited() {
        let state = test_state();
        let resp = handle(
            State(state.clone()),
            Extension(actor(Role::Viewer)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_connectors","arguments":{"kind":"state"}}}"#.to_string(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = body_text(resp).await;
        assert!(body.contains("state_stores"));

        // The call was recorded in the audit log under action "mcp".
        let entries = state
            .history()
            .list_audit(&AuditFilter {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(entries.iter().any(|e| e.action == "mcp"
            && e.principal == "tester"
            && e.target.as_deref() == Some("mcp:list_connectors")
            && e.result == "ok"));
    }

    #[tokio::test]
    async fn notification_returns_202() {
        let state = test_state();
        let resp = handle(
            State(state),
            Extension(actor(Role::Admin)),
            Extension(McpRouteFlags {
                allow_mutations: false,
            }),
            json_headers(),
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.to_string(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
    }
}
