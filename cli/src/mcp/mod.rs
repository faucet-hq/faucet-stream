//! MCP (Model Context Protocol) server surface for faucet (issue #420).
//!
//! A transport-agnostic JSON-RPC 2.0 dispatcher ([`handle_message`]) plus the
//! tool implementations ([`tools`]). Two front-ends drive it:
//!
//! - **stdio** — the `faucet mcp` subcommand ([`crate::commands::mcp`]), for
//!   local agents (Claude Desktop / Code).
//! - **Streamable HTTP** — the `/mcp` route mounted by `faucet serve --mcp`,
//!   which inherits serve's bearer-auth + RBAC + audit.
//!
//! The dispatcher re-exposes existing faucet capabilities (list / schema /
//! scaffold / validate / preview, and a gated `run_pipeline`) in the shape an
//! LLM agent speaks; it re-implements no pipeline logic. Read-only tools are
//! always available; the mutating `run_pipeline` tool appears only when the
//! context is constructed with `allow_mutations = true` (the `--allow-mutations`
//! flag, ANDed with the caller's RBAC scope on the HTTP transport).

pub mod args;
pub mod protocol;
pub mod tools;

use crate::auth_catalog::AuthCatalog;
use protocol::*;
use serde_json::{Value, json};

/// Everything a tool handler needs, independent of transport.
pub struct McpContext {
    /// Shared auth providers (for `preview`/`run_pipeline` connector builds).
    pub auth: AuthCatalog,
    /// Whether mutating tools (`run_pipeline`, `register_template`,
    /// `run_template`) are exposed and callable.
    pub allow_mutations: bool,
    /// Whether tools that **act on a caller-supplied config** — `validate_config`
    /// and `preview` — are exposed and callable.
    ///
    /// These are read-only in the sense that they write nothing, but they are not
    /// harmless: `preview` constructs the connector the caller describes and
    /// returns its records, and both resolve `${env:}` / `${file:}` /
    /// `${secret:}` against the *server's* environment and filesystem. On the
    /// HTTP transport that is server-side file read and outbound network reach,
    /// so it requires the same scope as `POST /v1/doctor` (operator+) rather than
    /// the schema-read scope the route's baseline uses (#456 C4). The stdio
    /// transport runs as the local user and sets this `true`.
    pub allow_config_execution: bool,
    /// Whether the template-lifecycle tools (`register_template`,
    /// `launch_template`, `rollback_template`, `deprecate_template`) are exposed
    /// and callable, on top of `allow_mutations`. The HTTP transport passes the
    /// caller's `TemplateAdmin` decision (admin-only, #698); `run_template` needs
    /// only `allow_mutations`. The stdio transport runs as the local user and
    /// sets this `true`.
    pub allow_template_admin: bool,
    /// The pipeline template registry (#444), when one is wired: `faucet serve
    /// --mcp` passes its own `--history` backend; `faucet mcp` needs
    /// `--template-store`. Absent = the template tools are not advertised at all,
    /// so an agent never sees a tool it cannot use.
    #[cfg(feature = "templates")]
    pub templates: Option<crate::templates::TemplateStore>,
    /// The change-request proposer (#703), when the transport can reach a
    /// server: `faucet serve --mcp` wires its own state and the caller's
    /// identity, so `propose_run` / `propose_template` create pending requests
    /// as that principal. Absent (the stdio transport) = not advertised.
    pub changes: Option<ChangeProposer>,
    /// How a config passed to `validate_config` / `preview` / `run_pipeline` is
    /// screened: the HTTP transport passes the server's caller origin, so the
    /// server's own credentials and (without `--allow-subprocess-connectors`)
    /// subprocess connectors are refused. `None` on the stdio transport, which
    /// runs as the local user.
    pub submitted: Option<crate::serve::load::BodyOrigin>,
    /// Change kinds the server requires an approved change request for
    /// (`--require-approval`); the template-lifecycle tools refuse them.
    pub approval_required: Vec<crate::serve::changes::ChangeKind>,
    /// The server a `faucet serve --mcp` request reached, with the caller's
    /// identity: `run_pipeline` / `run_template` submit through it (approval
    /// gate, server policy, default config, run queue, run record) instead of
    /// running in the request task. `None` on the stdio transport.
    pub server: Option<ChangeProposer>,
    /// Whether the process's stdout carries the JSON-RPC frames and cannot be
    /// taken away from a run: on a platform where `faucet mcp` cannot point
    /// fd 1 at stderr, a config whose sink, DLQ or topology sink is `stdout`
    /// would interleave rows with frames, so `run_pipeline` refuses it.
    pub protect_stdout: bool,
}

/// What the MCP `propose_*` tools need to file a change request (#703).
#[derive(Clone)]
pub struct ChangeProposer {
    pub state: crate::serve::state::ServerState,
    pub actor: crate::serve::rbac::AuthContext,
}

impl std::fmt::Debug for ChangeProposer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChangeProposer")
            .field("actor", &self.actor.principal)
            .finish()
    }
}

impl McpContext {
    /// A context for a **local** caller (the `faucet mcp` stdio transport), which
    /// already runs with the user's own privileges: config-executing tools are
    /// enabled, mutations follow `allow_mutations`.
    pub fn new(auth: AuthCatalog, allow_mutations: bool) -> Self {
        Self {
            auth,
            allow_mutations,
            allow_config_execution: true,
            allow_template_admin: true,
            #[cfg(feature = "templates")]
            templates: None,
            changes: None,
            submitted: None,
            approval_required: Vec::new(),
            server: None,
            protect_stdout: false,
        }
    }

    /// Refuse local runs that write to stdout (the protocol stream).
    pub fn with_protected_stdout(mut self, protect: bool) -> Self {
        self.protect_stdout = protect;
        self
    }

    /// Submit runs through this server as this caller (the HTTP transport).
    pub fn with_server(mut self, server: ChangeProposer) -> Self {
        self.server = Some(server);
        self
    }

    /// Screen caller-supplied configs as the server does (`origin`).
    pub fn with_submitted_origin(mut self, origin: crate::serve::load::BodyOrigin) -> Self {
        self.submitted = Some(origin);
        self
    }

    /// The change kinds the server gates behind approval.
    pub fn with_approval_required(mut self, kinds: Vec<crate::serve::changes::ChangeKind>) -> Self {
        self.approval_required = kinds;
        self
    }

    /// Attach a change-request proposer (#703), enabling `propose_run` /
    /// `propose_template`. The HTTP transport passes it only when the caller
    /// holds `ChangeRequest`.
    pub fn with_changes(mut self, proposer: ChangeProposer) -> Self {
        self.changes = Some(proposer);
        self
    }

    /// Set whether `validate_config` / `preview` are available. The HTTP
    /// transport passes the caller's RBAC decision here.
    pub fn with_config_execution(mut self, allow: bool) -> Self {
        self.allow_config_execution = allow;
        self
    }

    /// Set whether the template-lifecycle tools are available. The HTTP
    /// transport passes the caller's RBAC decision here.
    pub fn with_template_admin(mut self, allow: bool) -> Self {
        self.allow_template_admin = allow;
        self
    }

    /// Attach a template registry, enabling the template tools.
    #[cfg(feature = "templates")]
    pub fn with_templates(mut self, store: crate::templates::TemplateStore) -> Self {
        self.templates = Some(store);
        self
    }
}

/// Install a tracing subscriber that writes to **stderr** — stdout is reserved
/// for the JSON-RPC message stream in `faucet mcp` (stdio) mode.
pub fn install_stderr_tracing(level: &str, format: crate::cli::LogFormat) {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    // Always stderr, whatever the format: stdout carries the MCP JSON-RPC
    // stream, and two JSON streams on one pipe would corrupt the protocol.
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    match format {
        crate::cli::LogFormat::Text => {
            let _ = builder.try_init();
        }
        crate::cli::LogFormat::Json => {
            let _ = builder
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .try_init();
        }
    }
}

/// Server identity reported in `initialize`.
fn server_info() -> Value {
    json!({ "name": "faucet", "version": env!("CARGO_PKG_VERSION") })
}

/// Handle one JSON-RPC message. Returns `Some(response_json)` for a request,
/// or `None` for a notification (which gets no response). A malformed message
/// yields a JSON-RPC parse/invalid-request error envelope.
pub async fn handle_message(ctx: &McpContext, raw: &str) -> Option<String> {
    match parse_message(raw) {
        Ok(req) => dispatch(ctx, req).await.map(render),
        Err(error) => Some(render(error)),
    }
}

pub(crate) fn parse_message(raw: &str) -> Result<JsonRpcRequest, Value> {
    serde_json::from_str(raw).map_err(|e| error_no_id(PARSE_ERROR, format!("parse error: {e}")))
}

pub(crate) async fn dispatch(ctx: &McpContext, req: JsonRpcRequest) -> Option<Value> {
    // Notifications (no id) get no response, whatever the method.
    if req.is_notification() {
        return None;
    }
    let id = req.id.unwrap_or(Value::Null);

    let resp = match req.method.as_str() {
        "initialize" => success(
            id,
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": { "tools": {}, "resources": {} },
                "serverInfo": server_info(),
            }),
        ),
        "ping" => success(id, json!({})),
        "tools/list" => {
            let defs = tools::tool_defs(ctx);
            success(id, json!({ "tools": defs }))
        }
        "tools/call" => match req.params.get("name").and_then(Value::as_str) {
            Some(name) => {
                let empty = json!({});
                let args = req.params.get("arguments").unwrap_or(&empty);
                let result = tools::call_tool(ctx, name, args).await;
                success(id, result)
            }
            None => error(id, INVALID_PARAMS, "tools/call requires a 'name' parameter"),
        },
        "resources/list" => success(id, json!({ "resources": [] })),
        "resources/read" => error(
            id,
            INVALID_PARAMS,
            "no readable resources are exposed in this version",
        ),
        other => error(id, METHOD_NOT_FOUND, format!("unknown method '{other}'")),
    };
    Some(resp)
}

const MAX_STDIO_MESSAGE_BYTES: usize = 1024 * 1024;

/// Requests a stdio session handles at once; the next request waits for a slot
/// (it is never dropped).
const MAX_IN_FLIGHT: usize = 8;

/// Requests that may wait for one of the [`MAX_IN_FLIGHT`] slots. The reader
/// never stops (a `notifications/cancelled` must be seen while every slot is
/// busy), so the waiting line is bounded here instead: past it a request is
/// answered at once with a server-busy error, never silently dropped.
const MAX_QUEUED: usize = 256;

/// JSON-RPC error code for a request refused because too many are waiting.
const SERVER_BUSY: i64 = -32001;

/// How long a closed stdin waits for the requests still running before the
/// session returns.
const DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

tokio::task_local! {
    /// The cancellation token of the `tools/call` being handled: cancelled by
    /// `notifications/cancelled` for its request id, or by the process token.
    /// A tool that can stop at a safe point (`run_pipeline`) reads it.
    pub(crate) static CALL_CANCEL: tokio_util::sync::CancellationToken;
}

/// The token of the current tool call, when one is being handled.
pub(crate) fn call_cancel() -> Option<tokio_util::sync::CancellationToken> {
    CALL_CANCEL.try_with(Clone::clone).ok()
}

/// Drive an MCP session over any byte streams: read newline-delimited JSON-RPC
/// from `reader`, write each response (one JSON object per line) to `writer`.
/// Blank lines are skipped; notifications produce no output. Returns when the
/// reader hits EOF and the requests still running have answered. The `faucet
/// mcp` stdio command wraps stdin/stdout with this; tests drive it with
/// in-memory buffers. A message over 1 MiB ends the session with an
/// invalid-data error; a line that is not UTF-8 is answered with a parse error
/// and the session continues.
pub async fn serve_stdio<R, W>(ctx: &McpContext, reader: R, writer: &mut W) -> std::io::Result<()>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    serve_stdio_with(
        ctx,
        reader,
        writer,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
}

/// One line read from the client.
enum Frame {
    Line,
    Eof,
}

/// Read up to the next newline into `frame`. Cancel-safe: bytes read before a
/// cancellation stay in `frame`, and the next call carries on from there.
async fn read_frame<R>(reader: &mut R, frame: &mut Vec<u8>) -> std::io::Result<Frame>
where
    R: tokio::io::AsyncBufRead + Unpin,
{
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let max_frame = (MAX_STDIO_MESSAGE_BYTES + 2) as u64;
    let remaining = max_frame.saturating_sub(frame.len() as u64);
    let read = (&mut *reader)
        .take(remaining)
        .read_until(b'\n', frame)
        .await?;
    if read == 0 && frame.is_empty() {
        return Ok(Frame::Eof);
    }
    Ok(Frame::Line)
}

/// [`serve_stdio`] with a process cancellation token (SIGINT / SIGTERM).
///
/// Requests are handled concurrently, at most [`MAX_IN_FLIGHT`] at a time, so
/// a long `run_pipeline` does not stop a `ping` or `tools/list` from being
/// answered; every frame is written by this one task, so responses never
/// interleave (they may arrive out of order, which JSON-RPC allows: the id
/// correlates). `notifications/cancelled` cancels that request's token; the
/// process token cancels all of them. A cancelled run stops at a page boundary
/// and flushes (#1190 MCP-L7, L12).
pub async fn serve_stdio_with<R, W>(
    ctx: &McpContext,
    reader: R,
    writer: &mut W,
    process: tokio_util::sync::CancellationToken,
) -> std::io::Result<()>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    serve_stdio_inner(ctx, reader, writer, process, CANCEL_GRACE).await
}

/// How long a cancelled request gets to stop at a safe point and flush before
/// it is dropped and answered with a cancellation error.
const CANCEL_GRACE: std::time::Duration = std::time::Duration::from_secs(10);

async fn serve_stdio_inner<R, W>(
    ctx: &McpContext,
    mut reader: R,
    writer: &mut W,
    process: tokio_util::sync::CancellationToken,
    grace: std::time::Duration,
) -> std::io::Result<()>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    use futures::StreamExt;
    use futures::stream::FuturesUnordered;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use tokio::io::AsyncWriteExt;

    async fn send<W: tokio::io::AsyncWrite + Unpin>(
        writer: &mut W,
        line: &[u8],
    ) -> std::io::Result<()> {
        writer.write_all(line).await?;
        writer.write_all(b"\n").await?;
        writer.flush().await
    }

    // Request id -> (registration number, token). A reused id replaces the
    // older registration; the older request keeps its own token and leaves the
    // newer entry alone when it finishes.
    type Tokens = Arc<Mutex<HashMap<String, (u64, tokio_util::sync::CancellationToken)>>>;
    let tokens: Tokens = Arc::default();
    let mut registrations = 0u64;

    // Slots: a request takes one inside its own future, so the reader keeps
    // reading (and sees `notifications/cancelled`) while every slot is busy.
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT));
    let mut inflight = FuturesUnordered::new();
    let mut frame = Vec::new();
    let mut open = true;
    while open {
        tokio::select! {
            biased;
            Some(response) = inflight.next(), if !inflight.is_empty() => {
                let response: Option<String> = response;
                if let Some(response) = response {
                    send(writer, response.as_bytes()).await?;
                }
            }
            _ = process.cancelled() => {
                open = false;
            }
            read = read_frame(&mut reader, &mut frame) => {
                if matches!(read?, Frame::Eof) {
                    open = false;
                    continue;
                }
                let message = frame
                    .strip_suffix(b"\r\n")
                    .or_else(|| frame.strip_suffix(b"\n"))
                    .unwrap_or(&frame)
                    .to_vec();
                frame.clear();
                if message.len() > MAX_STDIO_MESSAGE_BYTES {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "MCP stdio message exceeds 1 MiB",
                    ));
                }
                // A line that is not UTF-8 is a bad request, not the end of
                // the session: answer a JSON-RPC parse error and read on.
                let Ok(line) = std::str::from_utf8(&message) else {
                    send(
                        writer,
                        br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error: invalid UTF-8"}}"#,
                    )
                    .await?;
                    continue;
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let request = match parse_message(trimmed) {
                    Ok(request) => request,
                    Err(error) => {
                        send(writer, render(error).as_bytes()).await?;
                        continue;
                    }
                };
                if request.method == "notifications/cancelled" {
                    let wanted = request.params.get("requestId").map(Value::to_string);
                    if let Some((_, token)) = wanted.and_then(|id| {
                        tokens.lock().unwrap_or_else(|e| e.into_inner()).get(&id).cloned()
                    }) {
                        token.cancel();
                    }
                    continue;
                }
                if request.id.is_some() && inflight.len() >= MAX_IN_FLIGHT + MAX_QUEUED {
                    send(
                        writer,
                        render(error(
                            request.id.clone().unwrap_or(Value::Null),
                            SERVER_BUSY,
                            "too many requests are waiting; retry when some have answered",
                        ))
                        .as_bytes(),
                    )
                    .await?;
                    continue;
                }
                let key = request.id.as_ref().map(Value::to_string);
                let token = process.child_token();
                registrations += 1;
                let number = registrations;
                if let Some(key) = &key {
                    tokens
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key.clone(), (number, token.clone()));
                }
                let tokens = Arc::clone(&tokens);
                let slots = Arc::clone(&slots);
                let id = request.id.clone();
                inflight.push(async move {
                    let stop = token.clone();
                    let response = CALL_CANCEL
                        .scope(token, async move {
                            // Wait for a slot; a request cancelled while it
                            // waits never starts.
                            let _slot = tokio::select! {
                                slot = slots.acquire() => slot.ok(),
                                () = stop.cancelled() => {
                                    return Some(render(error(
                                        id.unwrap_or(Value::Null),
                                        REQUEST_CANCELLED,
                                        "request cancelled",
                                    )));
                                }
                            };
                            let work = dispatch(ctx, request);
                            tokio::pin!(work);
                            let reply = tokio::select! {
                                reply = &mut work => reply,
                                () = stop.cancelled() => {
                                    // Stopping at a page boundary and flushing
                                    // gets `grace`; a request stuck in a
                                    // backend call is dropped after it.
                                    match tokio::time::timeout(grace, &mut work).await {
                                        Ok(reply) => reply,
                                        Err(_) => Some(error(
                                            id.unwrap_or(Value::Null),
                                            REQUEST_CANCELLED,
                                            "request cancelled",
                                        )),
                                    }
                                }
                            };
                            reply.map(render)
                        })
                        .await;
                    if let Some(key) = key {
                        let mut map = tokens.lock().unwrap_or_else(|e| e.into_inner());
                        if map.get(&key).is_some_and(|(n, _)| *n == number) {
                            map.remove(&key);
                        }
                    }
                    response
                });
            }
        }
    }
    // Stdin closed (or the process is stopping): the requests still running
    // answer before the session returns, for a bounded time.
    async fn drain<S, W>(inflight: &mut S, writer: &mut W) -> std::io::Result<()>
    where
        S: futures::Stream<Item = Option<String>> + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        while let Some(response) = inflight.next().await {
            if let Some(response) = response {
                send(writer, response.as_bytes()).await?;
            }
        }
        Ok(())
    }
    match tokio::time::timeout(DRAIN_TIMEOUT, drain(&mut inflight, writer)).await {
        Ok(result) => result,
        Err(_) => {
            for (_, token) in tokens.lock().unwrap_or_else(|e| e.into_inner()).values() {
                token.cancel();
            }
            // Each cancelled run gets `grace` to stop at a page boundary and
            // flush (a Parquet footer, an S3 multipart); its answer is sent
            // before the session returns instead of dropping it mid-write.
            match tokio::time::timeout(
                grace + std::time::Duration::from_secs(1),
                drain(&mut inflight, writer),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Ok(()),
            }
        }
    }
}

pub(crate) fn render(v: Value) -> String {
    serde_json::to_string(&v).unwrap_or_else(|_| {
        r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"failed to serialize response"}}"#.to_string()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx() -> McpContext {
        McpContext::new(
            crate::auth_catalog::build_auth_catalog(None).unwrap(),
            false,
        )
    }

    async fn call(raw: &str) -> Value {
        let s = handle_message(&ctx(), raw).await.expect("response");
        serde_json::from_str(&s).unwrap()
    }

    #[tokio::test]
    async fn initialize_reports_protocol_and_server() {
        let v = call(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#).await;
        assert_eq!(v["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(v["result"]["serverInfo"]["name"], "faucet");
        assert!(v["result"]["capabilities"]["tools"].is_object());
    }

    #[tokio::test]
    async fn ping_ok() {
        let v = call(r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#).await;
        assert!(v["result"].is_object());
    }

    #[tokio::test]
    async fn notification_gets_no_response() {
        let out = handle_message(
            &ctx(),
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        )
        .await;
        assert!(out.is_none());
    }

    #[tokio::test]
    async fn tools_list_has_readonly_and_hides_mutations() {
        let v = call(r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#).await;
        let names: Vec<String> = v["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect();
        assert!(names.contains(&"list_connectors".to_string()));
        assert!(names.contains(&"validate_config".to_string()));
        assert!(!names.contains(&"run_pipeline".to_string()));
    }

    /// #456 C4: a caller without the config-execution scope must neither see nor
    /// be able to invoke the tools that build connectors from a config they
    /// supply — that is server-side file read and outbound network reach.
    #[tokio::test]
    async fn config_executing_tools_are_hidden_and_refused_without_the_scope() {
        let ctx = McpContext::new(
            crate::auth_catalog::build_auth_catalog(None).unwrap(),
            false,
        )
        .with_config_execution(false);

        let listed = handle_message(&ctx, r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
            .await
            .unwrap();
        assert!(
            !listed.contains("validate_config") && !listed.contains("\"preview\""),
            "must not be advertised: {listed}"
        );
        // Still present: pure introspection needs no elevated scope.
        assert!(listed.contains("list_connectors"), "{listed}");

        // Naming an unadvertised tool must be refused, not executed.
        for tool in ["validate_config", "preview"] {
            let out = tools::call_tool(
                &ctx,
                tool,
                &json!({ "config": "version: 1\npipeline: {}\n" }),
            )
            .await;
            assert_eq!(out["isError"], true, "{tool} must be refused");
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("operator"), "{tool}: {text}");
        }
    }

    #[tokio::test]
    async fn tools_list_shows_mutations_when_allowed() {
        let ctx = McpContext::new(crate::auth_catalog::build_auth_catalog(None).unwrap(), true);
        let s = handle_message(&ctx, r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#)
            .await
            .unwrap();
        assert!(s.contains("run_pipeline"));
    }

    #[tokio::test]
    async fn tools_call_dispatches() {
        let v = call(
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"list_connectors","arguments":{"kind":"state"}}}"#,
        )
        .await;
        assert_eq!(v["result"]["isError"], false);
        assert!(
            v["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("state_stores")
        );
    }

    #[tokio::test]
    async fn tools_call_without_name_is_invalid_params() {
        let v = call(r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{}}"#).await;
        assert_eq!(v["error"]["code"], INVALID_PARAMS);
    }

    #[tokio::test]
    async fn unknown_method_is_method_not_found() {
        let v = call(r#"{"jsonrpc":"2.0","id":6,"method":"frobnicate"}"#).await;
        assert_eq!(v["error"]["code"], METHOD_NOT_FOUND);
    }

    #[tokio::test]
    async fn malformed_json_is_parse_error() {
        let s = handle_message(&ctx(), "not json").await.unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["error"]["code"], PARSE_ERROR);
    }

    #[tokio::test]
    async fn resources_list_is_empty() {
        let v = call(r#"{"jsonrpc":"2.0","id":7,"method":"resources/list"}"#).await;
        assert_eq!(v["result"]["resources"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn resources_read_is_invalid_params() {
        let v = call(r#"{"jsonrpc":"2.0","id":8,"method":"resources/read","params":{"uri":"x"}}"#)
            .await;
        assert_eq!(v["error"]["code"], INVALID_PARAMS);
    }

    #[test]
    fn install_stderr_tracing_is_idempotent() {
        // Just exercises the installer (try_init, so a second global subscriber
        // is a no-op rather than a panic).
        install_stderr_tracing("info", crate::cli::LogFormat::Text);
        install_stderr_tracing("debug", crate::cli::LogFormat::Json);
    }

    #[tokio::test]
    async fn serve_stdio_processes_lines_and_skips_blanks_and_notifications() {
        use std::io::Cursor;
        // A request, a blank line (skipped), a notification (no output), then a
        // second request. Expect exactly two response lines.
        let input = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n\
                     \n\
                     {\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n\
                     {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n";
        let mut output: Vec<u8> = Vec::new();
        let reader = tokio::io::BufReader::new(Cursor::new(input.as_bytes().to_vec()));
        serve_stdio(&ctx(), reader, &mut output).await.unwrap();
        let text = String::from_utf8(output).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "one response per request, none for blank/notification"
        );
        let first: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["id"], 1);
        let second: Value = serde_json::from_str(lines[1]).unwrap();
        assert!(second["result"]["tools"].is_array());
    }

    #[tokio::test]
    async fn stdio_accepts_exact_limit_with_lf_crlf_and_eof() {
        let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let padding = " ".repeat(MAX_STDIO_MESSAGE_BYTES - ping.len());
        let input = format!("{ping}{padding}\n{ping}{padding}\r\n{ping}{padding}");
        let mut output = Vec::new();

        serve_stdio(&ctx(), input.as_bytes(), &mut output)
            .await
            .unwrap();

        let lines: Vec<_> = std::str::from_utf8(&output).unwrap().lines().collect();
        assert_eq!(lines.len(), 3);
        for line in lines {
            let result: Value = serde_json::from_str(line).unwrap();
            assert_eq!(result["id"], 1);
            assert_eq!(result["result"], json!({}));
        }
    }

    #[tokio::test]
    async fn stdio_refuses_an_oversized_message_before_dispatch() {
        let ping = r#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
        let padding = " ".repeat(MAX_STDIO_MESSAGE_BYTES + 1 - ping.len());
        let input = format!("{ping}{padding}\r\n{ping}\n");
        let mut output = Vec::new();

        let error = serve_stdio(&ctx(), input.as_bytes(), &mut output)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "MCP stdio message exceeds 1 MiB");
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn a_non_utf8_line_is_answered_with_a_parse_error_and_the_session_goes_on() {
        let mut input = b"\xff\xfe not utf8\n".to_vec();
        input.extend_from_slice(br#"{"jsonrpc":"2.0","id":7,"method":"ping"}"#);
        input.push(b'\n');
        let mut output = Vec::new();
        serve_stdio(&ctx(), input.as_slice(), &mut output)
            .await
            .unwrap();
        let lines: Vec<Value> = std::str::from_utf8(&output)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["error"]["code"], -32700);
        assert_eq!(lines[1]["id"], 7);
    }

    #[tokio::test]
    async fn a_cancelled_process_ends_a_session_that_is_waiting_for_input() {
        use tokio::io::AsyncWriteExt;
        let (client, server) = tokio::io::duplex(4096);
        let (read, _write) = tokio::io::split(server);
        let process = tokio_util::sync::CancellationToken::new();
        let stop = process.clone();
        let mut output = Vec::new();
        let ctx = ctx();
        let session = serve_stdio_with(&ctx, tokio::io::BufReader::new(read), &mut output, process);
        let mut client = client;
        client
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")
            .await
            .unwrap();
        let driver = async {
            tokio::task::yield_now().await;
            stop.cancel();
        };
        let (result, ()) = tokio::join!(session, driver);
        result.unwrap();
        // stdin never closed: the session ended because the process token fired.
        assert!(
            String::from_utf8(output).unwrap().lines().count() <= 1,
            "at most the ping answered"
        );
    }

    #[tokio::test]
    async fn requests_over_the_in_flight_limit_wait_and_all_answer() {
        let mut input = String::new();
        for id in 0..(MAX_IN_FLIGHT * 3) {
            input.push_str(&format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"ping\"}}\n"
            ));
        }
        // A cancellation for a request that is not running, and one with no
        // requestId, are ignored.
        input.push_str("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":999}}\n");
        input.push_str(
            "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{}}\n",
        );
        let mut output = Vec::new();
        serve_stdio(&ctx(), input.as_bytes(), &mut output)
            .await
            .unwrap();
        let mut ids: Vec<i64> = std::str::from_utf8(&output)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["id"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..(MAX_IN_FLIGHT * 3) as i64).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_tool_call_sees_its_own_cancellation_token() {
        assert!(call_cancel().is_none(), "no token outside a call");
        let token = tokio_util::sync::CancellationToken::new();
        let seen = CALL_CANCEL
            .scope(token.clone(), async { call_cancel().unwrap() })
            .await;
        token.cancel();
        assert!(seen.is_cancelled());
    }

    #[tokio::test]
    async fn cancelling_a_request_stops_its_run_and_the_other_requests_keep_answering() {
        cancel_round_trip(std::time::Duration::from_millis(300)).await;
    }

    /// With no grace the run is dropped at once and the request is answered
    /// with a cancellation error (or its result, if it had already stopped).
    #[tokio::test]
    async fn a_cancelled_request_that_does_not_stop_in_its_grace_is_answered_anyway() {
        cancel_round_trip(std::time::Duration::ZERO).await;
    }

    /// With every slot held by a stuck run, the reader still sees
    /// `notifications/cancelled`: the cancelled run answers, its slot frees and
    /// the request that was waiting (a ping) is answered (E-C-3).
    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // the test gives the runs real time to take their slots
    async fn a_cancel_is_read_while_every_slot_is_busy() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let (client, server) = tokio::io::duplex(1 << 20);
        let (read, mut write) = tokio::io::split(server);
        let (mut client_read, mut client_write) = tokio::io::split(client);
        let ctx = McpContext::new(crate::auth_catalog::build_auth_catalog(None).unwrap(), true);
        let session = serve_stdio_inner(
            &ctx,
            tokio::io::BufReader::new(read),
            &mut write,
            tokio_util::sync::CancellationToken::new(),
            std::time::Duration::ZERO,
        );
        let client_side = async {
            for id in 1..=MAX_IN_FLIGHT {
                let config = format!(
                    "version: 1\nname: slow{id}\npipeline:\n  source: {{ type: rest, config: {{ base_url: 'http://{addr}', path: /x, records_path: '$.items[*]' }} }}\n  sink: {{ type: jsonl, config: {{ path: {} }} }}\n",
                    dir.path().join(format!("out{id}.jsonl")).display()
                );
                let call = json!({
                    "jsonrpc": "2.0", "id": id, "method": "tools/call",
                    "params": { "name": "run_pipeline", "arguments": { "config": config } }
                });
                client_write
                    .write_all(format!("{call}\n").as_bytes())
                    .await
                    .unwrap();
            }
            // The ping waits for a slot; none is free.
            client_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"ping\"}\n")
                .await
                .unwrap();
            // Give the runs time to take their slots, then cancel one.
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            client_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":3}}\n")
                .await
                .unwrap();
            let mut ids = Vec::new();
            let mut seen = Vec::new();
            let mut buf = vec![0u8; 8192];
            while ids.len() < 2 {
                let n = client_read.read(&mut buf).await.unwrap();
                seen.extend_from_slice(&buf[..n]);
                while let Some(end) = seen.iter().position(|b| *b == b'\n') {
                    let line: Vec<u8> = seen.drain(..=end).collect();
                    let v: Value = serde_json::from_slice(&line).unwrap();
                    ids.push(v["id"].as_i64().unwrap());
                }
            }
            assert_eq!(
                ids,
                vec![3, 99],
                "the cancelled run answers, then the waiting ping"
            );
            drop(client_write);
            drop(client_read);
        };
        let (_, ()) = tokio::time::timeout(std::time::Duration::from_secs(90), async {
            tokio::join!(session, client_side)
        })
        .await
        .expect("the saturated session drained");
        hold.abort();
    }

    async fn cancel_round_trip(grace: std::time::Duration) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // A backend that accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let config = format!(
            "version: 1\nname: slow\npipeline:\n  source: {{ type: rest, config: {{ base_url: 'http://{addr}', path: /x, records_path: '$.items[*]' }} }}\n  sink: {{ type: jsonl, config: {{ path: {} }} }}\n",
            dir.path().join("out.jsonl").display()
        );
        let call = json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": { "name": "run_pipeline", "arguments": { "config": config } }
        });
        let (client, server) = tokio::io::duplex(1 << 16);
        let (read, mut write) = tokio::io::split(server);
        let (mut client_read, mut client_write) = tokio::io::split(client);
        let ctx = McpContext::new(crate::auth_catalog::build_auth_catalog(None).unwrap(), true);
        let process = tokio_util::sync::CancellationToken::new();
        let session = serve_stdio_inner(
            &ctx,
            tokio::io::BufReader::new(read),
            &mut write,
            process,
            grace,
        );
        let client_side = async {
            client_write
                .write_all(format!("{call}\n").as_bytes())
                .await
                .unwrap();
            // A ping is answered while the run is stuck on its backend.
            client_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"ping\"}\n")
                .await
                .unwrap();
            let mut seen = Vec::new();
            let mut buf = vec![0u8; 4096];
            while !seen.ends_with(b"\n") {
                let n = client_read.read(&mut buf).await.unwrap();
                seen.extend_from_slice(&buf[..n]);
            }
            let first: Value = serde_json::from_slice(&seen).unwrap();
            assert_eq!(first["id"], 6, "ping answers before the stuck run: {first}");
            client_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":5}}\n")
                .await
                .unwrap();
            let mut rest = Vec::new();
            loop {
                let n = client_read.read(&mut buf).await.unwrap();
                rest.extend_from_slice(&buf[..n]);
                if rest.ends_with(b"\n") {
                    break;
                }
            }
            let second: Value = serde_json::from_slice(&rest).unwrap();
            assert_eq!(second["id"], 5, "{second}");
            // Both halves must go for the server side to see end of input.
            drop(client_write);
            drop(client_read);
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            tokio::join!(session, client_side)
        })
        .await
        .expect("the cancelled run stopped");
        result.unwrap();
        hold.abort();
    }
}
