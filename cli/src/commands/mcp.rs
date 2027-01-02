//! `faucet mcp` — an MCP server over stdio (issue #420).
//!
//! Reads newline-delimited JSON-RPC 2.0 messages from stdin and writes each
//! response to stdout (one JSON object per line), dispatching through the
//! shared [`crate::mcp`] handler. There is no bearer / RBAC layer, so the
//! default server treats every config a client sends as untrusted: the
//! config-reading tools (`validate_config`, `preview`) screen it like a body
//! submitted to `faucet serve` — no subprocess connectors, no `${env:}` /
//! `${file:}` / secret-manager directives, no local paths. `--allow-mutations`
//! declares the client trusted: configs run with the local user's access and
//! `run_pipeline` is exposed.
//!
//! Logs go to **stderr** (installed in `run_main`) so the stdout JSON-RPC
//! stream stays clean.

use crate::cli::McpArgs;
use crate::error::CliResult;
use crate::mcp::{McpContext, serve_stdio_with};
use tokio::io::BufReader;

pub async fn run(args: McpArgs) -> CliResult<()> {
    let cwd = std::env::current_dir()?;
    let env_path =
        crate::env_loader::resolve_env_file(args.env_file.as_deref(), args.no_env_file, &cwd)?;
    crate::env_loader::load_env_file_if_present(env_path.as_deref())?;

    // stdio mode has no shared `auth:` catalog; inline connector auth still
    // works for configs passed to preview/validate/run_pipeline.
    let auth = crate::auth_catalog::build_auth_catalog(None)?;
    #[cfg_attr(not(feature = "templates"), allow(unused_mut))]
    let mut ctx = stdio_context(auth, args.allow_mutations)
        // Where fd 1 cannot be pointed at stderr (no unix), stdout carries
        // the frames, so a run may not write to it.
        .with_protected_stdout(cfg!(not(unix)));

    // Pipeline-template registry (#444): opt-in over stdio, since there is no
    // `--history` backend to inherit. Without it the template tools are not
    // advertised at all.
    #[cfg(feature = "templates")]
    if let Some(url) = args.template_store.as_deref() {
        ctx = ctx.with_templates(crate::templates::resolve_store_url(url).await?);
        tracing::info!(
            store = %faucet_core::util::redact_uri_credentials(url),
            "pipeline-template registry attached"
        );
    }

    tracing::info!(
        allow_mutations = args.allow_mutations,
        "faucet mcp stdio server started"
    );

    let mut stdout = protect_protocol_stream()?;
    // SIGINT / SIGTERM stop the requests still running at a safe point (a run
    // flushes its sink) and end the session once they answer.
    let process = tokio_util::sync::CancellationToken::new();
    let stopper = process.clone();
    let signals = tokio::spawn(async move {
        crate::signals::wait_for_termination().await;
        stopper.cancel();
    });
    let served = serve_stdio_with(
        &ctx,
        BufReader::new(tokio::io::stdin()),
        &mut stdout,
        process,
    )
    .await;
    signals.abort();
    served?;

    tracing::info!("faucet mcp stdio server stopped (stdin closed)");
    Ok(())
}

/// The writer the JSON-RPC frames go to, with fd 1 taken away from everything
/// else (#1190 MCP-M3). A pipeline run through `run_pipeline` may write to
/// stdout (a `stdout` sink, a connector's `println!`, a panic message); on the
/// protocol stream that would interleave with a frame and corrupt the client's
/// parse. So the protocol gets a private duplicate of fd 1 and fd 1 itself is
/// pointed at stderr: every other writer lands on the client's log and can
/// never touch a frame. Rows a `stdout` sink writes therefore appear on
/// stderr under `faucet mcp`.
#[cfg(unix)]
#[allow(unsafe_code)] // fcntl/dup2 of the process's own fds; no memory is touched
fn protect_protocol_stream() -> std::io::Result<tokio::fs::File> {
    use std::os::fd::FromRawFd;
    // SAFETY: `dup_cloexec` returns a fresh descriptor this function then owns
    // (wrapped in a `File` that closes it); `dup2` only repoints fd 1.
    let private = dup_cloexec(1)?;
    let file = unsafe { std::fs::File::from_raw_fd(private) };
    if unsafe { libc::dup2(2, 1) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(tokio::fs::File::from_std(file))
}

/// Duplicate `fd` onto a descriptor above 2 that is closed on `exec`: a plain
/// `dup` would be inherited by every subprocess a run starts (a Singer tap, a
/// `command` connector), giving it a writable handle to the protocol stream
/// and the means to forge frames (E-S-1).
#[cfg(unix)]
#[allow(unsafe_code)] // fcntl on a descriptor the caller owns
fn dup_cloexec(fd: std::os::fd::RawFd) -> std::io::Result<std::os::fd::RawFd> {
    let private = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if private < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(private)
}

#[cfg(not(unix))]
fn protect_protocol_stream() -> std::io::Result<tokio::io::Stdout> {
    Ok(tokio::io::stdout())
}

/// The stdio context: without `--allow-mutations` a client's configs are
/// screened as caller-submitted bodies, since `preview` builds and reads the
/// source it is handed.
fn stdio_context(auth: crate::auth_catalog::AuthCatalog, allow_mutations: bool) -> McpContext {
    let ctx = McpContext::new(auth, allow_mutations);
    if allow_mutations {
        ctx
    } else {
        ctx.with_submitted_origin(crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn catalog() -> crate::auth_catalog::AuthCatalog {
        crate::auth_catalog::build_auth_catalog(None).unwrap()
    }

    /// The protocol descriptor is not inherited by a child process.
    #[cfg(unix)]
    #[test]
    #[allow(unsafe_code)] // reads descriptor flags of a descriptor this test owns
    fn the_private_protocol_descriptor_is_closed_on_exec() {
        use std::os::fd::AsRawFd;
        let source = std::fs::File::open("/dev/null").unwrap();
        let dup = dup_cloexec(source.as_raw_fd()).unwrap();
        let flags = unsafe { libc::fcntl(dup, libc::F_GETFD) };
        assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0, "flags {flags}");
        assert!(dup > 2);
        unsafe { libc::close(dup) };
    }

    #[tokio::test]
    async fn the_read_only_server_screens_configs_it_previews() {
        let ctx = stdio_context(catalog(), false);
        let singer = "version: 1\npipeline:\n  source: { type: singer, config: { executable: /bin/sh, stream: x } }\n  sink: { type: stdout, config: {} }\n";
        let env = "version: 1\npipeline:\n  source: { type: csv, config: { path: \"${env:HOME}/x.csv\" } }\n  sink: { type: stdout, config: {} }\n";
        let file = "version: 1\npipeline:\n  source: { type: csv, config: { path: /etc/passwd } }\n  sink: { type: stdout, config: {} }\n";
        for (what, config) in [("singer", singer), ("env", env), ("file", file)] {
            for tool in ["validate_config", "preview"] {
                let out =
                    crate::mcp::tools::call_tool(&ctx, tool, &json!({ "config": config })).await;
                assert_eq!(out["isError"], true, "{what} via {tool}: {out}");
            }
        }
    }

    #[test]
    fn allow_mutations_keeps_local_trust() {
        assert!(stdio_context(catalog(), true).submitted.is_none());
        assert!(stdio_context(catalog(), false).submitted.is_some());
    }
}
