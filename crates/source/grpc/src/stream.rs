//! gRPC stream executor using dynamic protobuf messages.

use crate::config::{GrpcAuth, GrpcStreamConfig, MetadataEntry, RpcKind};
use async_trait::async_trait;
use base64::Engine as _;
use faucet_core::CallExt as _;
use faucet_core::{AuthSpec, Credential, FaucetError, SharedAuthProvider, StreamPage};
use futures_core::Stream;
use prost::Message;
use prost::bytes::Bytes;
use prost_reflect::{
    DescriptorPool, DynamicMessage, MessageDescriptor, ReflectMessage as _, SerializeOptions,
};
use serde_json::Value;
use std::pin::Pin;
use std::time::Duration;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::transport::Channel;

/// A configured gRPC source that uses protobuf reflection to call
/// any gRPC method and return JSON records.
pub struct GrpcStream {
    config: GrpcStreamConfig,
    pool: DescriptorPool,
    /// Optional shared auth provider. When set, takes precedence over inline
    /// auth in `config.auth`. Injected via [`GrpcStream::with_auth_provider`].
    auth_provider: Option<SharedAuthProvider>,
    /// Backend-call context (#880): connects, calls, every streamed message
    /// and every reconnect backoff run through it.
    calls: faucet_core::CallSlot,
    /// The run's cancel token, taken by the next server-streaming read so a
    /// cancel flushes the buffered tail (R94).
    cancel: std::sync::Mutex<Option<faucet_core::CancellationToken>>,
    /// Unary channels kept per endpoint, only when the config declares the RPC
    /// `idempotent` (API-CONN-L7). Empty (and never filled) otherwise.
    channels: std::sync::Mutex<std::collections::HashMap<String, Channel>>,
}

/// Most endpoints one source keeps a cached channel for; a fan-out that
/// resolves more distinct endpoints drops the cache rather than growing it.
const MAX_CACHED_CHANNELS: usize = 16;

impl GrpcStream {
    /// Create a new gRPC stream. Loads the `FileDescriptorSet` from disk.
    pub fn new(config: GrpcStreamConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let descriptor_bytes = std::fs::read(&config.descriptor_set_path).map_err(|e| {
            FaucetError::Config(format!(
                "failed to read descriptor set at {}: {e}",
                config.descriptor_set_path.display()
            ))
        })?;

        let pool = DescriptorPool::decode(Bytes::from(descriptor_bytes))
            .map_err(|e| FaucetError::Config(format!("failed to parse FileDescriptorSet: {e}")))?;

        // A method whose cardinality disagrees with `rpc_kind` would silently
        // read one message (unary mode on a stream) or fail late; refuse it
        // while the config loads. A name with a matrix token is checked when
        // it is resolved (R513); context tokens are `{name}`.
        if !config.service_name.contains('{') && !config.method_name.contains('{') {
            check_rpc_kind(
                &pool,
                config.rpc_kind,
                &config.service_name,
                &config.method_name,
            )?;
        }

        Ok(Self {
            config,
            pool,
            auth_provider: None,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
            cancel: std::sync::Mutex::new(None),
            channels: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Attach a shared [`AuthProvider`](faucet_core::AuthProvider). When set,
    /// the provider supplies the credential for every request (taking
    /// precedence over inline auth), so several sources can share one token
    /// with single-flight refresh. Used by the CLI to resolve `auth: { ref }`,
    /// and by library callers who construct one provider and inject it into
    /// many sources.
    pub fn with_auth_provider(mut self, provider: SharedAuthProvider) -> Self {
        self.auth_provider = Some(provider);
        self
    }

    /// Fetch all records by calling the configured gRPC method.
    pub async fn fetch_all(&self) -> Result<Vec<Value>, FaucetError> {
        self.fetch_resolved(
            &self.config.endpoint,
            &self.config.service_name,
            &self.config.method_name,
            &self.config.request,
        )
        .await
    }

    /// Internal fetch with resolved (context-substituted) parameters.
    async fn fetch_resolved(
        &self,
        endpoint: &str,
        service_name: &str,
        method_name: &str,
        request: &Value,
    ) -> Result<Vec<Value>, FaucetError> {
        let (output_desc, request_bytes) = self.prepare_call(service_name, method_name, request)?;
        let path = parse_method_path(service_name, method_name)?;

        match self.config.rpc_kind {
            RpcKind::Unary => {
                self.calls
                    .call_once(
                        "call",
                        self.unary_call(endpoint, path, output_desc, request_bytes),
                    )
                    .await
            }
            RpcKind::ServerStreaming => {
                let mut pages = self.server_stream_resolved(
                    endpoint.to_string(),
                    path,
                    output_desc,
                    request_bytes,
                    usize::MAX,
                    faucet_core::CancellationToken::new(),
                );
                let mut all = Vec::new();
                while let Some(page) = std::future::poll_fn(|cx| pages.as_mut().poll_next(cx)).await
                {
                    all.extend(page?.records);
                }
                Ok(all)
            }
        }
    }

    /// One unary call. A shared provider's credential rejected with
    /// `UNAUTHENTICATED` is invalidated and the call retried once.
    async fn unary_call(
        &self,
        endpoint: &str,
        path: tonic::codegen::http::uri::PathAndQuery,
        output_desc: MessageDescriptor,
        request_bytes: Vec<u8>,
    ) -> Result<Vec<Value>, FaucetError> {
        let mut reauthed = false;
        // A reused channel that fails `Unavailable` is redialled and the call
        // resent once; only ever with the declared `idempotent` opt-in.
        let mut redialed = false;
        loop {
            let (channel, reused) = self.unary_channel(endpoint).await?;
            let mut grpc_client = self.configure_client(tonic::client::Grpc::new(channel));
            if let Err(e) = grpc_client.ready().await {
                if reused && !redialed {
                    redialed = true;
                    self.evict_channel(endpoint);
                    continue;
                }
                return Err(FaucetError::Source(format!("gRPC channel not ready: {e}")));
            }

            let (request, sent) = self.build_grpc_request(request_bytes.clone()).await?;
            let call = grpc_client.unary(
                request,
                path.clone(),
                DynamicCodec::new(output_desc.clone()),
            );
            let response: tonic::Response<DynamicMessage> =
                match with_timeout(self.config.timeout, call).await {
                    Some(Ok(r)) => r,
                    Some(Err(status)) => {
                        if reused && !redialed && status.code() == tonic::Code::Unavailable {
                            redialed = true;
                            self.evict_channel(endpoint);
                            continue;
                        }
                        if !reauthed && self.reauth(&status, sent.as_ref()).await? {
                            reauthed = true;
                            continue;
                        }
                        return Err(FaucetError::Source(format!(
                            "gRPC unary call failed: {status}"
                        )));
                    }
                    None => {
                        return Err(FaucetError::Source(format!(
                            "gRPC unary call timed out after {}s",
                            secs(self.config.timeout)
                        )));
                    }
                };

            let records =
                serialize_and_extract(&response.into_inner(), self.config.records_path.as_deref())?;
            tracing::info!(records = records.len(), "gRPC unary fetch complete");
            return Ok(records);
        }
    }

    /// Invalidate the shared provider's credential when the server rejected it
    /// with `UNAUTHENTICATED`. Returns whether the caller should retry.
    async fn reauth(
        &self,
        status: &tonic::Status,
        sent: Option<&Credential>,
    ) -> Result<bool, FaucetError> {
        match (&self.auth_provider, sent) {
            (Some(provider), Some(cred)) if status.code() == tonic::Code::Unauthenticated => {
                provider.invalidate(cred).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Connect, authenticate and start one server-streaming call.
    async fn open_server_stream(
        &self,
        endpoint: &str,
        path: tonic::codegen::http::uri::PathAndQuery,
        output_desc: MessageDescriptor,
        request_bytes: Vec<u8>,
    ) -> Result<(tonic::Streaming<DynamicMessage>, Option<Credential>), Box<Failure>> {
        let channel = self
            .connect_channel(endpoint)
            .await
            .map_err(|e| Box::new(Failure::from_connect(e)))?;
        let mut grpc_client = self.configure_client(tonic::client::Grpc::new(channel));
        grpc_client
            .ready()
            .await
            .map_err(|e| Box::new(Failure::not_ready(e)))?;
        let (request, sent) = self
            .build_grpc_request(request_bytes)
            .await
            .map_err(|e| Box::new(Failure::Fatal(e)))?;
        let call = grpc_client.server_streaming(request, path, DynamicCodec::new(output_desc));
        match with_timeout(self.config.timeout, call).await {
            Some(Ok(response)) => Ok((response.into_inner(), sent)),
            Some(Err(status)) => Err(Box::new(Failure::from_status(
                "gRPC server-streaming start failed",
                status,
                sent,
            ))),
            None => Err(Box::new(Failure::Retry(FaucetError::Source(format!(
                "gRPC server-streaming start timed out after {}s",
                secs(self.config.timeout)
            ))))),
        }
    }

    /// Drive a server-streaming RPC, yielding a page each time `page_chunk`
    /// records accumulate. Transient failures reconnect with backoff; others
    /// end the stream with an error.
    fn server_stream_resolved<'a>(
        &'a self,
        endpoint: String,
        path: tonic::codegen::http::uri::PathAndQuery,
        output_desc: MessageDescriptor,
        request_bytes: Vec<u8>,
        page_chunk: usize,
        cancel: faucet_core::CancellationToken,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let max_messages = self.config.max_messages.unwrap_or(usize::MAX);
        let records_path = self.config.records_path.as_deref();
        Box::pin(async_stream::try_stream! {
            let mut buffer: Vec<Value> = Vec::new();
            let mut emitted: usize = 0;
            let mut attempt: u32 = 0;
            let mut reauthed = false;
            // When the oldest buffered record arrived (R517): the flush timer
            // measures its age, not the silence since the last message.
            let mut buffered_at: Option<std::time::Instant> = None;
            let calls = self.calls.get();
            // Once `set_cancel` took the token the run's own token is not in
            // the call context, so every await below is raced against it (R94).
            let auth_calls = calls.clone().with_roundtrip_metering(false).without_timeout();
            let reads = calls.clone().with_roundtrip_metering(false);
            loop {
                let failure = 'attempt: {
                    let Some(opened) = cancellable(
                        &cancel,
                        calls.call_once("open", async {
                            Ok(self
                                .open_server_stream(
                                    &endpoint,
                                    path.clone(),
                                    output_desc.clone(),
                                    request_bytes.clone(),
                                )
                                .await)
                        }),
                    )
                    .await
                    else {
                        tracing::info!("gRPC server-streaming: run cancelled before the stream opened");
                        return;
                    };
                    let (mut streaming, sent) = match opened {
                        Ok(Ok(opened)) => opened,
                        Ok(Err(failure)) => break 'attempt *failure,
                        Err(spent) => break 'attempt Failure::Fatal(spent),
                    };
                    let skip = if self.config.reconnect_replay_from_start { emitted } else { 0 };
                    let mut position: usize = 0;
                    let mut last_message = std::time::Instant::now();
                    loop {
                        if emitted >= max_messages {
                            if !buffer.is_empty() {
                                yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                            }
                            tracing::info!(messages = emitted, "gRPC server-streaming complete (max_messages reached)");
                            return;
                        }
                        let idle_left = self
                            .config
                            .idle_timeout
                            .map(|t| t.saturating_sub(last_message.elapsed()));
                        let wait = next_wait(idle_left, buffered_at.map(|t| t.elapsed()));
                        let (limit, flush_wait) = match wait {
                            Wait::Idle(left) => (left, false),
                            Wait::Flush(d) => (Some(d), true),
                        };
                        let Some(timed) = cancellable(
                            &cancel,
                            with_timeout(limit, streaming.message().within_ctx(&reads, "read")),
                        )
                        .await
                        else {
                            tracing::info!(
                                messages = emitted,
                                "gRPC server-streaming: run cancelled, flushing buffered messages"
                            );
                            if !buffer.is_empty() {
                                yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                            }
                            return;
                        };
                        let Some(next) = timed else {
                            if !flush_wait {
                                break 'attempt Failure::Idle(FaucetError::Source(format!(
                                    "gRPC server-streaming received no message for {}s",
                                    secs(self.config.idle_timeout)
                                )));
                            }
                            yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                            buffered_at = None;
                            continue;
                        };
                        let next = match next {
                            Ok(next) => next,
                            Err(spent) => break 'attempt Failure::Fatal(spent),
                        };
                        match next {
                            Ok(Some(msg)) => {
                                last_message = std::time::Instant::now();
                                position += 1;
                                if position <= skip {
                                    continue;
                                }
                                match serialize_and_extract(&msg, records_path) {
                                    Ok(records) => buffer.extend(records),
                                    Err(e) => break 'attempt Failure::Fatal(e),
                                }
                                emitted += 1;
                                attempt = 0;
                                reauthed = false;
                                if buffered_at.is_none() && !buffer.is_empty() {
                                    buffered_at = Some(std::time::Instant::now());
                                }
                                while buffer.len() >= page_chunk {
                                    let page: Vec<Value> = buffer.drain(..page_chunk).collect();
                                    yield StreamPage { records: page, bookmark: Some(received(emitted)) };
                                }
                                // A partial drain keeps the burst's first
                                // arrival time: the remainder is no older than
                                // that, so it flushes no later than five
                                // seconds after it.
                                if buffer.is_empty() {
                                    buffered_at = None;
                                } else if buffered_at.is_some_and(|t| t.elapsed() >= BUFFER_FLUSH_AFTER) {
                                    yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                                    buffered_at = None;
                                }
                            }
                            Ok(None) => {
                                if position < skip {
                                    // The replay ended before reaching what was
                                    // already delivered: it does not match the
                                    // earlier stream, so messages may have been
                                    // missed. Retrying would loop.
                                    break 'attempt Failure::Fatal(FaucetError::Source(format!(
                                        "gRPC reconnect replay ended after {position} message(s), \
                                         before the {skip} already delivered; the server's replay \
                                         does not match the earlier stream, so messages may have \
                                         been missed"
                                    )));
                                }
                                if !buffer.is_empty() {
                                    yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                                }
                                tracing::info!(messages = emitted, "gRPC server-streaming complete");
                                return;
                            }
                            Err(status) => {
                                break 'attempt Failure::from_status("gRPC server-streaming recv failed", status, sent);
                            }
                        }
                    }
                };
                // Every kind of failure delivers the records already decoded
                // before it ends the stream (R514): they were read intact, and
                // the error that follows says why the feed stopped.
                if !buffer.is_empty() {
                    yield StreamPage { records: std::mem::take(&mut buffer), bookmark: Some(received(emitted)) };
                }
                buffered_at = None;
                match failure {
                    Failure::Idle(error) => {
                        if self.config.terminate_on_error {
                            Err(error)?;
                            return;
                        }
                        tracing::info!(
                            error = %error,
                            "gRPC server-streaming idle; reconnecting (not counted against \
                             reconnect_max_attempts)"
                        );
                        match cancellable(&cancel, calls.wait(self.config.reconnect_initial_backoff)).await {
                            Some(waited) => waited?,
                            None => return,
                        }
                    }
                    Failure::Unauthenticated { error, sent } => {
                        if !reauthed
                            && let (Some(provider), Some(cred)) = (&self.auth_provider, sent)
                        {
                            // Bounded by the run's deadline and cancel, with
                            // no per-attempt timeout (R512, R94).
                            let invalidated = cancellable(
                                &cancel,
                                auth_calls.call_once("auth", async {
                                    provider.invalidate(&cred).await.map(|_| ())
                                }),
                            )
                            .await;
                            match invalidated {
                                Some(done) => done?,
                                None => return,
                            }
                            reauthed = true;
                            continue;
                        }
                        Err(error)?;
                        return;
                    }
                    Failure::Fatal(error) => {
                        Err(error)?;
                        return;
                    }
                    Failure::Retry(error) => {
                        if self.config.terminate_on_error {
                            Err(error)?;
                            return;
                        }
                        if let Some(max_attempts) = self.config.reconnect_max_attempts
                            && attempt >= max_attempts
                        {
                            Err(FaucetError::Source(format!(
                                "gRPC server-streaming exceeded reconnect_max_attempts={max_attempts}: {error}"
                            )))?;
                            return;
                        }
                        let backoff = reconnect_delay(
                            self.config.reconnect_initial_backoff,
                            self.config.reconnect_max_backoff,
                            attempt,
                        );
                        attempt += 1;
                        tracing::warn!(
                            attempt,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %error,
                            "gRPC server-streaming transient error, reconnecting"
                        );
                        match cancellable(&cancel, calls.wait(backoff)).await {
                            Some(waited) => waited?,
                            None => return,
                        }
                    }
                }
            }
        })
    }

    /// Look up the method's output descriptor and encode the request message.
    fn prepare_call(
        &self,
        service_name: &str,
        method_name: &str,
        request: &Value,
    ) -> Result<(MessageDescriptor, Vec<u8>), FaucetError> {
        let service = self.pool.get_service_by_name(service_name).ok_or_else(|| {
            FaucetError::Config(format!(
                "service '{service_name}' not found in descriptor set",
            ))
        })?;

        let method = service
            .methods()
            .find(|m| m.name() == method_name)
            .ok_or_else(|| {
                FaucetError::Config(format!(
                    "method '{method_name}' not found in service '{service_name}'",
                ))
            })?;

        check_method_kind(&method, self.config.rpc_kind)?;
        let input_desc = method.input();
        let request_msg = DynamicMessage::deserialize(input_desc, request)
            .map_err(|e| FaucetError::Config(format!("failed to build request message: {e}")))?;
        let request_bytes = request_msg.encode_to_vec();

        Ok((method.output(), request_bytes))
    }

    /// The TLS client config: system + bundled roots, an optional extra CA,
    /// and an optional verification host name.
    async fn client_tls_config(&self) -> Result<tonic::transport::ClientTlsConfig, FaucetError> {
        let mut tls = tonic::transport::ClientTlsConfig::new().with_enabled_roots();
        if let Some(path) = &self.config.ca_cert {
            let pem = tokio::fs::read(path).await.map_err(|e| {
                FaucetError::Config(format!("cannot read ca_cert '{}': {e}", path.display()))
            })?;
            tls = tls.ca_certificate(tonic::transport::Certificate::from_pem(pem));
        }
        if let Some(name) = &self.config.domain_name {
            tls = tls.domain_name(name.clone());
        }
        Ok(tls)
    }

    /// The channel for one unary call and whether it was reused from the cache.
    /// Without `idempotent` every call dials its own (today's behaviour).
    async fn unary_channel(&self, endpoint: &str) -> Result<(Channel, bool), FaucetError> {
        if !self.config.idempotent {
            return Ok((self.connect_channel(endpoint).await?, false));
        }
        if let Some(channel) = self.channels.lock().unwrap().get(endpoint) {
            return Ok((channel.clone(), true));
        }
        let channel = self.connect_channel(endpoint).await?;
        let mut cache = self.channels.lock().unwrap();
        if cache.len() >= MAX_CACHED_CHANNELS {
            cache.clear();
        }
        cache.insert(endpoint.to_string(), channel.clone());
        Ok((channel, false))
    }

    /// Forget the cached channel of `endpoint` (it failed; the next call dials).
    fn evict_channel(&self, endpoint: &str) {
        self.channels.lock().unwrap().remove(endpoint);
    }

    /// Connect a tonic `Channel`, honouring the configured TLS mode.
    async fn connect_channel(&self, endpoint: &str) -> Result<Channel, FaucetError> {
        let use_tls = self
            .config
            .tls
            .unwrap_or_else(|| endpoint.starts_with("https"));

        let mut channel_endpoint = Channel::from_shared(endpoint.to_string())
            .map_err(|e| FaucetError::Url(format!("invalid gRPC endpoint: {e}")))?;
        if let Some(limit) = self.config.connect_timeout {
            channel_endpoint = channel_endpoint.connect_timeout(limit);
        }

        let channel = if use_tls {
            channel_endpoint
                .tls_config(self.client_tls_config().await?)
                .map_err(|e| FaucetError::Config(format!("TLS config failed: {e}")))?
                .connect()
                .await
                .map_err(|e| FaucetError::Source(format!("gRPC connect failed: {e}")))?
        } else {
            channel_endpoint
                .connect()
                .await
                .map_err(|e| FaucetError::Source(format!("gRPC connect failed: {e}")))?
        };

        Ok(channel)
    }

    /// Apply the configured inbound/outbound message-size limits to a tonic
    /// client. `None` leaves tonic's built-in defaults (4 MiB decode) in place.
    fn configure_client(
        &self,
        mut client: tonic::client::Grpc<Channel>,
    ) -> tonic::client::Grpc<Channel> {
        if let Some(n) = self.config.max_decoding_message_size {
            client = client.max_decoding_message_size(n);
        }
        if let Some(n) = self.config.max_encoding_message_size {
            client = client.max_encoding_message_size(n);
        }
        client
    }

    /// Wrap raw request bytes in a `tonic::Request` and attach auth metadata.
    ///
    /// Resolves the effective auth by consulting the shared provider first
    /// (if one was injected), then falling back to the inline config. An
    /// unresolved `AuthSpec::Reference` without a provider yields
    /// [`FaucetError::Auth`].
    async fn build_grpc_request(
        &self,
        request_bytes: Vec<u8>,
    ) -> Result<(tonic::Request<Vec<u8>>, Option<Credential>), FaucetError> {
        let mut sent = None;
        let effective = if let Some(provider) = &self.auth_provider {
            let cred = provider.credential().await?;
            sent = Some(cred.clone());
            credential_to_auth(cred)
        } else {
            match &self.config.auth {
                AuthSpec::Inline(a) => a.clone(),
                AuthSpec::Reference(r) => {
                    return Err(FaucetError::Auth(format!(
                        "auth references provider '{}' but no provider was supplied; \
                         set one via the CLI `auth:` catalog or `with_auth_provider`",
                        r.name
                    )));
                }
            }
        };

        let mut request = tonic::Request::new(request_bytes);
        apply_grpc_auth(&effective, &mut request)?;
        Ok((request, sent))
    }
}

#[async_trait]
impl faucet_core::Source for GrpcStream {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        if context.is_empty() {
            return GrpcStream::fetch_all(self).await;
        }

        let endpoint = faucet_core::util::substitute_context(&self.config.endpoint, context);
        let service_name =
            faucet_core::util::substitute_context(&self.config.service_name, context);
        let method_name = faucet_core::util::substitute_context(&self.config.method_name, context);

        let request = {
            let s = serde_json::to_string(&self.config.request)
                .map_err(|e| FaucetError::Config(format!("failed to serialize request: {e}")))?;
            let s = faucet_core::util::substitute_context_json(&s, context);
            serde_json::from_str(&s).map_err(|e| {
                FaucetError::Config(format!("failed to parse substituted request: {e}"))
            })?
        };

        self.fetch_resolved(&endpoint, &service_name, &method_name, &request)
            .await
    }

    /// Stream records page-by-page.
    ///
    /// For [`RpcKind::Unary`] this falls back to the default trait impl
    /// (buffer the full response, then chunk in memory) — see the README's
    /// "Streaming and batching" section for the rationale.
    ///
    /// For [`RpcKind::ServerStreaming`] this opens the gRPC stream and
    /// flushes a page each time the buffer hits `config.batch_size`
    /// (`batch_size = 0` drains the entire stream before yielding). The
    /// trait-level `batch_size` argument is ignored in favour of the config
    /// field so a pipeline-supplied hint cannot silently override an explicit
    /// config value. Transient stream errors reconnect with exponential
    /// backoff up to `reconnect_max_attempts`, unless `terminate_on_error =
    /// true` in which case the run terminates. Server-streaming pages carry
    /// the flush-only bookmark `{"received": n}` (messages received so far)
    /// so the pipeline flushes the sink after each page; this source has no
    /// native cursor/offset, so resumption is driven by user-supplied request
    /// fields (e.g. an event id), never by that bookmark.
    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        match self.config.rpc_kind {
            RpcKind::Unary => {
                // Default impl: buffer via fetch_with_context_incremental and
                // chunk in memory.
                self.default_stream_pages(context, batch_size)
            }
            RpcKind::ServerStreaming => self.server_streaming_pages(context),
        }
    }

    /// The bookmark only marks a flush point; a live feed has no position to
    /// resume from, so a stored one is ignored.
    async fn apply_start_bookmark(&self, _bookmark: Value) -> Result<(), FaucetError> {
        Ok(())
    }

    fn connector_name(&self) -> &'static str {
        "grpc"
    }

    fn set_call_context(&self, ctx: faucet_core::io::CallContext) {
        self.calls.install(ctx);
    }

    /// A server-streaming read drains on cancel: it stops at the cancel,
    /// delivers the records it has decoded and ends, so the pipeline writes
    /// them before the run stops (R94). A unary call has no live buffer, so it
    /// keeps the pipeline's own cancel handling.
    fn set_cancel(&self, cancel: faucet_core::CancellationToken) -> bool {
        if self.config.rpc_kind != RpcKind::ServerStreaming {
            return false;
        }
        *self
            .cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cancel);
        true
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(GrpcStreamConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}/{}/{}",
            faucet_core::redact_uri_credentials_identity(&self.config.endpoint),
            self.config.service_name,
            self.config.method_name
        )
    }
}

/// The flush-only bookmark a server-streaming page carries.
fn received(n: usize) -> Value {
    serde_json::json!({ "received": n })
}

impl GrpcStream {
    /// Replica of the default `stream_pages` impl, kept private so the
    /// override above can delegate to it for unary RPCs without exposing
    /// trait internals.
    fn default_stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        use faucet_core::Source;
        Box::pin(async_stream::try_stream! {
            let (records, bookmark) = Source::fetch_with_context_incremental(self, context).await?;
            let total = records.len();
            let chunk = if batch_size == 0 { usize::MAX } else { batch_size };

            if total == 0 {
                if bookmark.is_some() {
                    yield StreamPage { records: Vec::new(), bookmark };
                }
                return;
            }

            let mut iter = records.into_iter();
            let mut consumed = 0usize;
            loop {
                let batch: Vec<Value> = iter.by_ref().take(chunk).collect();
                if batch.is_empty() {
                    break;
                }
                consumed += batch.len();
                let page_bookmark = if consumed >= total { bookmark.clone() } else { None };
                yield StreamPage { records: batch, bookmark: page_bookmark };
            }
        })
    }

    /// Server-streaming page stream: resolves the call once, then drives it
    /// through [`Self::server_stream_resolved`] with `config.batch_size` pages.
    fn server_streaming_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let page_chunk = if self.config.batch_size == 0 {
            usize::MAX
        } else {
            self.config.batch_size
        };
        match self.resolve_call(context) {
            Ok((endpoint, path, output_desc, request_bytes)) => {
                // Taken so a later read never inherits this run's token.
                let cancel = self
                    .cancel
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                    .unwrap_or_default();
                self.server_stream_resolved(
                    endpoint,
                    path,
                    output_desc,
                    request_bytes,
                    page_chunk,
                    cancel,
                )
            }
            Err(e) => Box::pin(async_stream::stream! { yield Err(e); }),
        }
    }

    /// Substitute the matrix context into the endpoint, service, method and
    /// request, and encode the request message.
    fn resolve_call(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<
        (
            String,
            tonic::codegen::http::uri::PathAndQuery,
            MessageDescriptor,
            Vec<u8>,
        ),
        FaucetError,
    > {
        let sub = |s: &str| {
            if context.is_empty() {
                s.to_string()
            } else {
                faucet_core::util::substitute_context(s, context)
            }
        };
        let endpoint = sub(&self.config.endpoint);
        let service_name = sub(&self.config.service_name);
        let method_name = sub(&self.config.method_name);
        let request: Value = if context.is_empty() {
            self.config.request.clone()
        } else {
            let s = serde_json::to_string(&self.config.request)
                .map_err(|e| FaucetError::Config(format!("failed to serialize request: {e}")))?;
            let s = faucet_core::util::substitute_context_json(&s, context);
            serde_json::from_str(&s).map_err(|e| {
                FaucetError::Config(format!("failed to parse substituted request: {e}"))
            })?
        };
        let (output_desc, request_bytes) =
            self.prepare_call(&service_name, &method_name, &request)?;
        let path = parse_method_path(&service_name, &method_name)?;
        Ok((endpoint, path, output_desc, request_bytes))
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

/// Map a [`Credential`] from a shared provider onto the gRPC [`GrpcAuth`]
/// representation so the existing metadata-application path can be reused.
///
/// This mapping is infallible: gRPC's `Metadata` variant can carry any
/// header-style credential, so every [`Credential`] variant has a clear home.
fn credential_to_auth(cred: Credential) -> GrpcAuth {
    match cred {
        Credential::Bearer(token) => GrpcAuth::Bearer { token },
        Credential::Token(token) => GrpcAuth::Metadata {
            entries: vec![MetadataEntry {
                key: "authorization".into(),
                value: token,
            }],
        },
        Credential::Header { name, value } => GrpcAuth::Metadata {
            entries: vec![MetadataEntry { key: name, value }],
        },
        Credential::Basic { username, password } => GrpcAuth::Metadata {
            entries: vec![MetadataEntry {
                key: "authorization".into(),
                value: format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD
                        .encode(format!("{username}:{password}"))
                ),
            }],
        },
    }
}

/// Apply a resolved [`GrpcAuth`] to a tonic request's metadata.
fn apply_grpc_auth(
    auth: &GrpcAuth,
    request: &mut tonic::Request<Vec<u8>>,
) -> Result<(), FaucetError> {
    match auth {
        GrpcAuth::None => {}
        GrpcAuth::Bearer { token } => {
            let mut val: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
                format!("Bearer {token}")
                    .parse()
                    .map_err(|e| FaucetError::Auth(format!("invalid bearer token: {e}")))?;
            // A credential: redacted from Debug and never indexed by HPACK.
            val.set_sensitive(true);
            request.metadata_mut().insert("authorization", val);
        }
        GrpcAuth::Metadata { entries } => {
            for entry in entries {
                if entry.key.to_ascii_lowercase().ends_with("-bin") {
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(entry.value.trim())
                        .or_else(|_| {
                            base64::engine::general_purpose::STANDARD_NO_PAD
                                .decode(entry.value.trim())
                        })
                        .map_err(|e| {
                            FaucetError::Auth(format!(
                                "metadata key {:?} is binary, so its value must be base64: {e}",
                                entry.key
                            ))
                        })?;
                    let key = tonic::metadata::BinaryMetadataKey::from_bytes(entry.key.as_bytes())
                        .map_err(|e| FaucetError::Auth(format!("invalid metadata key: {e}")))?;
                    let mut val = tonic::metadata::BinaryMetadataValue::from_bytes(&bytes);
                    val.set_sensitive(true);
                    request.metadata_mut().append_bin(key, val);
                    continue;
                }
                let mut val: tonic::metadata::MetadataValue<tonic::metadata::Ascii> = entry
                    .value
                    .parse()
                    .map_err(|e| FaucetError::Auth(format!("invalid metadata value: {e}")))?;
                val.set_sensitive(true);
                let key: tonic::metadata::MetadataKey<tonic::metadata::Ascii> =
                    entry
                        .key
                        .parse()
                        .map_err(|e| FaucetError::Auth(format!("invalid metadata key: {e}")))?;
                request.metadata_mut().append(key, val);
            }
        }
    }
    Ok(())
}

fn parse_method_path(
    service_name: &str,
    method_name: &str,
) -> Result<tonic::codegen::http::uri::PathAndQuery, FaucetError> {
    let full_method = format!("/{service_name}/{method_name}");
    tonic::codegen::http::uri::PathAndQuery::from_maybe_shared(full_method)
        .map_err(|e| FaucetError::Url(format!("invalid method path: {e}")))
}

fn serialize_and_extract(
    msg: &DynamicMessage,
    records_path: Option<&str>,
) -> Result<Vec<Value>, FaucetError> {
    let serialize_opts = SerializeOptions::new().stringify_64_bit_integers(false);
    let json_value = msg
        .serialize_with_options(serde_json::value::Serializer, &serialize_opts)
        .map_err(|e| {
            FaucetError::Transform(format!("failed to serialize gRPC response to JSON: {e}"))
        })?;
    let mut json_value = json_value;
    non_finite_to_null(&mut json_value, &msg.descriptor());
    faucet_core::util::extract_records_owned(json_value, records_path)
}

/// The JSON spellings of a non-finite `float` / `double`.
fn is_non_finite_text(s: &str) -> bool {
    matches!(s, "NaN" | "Infinity" | "-Infinity")
}

/// Turn a non-finite `float` / `double` into a counted `null` (R516).
/// Protobuf's JSON mapping spells them as the strings `"NaN"`, `"Infinity"`
/// and `"-Infinity"`; because the descriptor says the field is a float, a
/// string there can only be that rendering, while a real string field that
/// holds the text `NaN` is left alone. Walks singular, repeated and map
/// fields and nested messages. Fields inside a `google.protobuf.Any` are not
/// descriptor-walked and keep the string form.
fn non_finite_to_null(value: &mut Value, desc: &MessageDescriptor) {
    let Value::Object(map) = value else { return };
    for field in desc.fields() {
        if let Some(v) = map.get_mut(field.json_name()) {
            scrub_field(v, &field);
        }
    }
}

fn scrub_field(v: &mut Value, field: &prost_reflect::FieldDescriptor) {
    use prost_reflect::Kind;
    if field.is_map() {
        if let (Value::Object(entries), Kind::Message(entry)) = (v, field.kind()) {
            let kind = entry.map_entry_value_field().kind();
            for value in entries.values_mut() {
                scrub_value(value, &kind);
            }
        }
    } else if field.is_list() {
        if let Value::Array(items) = v {
            let kind = field.kind();
            for item in items {
                scrub_value(item, &kind);
            }
        }
    } else {
        scrub_value(v, &field.kind());
    }
}

fn scrub_value(v: &mut Value, kind: &prost_reflect::Kind) {
    use prost_reflect::Kind;
    let null_if_non_finite = |v: &mut Value| {
        if matches!(v, Value::String(s) if is_non_finite_text(s)) {
            *v = Value::Null;
            faucet_core::fidelity::record_non_finite();
        }
    };
    match kind {
        Kind::Float | Kind::Double => null_if_non_finite(v),
        Kind::Message(m) => match m.full_name() {
            "google.protobuf.FloatValue" | "google.protobuf.DoubleValue" => null_if_non_finite(v),
            "google.protobuf.Any" => {}
            _ => non_finite_to_null(v, m),
        },
        _ => {}
    }
}

/// Reconnect delay after `attempt` consecutive transient failures: the
/// configured `reconnect_initial_backoff` doubled toward the configured
/// `reconnect_max_backoff`, then jittered through core's shared helper.
///
/// `attempt` is the count of *consecutive* prior failures (reset whenever a
/// stream made progress), so the exponential is derived rather than carried in a
/// mutable variable — one less piece of state to keep in step with the counter.
/// The jitter matters because every replica of a pipeline pointed at one gRPC
/// endpoint reconnects off the same server-side fault: without it they all redial
/// in the same instant and keep the endpoint down (#654 M13). Pure.
fn reconnect_delay(base: Duration, cap: Duration, attempt: u32) -> Duration {
    let exp = base.saturating_mul(2u32.saturating_pow(attempt)).min(cap);
    faucet_core::retry::apply_jitter(exp)
}

/// Why a server-streaming attempt ended without finishing the stream.
enum Failure {
    /// Worth reconnecting: a dropped connection or a status the server uses
    /// for temporary conditions.
    Retry(FaucetError),
    /// No message within `idle_timeout`: a quiet feed is not a failure, so the
    /// reconnect is not counted against `reconnect_max_attempts`.
    Idle(FaucetError),
    /// The shared provider's credential was rejected; `sent` is the
    /// credential to invalidate before one retry.
    Unauthenticated {
        error: FaucetError,
        sent: Option<Credential>,
    },
    /// Retrying cannot help: bad config, auth, decode or request errors.
    Fatal(FaucetError),
}

impl Failure {
    /// Unreachable from a real server: tonic reports a dropped connection from the call instead.
    fn not_ready(error: impl std::fmt::Display) -> Self {
        Failure::Retry(FaucetError::Source(format!(
            "gRPC channel not ready: {error}"
        )))
    }

    fn from_connect(error: FaucetError) -> Self {
        match error {
            FaucetError::Source(_) => Failure::Retry(error),
            other => Failure::Fatal(other),
        }
    }

    fn from_status(context: &str, status: tonic::Status, sent: Option<Credential>) -> Self {
        let error = FaucetError::Source(format!("{context}: {status}"));
        match status.code() {
            tonic::Code::Unauthenticated => Failure::Unauthenticated { error, sent },
            code if is_transient(code) => Failure::Retry(error),
            _ => Failure::Fatal(error),
        }
    }
}

/// Status codes a reconnect can cure. Transport failures mid-stream surface as
/// `UNKNOWN` or `INTERNAL`; decode errors are `DATA_LOSS` and oversized
/// messages `OUT_OF_RANGE`, both fatal.
fn is_transient(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::ResourceExhausted
            | tonic::Code::Aborted
            | tonic::Code::Unknown
            | tonic::Code::Internal
    )
}

/// How long a buffered record may wait for its page to fill before it is
/// sent on its own.
const BUFFER_FLUSH_AFTER: Duration = Duration::from_secs(5);

/// What the next read waits for.
#[derive(Debug, PartialEq)]
enum Wait {
    /// The rest of `idle_timeout` (`None` = no idle limit): expiry is an idle
    /// failure.
    Idle(Option<Duration>),
    /// The time left until the oldest buffered record has waited
    /// [`BUFFER_FLUSH_AFTER`]: expiry flushes the partial page.
    Flush(Duration),
}

/// How long to wait for the next message. While records are buffered the
/// flush timer is the AGE of the oldest one, so a steady trickle cannot keep a
/// partial page back; an idle limit that comes first still wins (R517).
fn next_wait(idle_left: Option<Duration>, buffered_age: Option<Duration>) -> Wait {
    match buffered_age {
        Some(age) => {
            let flush = BUFFER_FLUSH_AFTER.saturating_sub(age);
            match idle_left {
                Some(left) if left <= flush => Wait::Idle(Some(left)),
                _ => Wait::Flush(flush),
            }
        }
        None => Wait::Idle(idle_left),
    }
}

/// Run `fut` unless `cancel` fires first (`None` = cancelled).
async fn cancellable<F: std::future::Future>(
    cancel: &faucet_core::CancellationToken,
    fut: F,
) -> Option<F::Output> {
    tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        out = fut => Some(out),
    }
}

/// Refuse a method whose cardinality disagrees with `rpc_kind`, or that
/// streams from the client (never supported).
fn check_method_kind(
    method: &prost_reflect::MethodDescriptor,
    rpc_kind: RpcKind,
) -> Result<(), FaucetError> {
    let name = format!("{}/{}", method.parent_service().full_name(), method.name());
    if method.is_client_streaming() {
        return Err(FaucetError::Config(format!(
            "grpc: method '{name}' streams from the client; client-streaming and bidirectional \
             methods are not supported"
        )));
    }
    match (method.is_server_streaming(), rpc_kind) {
        (true, RpcKind::Unary) => Err(FaucetError::Config(format!(
            "grpc: method '{name}' is server-streaming; set rpc_kind: server_streaming (unary \
             mode would read only its first message)"
        ))),
        (false, RpcKind::ServerStreaming) => Err(FaucetError::Config(format!(
            "grpc: method '{name}' is unary; set rpc_kind: unary"
        ))),
        _ => Ok(()),
    }
}

/// [`check_method_kind`] by name; a service or method the descriptor set does
/// not hold is reported where the call is prepared.
fn check_rpc_kind(
    pool: &DescriptorPool,
    rpc_kind: RpcKind,
    service_name: &str,
    method_name: &str,
) -> Result<(), FaucetError> {
    let Some(service) = pool.get_service_by_name(service_name) else {
        return Ok(());
    };
    let Some(method) = service.methods().find(|m| m.name() == method_name) else {
        return Ok(());
    };
    check_method_kind(&method, rpc_kind)
}

async fn with_timeout<F: std::future::Future>(
    limit: Option<Duration>,
    fut: F,
) -> Option<F::Output> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, fut).await.ok(),
        None => Some(fut.await),
    }
}

fn secs(limit: Option<Duration>) -> u64 {
    limit.map_or(0, |d| d.as_secs())
}

// ── Dynamic Codec ───────────────────────────────────────────────────────────

/// A tonic codec that encodes raw bytes and decodes into `DynamicMessage`.
struct DynamicCodec {
    output_desc: prost_reflect::MessageDescriptor,
}

impl DynamicCodec {
    fn new(output_desc: prost_reflect::MessageDescriptor) -> Self {
        Self { output_desc }
    }
}

impl Codec for DynamicCodec {
    type Encode = Vec<u8>;
    type Decode = DynamicMessage;
    type Encoder = RawEncoder;
    type Decoder = DynamicDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        DynamicDecoder {
            desc: self.output_desc.clone(),
        }
    }
}

struct RawEncoder;

impl Encoder for RawEncoder {
    type Item = Vec<u8>;
    type Error = tonic::Status;

    fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        use prost::bytes::BufMut;
        buf.put_slice(&item);
        Ok(())
    }
}

struct DynamicDecoder {
    desc: prost_reflect::MessageDescriptor,
}

impl Decoder for DynamicDecoder {
    type Item = DynamicMessage;
    type Error = tonic::Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        use prost::bytes::Buf;
        // tonic calls `decode` once per complete frame; a zero-length frame is
        // a valid all-default message and must yield `Some`, or tonic never
        // leaves the body state and every later frame is dropped.
        let bytes = buf.copy_to_bytes(buf.remaining());
        let msg = DynamicMessage::decode(self.desc.clone(), bytes)
            .map_err(|e| tonic::Status::data_loss(format!("protobuf decode error: {e}")))?;
        Ok(Some(msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_metadata_values_are_marked_sensitive() {
        let mut request = tonic::Request::new(Vec::new());
        apply_grpc_auth(&GrpcAuth::Bearer { token: "t".into() }, &mut request).unwrap();
        assert!(
            request
                .metadata()
                .get("authorization")
                .unwrap()
                .is_sensitive()
        );
        let auth = GrpcAuth::Metadata {
            entries: vec![
                crate::config::MetadataEntry {
                    key: "x-key".into(),
                    value: "v".into(),
                },
                crate::config::MetadataEntry {
                    key: "y-bin".into(),
                    value: "AQ".into(),
                },
            ],
        };
        let mut request = tonic::Request::new(Vec::new());
        apply_grpc_auth(&auth, &mut request).unwrap();
        assert!(request.metadata().get("x-key").unwrap().is_sensitive());
        assert!(request.metadata().get_bin("y-bin").unwrap().is_sensitive());
    }

    #[test]
    fn binary_metadata_must_be_base64() {
        let auth = GrpcAuth::Metadata {
            entries: vec![crate::config::MetadataEntry {
                key: "trace-bin".into(),
                value: "not base64!".into(),
            }],
        };
        let mut request = tonic::Request::new(Vec::new());
        let err = apply_grpc_auth(&auth, &mut request)
            .unwrap_err()
            .to_string();
        assert!(err.contains("base64"), "{err}");
        let unpadded = GrpcAuth::Metadata {
            entries: vec![crate::config::MetadataEntry {
                key: "trace-bin".into(),
                value: "AQ".into(),
            }],
        };
        apply_grpc_auth(&unpadded, &mut request).unwrap();
        assert_eq!(
            request
                .metadata()
                .get_bin("trace-bin")
                .unwrap()
                .to_bytes()
                .unwrap(),
            vec![1u8]
        );
    }
    use faucet_core::{AuthProvider, AuthReference, AuthSpec, Credential, FaucetError};
    use std::sync::Arc;

    /// The value-fidelity corpus (#885): each record carried as a
    /// `google.protobuf.Struct` response decodes back unchanged. A Struct holds
    /// every number as a double — an integer reads back as the equal double
    /// (`1.0`, inside a list or object too), and the integers past 2^53 are
    /// lost — which is that type's limitation, not the converter's.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let desc = DescriptorPool::global()
            .get_message_by_name("google.protobuf.Struct")
            .expect("well-known Struct");
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let msg = DynamicMessage::deserialize(desc.clone(), record.clone()).unwrap();
            landed.extend(serialize_and_extract(&msg, None).unwrap());
        }
        fidelity::assert_round_trip(
            &sent,
            &landed,
            fidelity::Tolerance::exact()
                .float_epsilon(0.0)
                .skipping("i64_max")
                .skipping("i64_min")
                .skipping("beyond_f64_exact")
                .skipping("array")
                .skipping("object"),
        );
    }

    // ── Backoff ───────────────────────────────────────────────────────────────

    /// Assert a jittered delay sits in core's documented `[0.5, 1.5)` band
    /// around `expected` and never collapses to zero (a zero delay busy-spins
    /// the reconnect loop — the hazard `reconnect_initial_backoff` validation
    /// already guards at config load).
    fn assert_jittered_around(actual: Duration, expected: Duration) {
        let lo = expected.mul_f64(0.5);
        let hi = expected.mul_f64(1.5);
        assert!(
            actual >= lo && actual < hi,
            "delay {actual:?} outside jitter band [{lo:?}, {hi:?}) for {expected:?}"
        );
        assert!(!actual.is_zero(), "jittered delay collapsed to zero");
    }

    #[test]
    fn reconnect_delay_doubles_up_to_the_configured_cap() {
        let base = Duration::from_secs(1);
        let cap = Duration::from_secs(30);
        assert_jittered_around(reconnect_delay(base, cap, 0), Duration::from_secs(1));
        assert_jittered_around(reconnect_delay(base, cap, 1), Duration::from_secs(2));
        assert_jittered_around(reconnect_delay(base, cap, 2), Duration::from_secs(4));
        assert_jittered_around(reconnect_delay(base, cap, 3), Duration::from_secs(8));
        assert_jittered_around(reconnect_delay(base, cap, 4), Duration::from_secs(16));
        // The *configured* cap wins — not core's own 60s ceiling — and holds
        // even once `2^attempt` saturates.
        assert_jittered_around(reconnect_delay(base, cap, 5), cap);
        assert_jittered_around(reconnect_delay(base, cap, 40), cap);
        assert_jittered_around(reconnect_delay(base, cap, u32::MAX), cap);
    }

    #[test]
    fn reconnect_delay_is_decorrelated_across_calls() {
        // Replicas reconnecting off one server-side fault must not redial in
        // lockstep (#654 M13): identical inputs must not give identical delays.
        let base = Duration::from_secs(1);
        let cap = Duration::from_secs(30);
        let delays: Vec<Duration> = (0..32).map(|_| reconnect_delay(base, cap, 2)).collect();
        assert!(
            delays.iter().any(|d| *d != delays[0]),
            "every delay identical — jitter is not being applied: {delays:?}"
        );
    }

    // ── credential_to_auth mapping ────────────────────────────────────────────

    #[test]
    fn credential_bearer_maps_to_grpc_bearer() {
        let auth = credential_to_auth(Credential::Bearer("tok".into()));
        assert!(matches!(auth, GrpcAuth::Bearer { token } if token == "tok"));
    }

    #[test]
    fn credential_token_maps_to_metadata_authorization() {
        let auth = credential_to_auth(Credential::Token("Custom xyz".into()));
        match auth {
            GrpcAuth::Metadata { entries } => {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].key, "authorization");
                assert_eq!(entries[0].value, "Custom xyz");
            }
            other => panic!("expected Metadata, got {other:?}"),
        }
    }

    #[test]
    fn credential_header_maps_to_metadata_with_given_name() {
        let auth = credential_to_auth(Credential::Header {
            name: "x-api-key".into(),
            value: "secret".into(),
        });
        match auth {
            GrpcAuth::Metadata { entries } => {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].key, "x-api-key");
                assert_eq!(entries[0].value, "secret");
            }
            other => panic!("expected Metadata, got {other:?}"),
        }
    }

    #[test]
    fn credential_basic_maps_to_base64_authorization_metadata() {
        let auth = credential_to_auth(Credential::Basic {
            username: "alice".into(),
            password: "p@ss".into(),
        });
        match auth {
            GrpcAuth::Metadata { entries } => {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].key, "authorization");
                let expected = format!(
                    "Basic {}",
                    base64::engine::general_purpose::STANDARD.encode("alice:p@ss")
                );
                assert_eq!(entries[0].value, expected);
            }
            other => panic!("expected Metadata, got {other:?}"),
        }
    }

    // ── Helpers for tests that need a live GrpcStream ─────────────────────────

    /// Build a minimal valid `GrpcStream` from an in-memory `FileDescriptorSet`
    /// so we can test `build_grpc_request` without a real proto file on disk.
    fn make_dummy_stream() -> GrpcStream {
        use prost::Message;
        let fds_set = prost_types::FileDescriptorSet {
            file: vec![prost_types::FileDescriptorProto {
                name: Some("dummy.proto".into()),
                syntax: Some("proto3".into()),
                ..Default::default()
            }],
        };
        let bytes = fds_set.encode_to_vec();
        let tmp = tempfile::NamedTempFile::new().expect("tempfile");
        std::fs::write(tmp.path(), &bytes).expect("write descriptor");
        let config = GrpcStreamConfig::new(
            "http://localhost:50051",
            "dummy.Svc",
            "Call",
            tmp.path().to_str().unwrap(),
        );
        // `tmp` is dropped here but the bytes were already decoded by `new()`.
        GrpcStream::new(config).expect("new from in-memory descriptor")
    }

    #[test]
    fn rejects_zero_reconnect_initial_backoff() {
        use prost::Message;
        // A valid descriptor on disk, so the only thing that can fail `new` is
        // the backoff validation (not a missing-file read).
        let fds_set = prost_types::FileDescriptorSet {
            file: vec![prost_types::FileDescriptorProto {
                name: Some("dummy.proto".into()),
                syntax: Some("proto3".into()),
                ..Default::default()
            }],
        };
        let tmp = tempfile::NamedTempFile::new().expect("tempfile");
        std::fs::write(tmp.path(), fds_set.encode_to_vec()).expect("write descriptor");
        let mut config = GrpcStreamConfig::new(
            "http://localhost:50051",
            "dummy.Svc",
            "Call",
            tmp.path().to_str().unwrap(),
        );
        config.reconnect_initial_backoff = std::time::Duration::ZERO;
        let Err(err) = GrpcStream::new(config) else {
            panic!("a zero reconnect_initial_backoff must be rejected (it busy-spins)");
        };
        assert!(matches!(err, FaucetError::Config(_)), "{err:?}");
        assert!(
            err.to_string().contains("reconnect_initial_backoff"),
            "{err}"
        );
    }

    // ── Unresolved Reference error path ───────────────────────────────────────

    #[tokio::test]
    async fn unresolved_auth_reference_errors_at_request_time() {
        let mut stream = make_dummy_stream();
        stream.config.auth = AuthSpec::Reference(AuthReference {
            name: "missing-provider".into(),
        });
        let err = stream.build_grpc_request(vec![]).await.unwrap_err();
        assert!(
            matches!(err, FaucetError::Auth(_)),
            "expected Auth error, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("missing-provider"),
            "error message should name the provider: {msg}"
        );
    }

    // ── Injected provider takes precedence ────────────────────────────────────

    #[derive(Debug)]
    struct FixedBearer(&'static str);

    #[async_trait::async_trait]
    impl AuthProvider for FixedBearer {
        async fn credential(&self) -> Result<Credential, FaucetError> {
            Ok(Credential::Bearer(self.0.to_string()))
        }
        fn provider_name(&self) -> &'static str {
            "fixed-bearer"
        }
    }

    #[tokio::test]
    async fn injected_provider_overrides_inline_none() {
        let provider: SharedAuthProvider = Arc::new(FixedBearer("MYTOKEN"));
        let stream = make_dummy_stream().with_auth_provider(provider);
        // config.auth is Inline(None) but the provider should inject Bearer.
        let (req, sent) = stream
            .build_grpc_request(vec![])
            .await
            .expect("build request");
        assert_eq!(sent, Some(Credential::Bearer("MYTOKEN".into())));
        let auth_header = req
            .metadata()
            .get("authorization")
            .expect("authorization metadata must be present")
            .to_str()
            .expect("ascii");
        assert_eq!(auth_header, "Bearer MYTOKEN");
    }

    #[test]
    fn dataset_uri_combines_endpoint_service_method() {
        use faucet_core::Source;
        let stream = make_dummy_stream();
        assert_eq!(
            stream.dataset_uri(),
            "http://localhost:50051/dummy.Svc/Call"
        );
    }

    #[test]
    fn the_wait_is_cut_to_the_flush_interval_only_while_records_are_buffered() {
        let d = Duration::from_secs;
        assert_eq!(next_wait(Some(d(300)), None), Wait::Idle(Some(d(300))));
        assert_eq!(
            next_wait(Some(d(300)), Some(Duration::ZERO)),
            Wait::Flush(BUFFER_FLUSH_AFTER)
        );
        assert_eq!(
            next_wait(Some(d(1)), Some(Duration::ZERO)),
            Wait::Idle(Some(d(1)))
        );
        assert_eq!(
            next_wait(None, Some(Duration::ZERO)),
            Wait::Flush(BUFFER_FLUSH_AFTER)
        );
        assert_eq!(next_wait(None, None), Wait::Idle(None));
    }

    #[test]
    fn next_wait_uses_the_age_of_the_oldest_record() {
        let d = Duration::from_secs;
        // Three seconds old: two seconds left, however recently a message came.
        assert_eq!(next_wait(None, Some(d(3))), Wait::Flush(d(2)));
        // Already older than the interval: flush now, no busy wait.
        assert_eq!(next_wait(None, Some(d(9))), Wait::Flush(Duration::ZERO));
        // An idle limit that coincides with the flush time reads as idle.
        assert_eq!(next_wait(Some(d(2)), Some(d(3))), Wait::Idle(Some(d(2))));
    }

    #[test]
    fn failures_are_classified_by_status_code() {
        assert!(matches!(
            Failure::from_status("x", tonic::Status::unavailable("down"), None),
            Failure::Retry(_)
        ));
        assert!(matches!(
            Failure::from_status("x", tonic::Status::internal("rst"), None),
            Failure::Retry(_)
        ));
        assert!(matches!(
            Failure::from_status("x", tonic::Status::permission_denied("no"), None),
            Failure::Fatal(_)
        ));
        assert!(matches!(
            Failure::from_status("x", tonic::Status::data_loss("decode"), None),
            Failure::Fatal(_)
        ));
        assert!(matches!(
            Failure::from_status(
                "x",
                tonic::Status::unauthenticated("revoked"),
                Some(Credential::Bearer("t".into()))
            ),
            Failure::Unauthenticated { sent: Some(_), .. }
        ));
        assert!(matches!(
            Failure::from_connect(FaucetError::Source("refused".into())),
            Failure::Retry(_)
        ));
        assert!(matches!(
            Failure::from_connect(FaucetError::Url("bad".into())),
            Failure::Fatal(_)
        ));
        match Failure::not_ready("buffer closed") {
            Failure::Retry(FaucetError::Source(m)) => {
                assert_eq!(m, "gRPC channel not ready: buffer closed")
            }
            _ => panic!("not ready must retry"),
        }
        assert_eq!(secs(None), 0);
        assert_eq!(secs(Some(Duration::from_secs(7))), 7);
    }

    #[tokio::test]
    async fn an_unresolvable_streaming_call_yields_one_error() {
        use faucet_core::Source;
        let mut stream = make_dummy_stream();
        stream.config.rpc_kind = RpcKind::ServerStreaming;
        let ctx = std::collections::HashMap::new();
        let mut pages = stream.stream_pages(&ctx, 10);
        let first = std::future::poll_fn(|cx| pages.as_mut().poll_next(cx)).await;
        let err = first
            .expect("one item")
            .expect_err("service is not in the descriptor");
        assert!(err.to_string().contains("dummy.Svc"), "{err}");
        assert!(
            std::future::poll_fn(|cx| pages.as_mut().poll_next(cx))
                .await
                .is_none()
        );
    }
}
