//! How a failed `PutRecords` request is classified (#1168 R78).
//!
//! `PutRecords` is not idempotent, so after a failure the only question that matters
//! is whether the service may have applied the request. Three answers:
//!
//! - [`PutClass::Refused`]: the service answered definitively that it did not
//!   write (access denied, no such stream, validation). Never resent.
//! - [`PutClass::NotApplied`]: the service declined without acting (throttling,
//!   an expired-credential or clock-skew rejection) or the request provably
//!   never left (the connection could not be established). Resent.
//! - [`PutClass::Unknown`]: the request may have been applied (a timeout, a
//!   reset or EOF after the body was written, any 5xx, an unreadable
//!   response). **Never resent**: a resend duplicates what the service already
//!   holds, and the sink cannot tell.
//!
//! The AWS SDK's own retry layer is off for this sink
//! (`faucet_common_kinesis::build_client_for_sink`), so this is the only place
//! a request is ever resent.

use aws_smithy_runtime_api::client::dns::ResolveDnsError;
use std::error::Error as StdError;
use std::io::ErrorKind;

/// What to do with the entries of a failed request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutClass {
    /// The service refused definitively; do not resend.
    Refused,
    /// The request did not take effect; resend it.
    NotApplied,
    /// The request may have taken effect; do not resend.
    Unknown,
}

/// The shape of the SDK error, reduced to what classification needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// The service answered with an error.
    Service,
    /// The request could not be sent. `connect_phase` is true only when the
    /// error chain proves the connection was never established.
    Dispatch { connect_phase: bool },
    /// The SDK timed the request out.
    Timeout,
    /// The response could not be read or parsed.
    Response,
    /// The request could not be built: nothing was sent.
    Construction,
    /// Any error shape this code does not know. Treated as unknown.
    Unrecognised,
}

/// Codes the service answers with before acting, because it is shedding load.
const THROTTLING_CODES: &[&str] = &[
    "ProvisionedThroughputExceededException",
    "LimitExceededException",
    "KMSThrottlingException",
    "ThrottlingException",
];

/// Codes of a rejection made before the request was processed: the credential
/// or request time was refused. Disabling the SDK retry layer removes its own
/// retry of these, so they are resent here.
const EXPIRY_CODES: &[&str] = &[
    "ExpiredTokenException",
    "ExpiredToken",
    "RequestExpired",
    "RequestTimeTooSkewed",
];

/// Classify one failed request. Pure.
pub(crate) fn classify_put_error(
    status: Option<u16>,
    code: Option<&str>,
    kind: FailureKind,
) -> PutClass {
    if status == Some(429)
        || code.is_some_and(|c| THROTTLING_CODES.contains(&c) || EXPIRY_CODES.contains(&c))
    {
        return PutClass::NotApplied;
    }
    match kind {
        FailureKind::Dispatch {
            connect_phase: true,
        } => PutClass::NotApplied,
        FailureKind::Dispatch { .. }
        | FailureKind::Timeout
        | FailureKind::Response
        | FailureKind::Unrecognised => PutClass::Unknown,
        FailureKind::Construction => PutClass::Refused,
        FailureKind::Service => match status {
            // A 5xx may follow an applied write; a 2xx the SDK could not read
            // (a body that does not parse) means the write may have landed.
            Some(200..=299) | Some(500..=599) => PutClass::Unknown,
            _ => PutClass::Refused,
        },
    }
}

/// True when the error chain proves the connection was never established: an
/// `io::Error` of kind `ConnectionRefused`, `HostUnreachable`,
/// `NetworkUnreachable` or `AddrNotAvailable`, or the resolver's own
/// [`ResolveDnsError`], or a connect error of the SDK's pooled HTTP client
/// (name resolution, TCP connect or the TLS handshake failed before any
/// request byte was written). `UnexpectedEof`, `BrokenPipe`,
/// `ConnectionReset`, `ConnectionAborted`, timeouts and TLS errors on an
/// established connection are deliberately **not** matched: they can follow a
/// written body.
pub(crate) fn is_connect_phase(err: &(dyn StdError + 'static)) -> bool {
    let mut current: Option<&(dyn StdError + 'static)> = Some(err);
    while let Some(e) = current {
        if e.downcast_ref::<ResolveDnsError>().is_some() {
            return true;
        }
        // The SDK's HTTP client reports a failure to establish the
        // connection (name resolution, TCP connect, TLS handshake) as a
        // connect error of its pooled client: no request byte was written.
        if e.downcast_ref::<hyper_util::client::legacy::Error>()
            .is_some_and(hyper_util::client::legacy::Error::is_connect)
        {
            return true;
        }
        match e.downcast_ref::<std::io::Error>() {
            Some(io) => {
                if matches!(
                    io.kind(),
                    ErrorKind::ConnectionRefused
                        | ErrorKind::HostUnreachable
                        | ErrorKind::NetworkUnreachable
                        | ErrorKind::AddrNotAvailable
                ) {
                    return true;
                }
                // `io::Error::source` returns its payload's source and so skips
                // the payload itself (a resolver error wrapped by the
                // connector): follow the payload directly.
                current = io.get_ref().map(|inner| inner as &(dyn StdError + 'static));
            }
            None => current = e.source(),
        }
    }
    false
}

/// The [`FailureKind`] of an SDK error.
pub(crate) fn failure_kind<E>(err: &aws_sdk_kinesis::error::SdkError<E>) -> FailureKind
where
    E: StdError + 'static,
{
    use aws_sdk_kinesis::error::SdkError;
    match err {
        SdkError::ServiceError(_) => FailureKind::Service,
        SdkError::DispatchFailure(_) => FailureKind::Dispatch {
            connect_phase: is_connect_phase(err),
        },
        SdkError::TimeoutError(_) => FailureKind::Timeout,
        SdkError::ResponseError(_) => FailureKind::Response,
        SdkError::ConstructionFailure(_) => FailureKind::Construction,
        _ => FailureKind::Unrecognised,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A wrapper error with a source, to hand-build a chain.
    #[derive(Debug)]
    struct Wrap(&'static str, Box<dyn StdError + Send + Sync>);
    impl std::fmt::Display for Wrap {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl StdError for Wrap {
        fn source(&self) -> Option<&(dyn StdError + 'static)> {
            Some(self.1.as_ref())
        }
    }

    fn chain_of(kind: ErrorKind) -> Wrap {
        Wrap(
            "dispatch failure",
            Box::new(Wrap("io error", Box::new(std::io::Error::from(kind)))),
        )
    }

    #[test]
    fn a_connection_that_never_opened_is_connect_phase() {
        for kind in [
            ErrorKind::ConnectionRefused,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::AddrNotAvailable,
        ] {
            assert!(is_connect_phase(&chain_of(kind)), "{kind:?}");
        }
    }

    #[test]
    fn a_resolver_failure_is_connect_phase() {
        let dns = Wrap(
            "dispatch failure",
            Box::new(ResolveDnsError::new(std::io::Error::other("no such host"))),
        );
        assert!(is_connect_phase(&dns));
    }

    #[test]
    fn errors_that_can_follow_a_written_body_are_not_connect_phase() {
        for kind in [
            ErrorKind::UnexpectedEof,
            ErrorKind::BrokenPipe,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::TimedOut,
            ErrorKind::Other,
        ] {
            assert!(!is_connect_phase(&chain_of(kind)), "{kind:?}");
        }
        // A plain io error with no source and a message that merely sounds like
        // a DNS failure is not a resolver error.
        let text = std::io::Error::other("failed to lookup address information");
        assert!(!is_connect_phase(&text));
    }

    /// A resolver error that a connector wrapped in an `io::Error` payload sits
    /// behind `io::Error::source`, which skips the payload: it must still be
    /// found, or a name that never resolved is reported as an unknown outcome.
    #[test]
    fn a_resolver_error_inside_an_io_payload_is_connect_phase() {
        let wrapped = std::io::Error::other(ResolveDnsError::new(std::io::Error::other("no host")));
        assert!(is_connect_phase(&wrapped));
        let nested = Wrap(
            "dispatch failure",
            Box::new(std::io::Error::other(std::io::Error::from(
                ErrorKind::ConnectionRefused,
            ))),
        );
        assert!(is_connect_phase(&nested));
    }

    #[test]
    fn the_sdk_error_shape_decides_the_failure_kind() {
        use aws_sdk_kinesis::error::SdkError;
        use aws_sdk_kinesis::operation::put_records::PutRecordsError;
        use aws_smithy_runtime_api::client::result::ConnectorError;
        type E = SdkError<PutRecordsError>;
        let timeout: E = SdkError::timeout_error(std::io::Error::other("slow"));
        assert_eq!(failure_kind(&timeout), FailureKind::Timeout);
        let built: E = SdkError::construction_failure(std::io::Error::other("bad input"));
        assert_eq!(failure_kind(&built), FailureKind::Construction);
        let dns: E = SdkError::dispatch_failure(ConnectorError::io(Box::new(
            ResolveDnsError::new(std::io::Error::other("no host")),
        )));
        assert_eq!(
            failure_kind(&dns),
            FailureKind::Dispatch {
                connect_phase: true
            }
        );
        let reset: E = SdkError::dispatch_failure(ConnectorError::io(Box::new(
            std::io::Error::from(ErrorKind::ConnectionReset),
        )));
        assert_eq!(
            failure_kind(&reset),
            FailureKind::Dispatch {
                connect_phase: false
            }
        );
    }

    #[test]
    fn an_unreadable_response_is_a_response_failure_and_a_chain_displays() {
        use aws_sdk_kinesis::error::SdkError;
        use aws_sdk_kinesis::operation::put_records::PutRecordsError;
        use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
        use aws_smithy_runtime_api::http::StatusCode;
        type E = SdkError<PutRecordsError>;
        let raw = HttpResponse::new(StatusCode::try_from(200u16).unwrap(), "".into());
        let bad: E = SdkError::response_error(std::io::Error::other("garbled"), raw);
        assert_eq!(failure_kind(&bad), FailureKind::Response);
        let chain = chain_of(ErrorKind::TimedOut);
        assert_eq!(chain.to_string(), "dispatch failure");
    }

    fn class(status: Option<u16>, code: Option<&str>, kind: FailureKind) -> PutClass {
        classify_put_error(status, code, kind)
    }

    #[test]
    fn classification_table() {
        use FailureKind::*;
        // Throttling and expiry codes are resent whatever the status.
        for code in [
            "ProvisionedThroughputExceededException",
            "LimitExceededException",
            "KMSThrottlingException",
            "ThrottlingException",
            "ExpiredTokenException",
            "RequestExpired",
            "RequestTimeTooSkewed",
        ] {
            assert_eq!(
                class(Some(400), Some(code), Service),
                PutClass::NotApplied,
                "{code}"
            );
            assert_eq!(
                class(Some(503), Some(code), Service),
                PutClass::NotApplied,
                "{code}"
            );
        }
        assert_eq!(class(Some(429), None, Service), PutClass::NotApplied);
        // A connect-phase dispatch failure is resent; any other is unknown.
        assert_eq!(
            class(
                None,
                None,
                Dispatch {
                    connect_phase: true
                }
            ),
            PutClass::NotApplied
        );
        assert_eq!(
            class(
                None,
                None,
                Dispatch {
                    connect_phase: false
                }
            ),
            PutClass::Unknown
        );
        assert_eq!(class(None, None, Timeout), PutClass::Unknown);
        assert_eq!(class(Some(200), None, Response), PutClass::Unknown);
        assert_eq!(class(None, None, Unrecognised), PutClass::Unknown);
        // Every 5xx without a throttling code is unknown.
        for status in [500u16, 502, 503, 504] {
            assert_eq!(
                class(Some(status), None, Service),
                PutClass::Unknown,
                "{status}"
            );
            assert_eq!(
                class(Some(status), Some("InternalFailure"), Service),
                PutClass::Unknown
            );
        }
        // A definitive refusal.
        for (status, code) in [
            (400, "ValidationException"),
            (400, "ResourceNotFoundException"),
            (403, "AccessDeniedException"),
            (400, "KMSAccessDeniedException"),
        ] {
            assert_eq!(
                class(Some(status), Some(code), Service),
                PutClass::Refused,
                "{code}"
            );
        }
        assert_eq!(class(None, None, Construction), PutClass::Refused);
        // A success status the SDK could not read as a response is unknown.
        assert_eq!(class(Some(200), None, Service), PutClass::Unknown);
    }
}
