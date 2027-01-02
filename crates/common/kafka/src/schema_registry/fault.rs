//! Telling a registry failure from a payload failure.
//!
//! A Kafka source under `on_decode_error: skip` may drop a message whose own
//! bytes cannot be decoded, but never because the registry was unreachable:
//! skipping then advances the bookmark past messages that were fine. Every
//! registry-side failure is therefore wrapped in [`RegistryFault`] (a
//! `FaucetError::Custom`), and only a `Source` / `Json` error is a payload
//! fault.

use faucet_core::FaucetError;

/// A failure of the registry or of a schema it served (not of the message
/// being decoded). Displays as the wrapped error.
#[derive(Debug)]
pub struct RegistryFault(pub FaucetError);

impl std::fmt::Display for RegistryFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for RegistryFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

/// Mark `e` as a registry fault (idempotent). Only an error that would read
/// as a payload fault (`Source` / `Json`) needs wrapping; timeouts, cancels
/// and HTTP errors are already never payload faults and keep their type (so
/// they stay retriable and recognisable).
pub fn registry(e: FaucetError) -> FaucetError {
    if is_payload_fault(&e) {
        FaucetError::Custom(Box::new(RegistryFault(e)))
    } else {
        e
    }
}

/// Whether `e` is a property of the message being decoded, so
/// `on_decode_error: skip` may apply. Registry faults, timeouts, cancels and
/// HTTP errors are not.
pub fn is_payload_fault(e: &FaucetError) -> bool {
    matches!(e, FaucetError::Source(_) | FaucetError::Json(_))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_table() {
        assert!(is_payload_fault(&FaucetError::Source("bad magic".into())));
        assert!(!is_payload_fault(&registry(FaucetError::Source(
            "schema text".into()
        ))));
        assert!(!is_payload_fault(&FaucetError::HttpStatus {
            status: 503,
            url: "u".into(),
            body: String::new()
        }));
        assert!(!is_payload_fault(&FaucetError::Timeout {
            operation: "x".into(),
            after: std::time::Duration::from_secs(1)
        }));
        assert!(!is_payload_fault(&FaucetError::Cancelled {
            operation: "x".into()
        }));
    }

    #[test]
    fn wrapping_twice_keeps_one_layer() {
        let once = registry(FaucetError::Source("x".into()));
        let twice = registry(once);
        let FaucetError::Custom(inner) = twice else {
            panic!("custom")
        };
        assert!(
            inner
                .downcast_ref::<RegistryFault>()
                .is_some_and(|r| { matches!(r.0, FaucetError::Source(_)) })
        );
    }
}
