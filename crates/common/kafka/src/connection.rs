//! Which `extra_client_config` keys describe how to *connect* to the cluster
//! (security, SASL, TLS, sockets) as opposed to tuning one kind of client.
//!
//! The Kafka sink's exactly-once side-topic needs an admin client, a metadata
//! consumer and a token reader besides its producer. They must authenticate
//! exactly like the producer, so a connection key given only through
//! `extra_client_config` (`sasl.kerberos.*`, `sasl.oauthbearer.*`, `ssl.*` …)
//! has to reach them too; producer tuning (`acks`, `compression.type`) must
//! not.

/// Prefixes (after normalisation) of connection-class keys.
const CONNECTION_PREFIXES: &[&str] = &[
    "security.",
    "sasl.",
    "enable.sasl.",
    "ssl.",
    "enable.ssl.",
    "https.",
    "socket.",
    "broker.address.",
    "api.version.",
    "reconnect.backoff.",
    "client.dns.",
    "connections.",
    "broker.version.fallback",
    "plugin.library.paths",
    "client.id",
    "client.software.",
];

/// Whether `key` (an `extra_client_config` name) is a connection-class
/// option: one every client that talks to the cluster needs.
///
/// Names match trimmed and ignoring ASCII case, as in [`check_owned_keys`],
/// and an underscore counts as a dot (`sasl_mechanism`, the spelling some
/// client libraries use).
///
/// [`check_owned_keys`]: crate::check_owned_keys
pub fn is_connection_key(key: &str) -> bool {
    let name = key.trim().to_ascii_lowercase().replace('_', ".");
    CONNECTION_PREFIXES.iter().any(|p| name.starts_with(p))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_keys_are_recognised() {
        for key in [
            "security.protocol",
            "sasl.mechanism",
            "sasl.mechanisms",
            "sasl.kerberos.service.name",
            "sasl.kerberos.keytab",
            "sasl.oauthbearer.method",
            "sasl.oauthbearer.token.endpoint.url",
            "enable.sasl.oauthbearer.unsecure.jwt",
            "sasl.username",
            "ssl.ca.location",
            "ssl.key.pem",
            "ssl.endpoint.identification.algorithm",
            "enable.ssl.certificate.verification",
            "https.ca.location",
            "https.ca.pem",
            "socket.keepalive.enable",
            "socket.timeout.ms",
            "broker.address.family",
            "api.version.request",
            "reconnect.backoff.ms",
            "reconnect.backoff.max.ms",
            "client.dns.lookup",
            "connections.max.idle.ms",
            "broker.version.fallback",
            "plugin.library.paths",
            "client.id",
            "client.software.name",
            " SASL.Mechanism ",
            "sasl_mechanism",
            "ssl_ca_location",
        ] {
            assert!(is_connection_key(key), "{key}");
        }
    }

    #[test]
    fn producer_and_consumer_tuning_is_not_connection_class() {
        for key in [
            "acks",
            "compression.type",
            "linger.ms",
            "enable.idempotence",
            "transactional.id",
            "group.id",
            "queue.buffering.max.messages",
            "message.timeout.ms",
            "auto.offset.reset",
            "isolation.level",
            "bootstrap.servers",
            "fetch.min.bytes",
        ] {
            assert!(!is_connection_key(key), "{key}");
        }
    }

    /// librdkafka's documented global properties (names only) in the
    /// security / connection families: every one must be classified, or a
    /// side-topic client would connect without it.
    #[test]
    fn every_documented_auth_and_tls_property_is_classified() {
        for key in [
            "security.protocol",
            "ssl.cipher.suites",
            "ssl.curves.list",
            "ssl.sigalgs.list",
            "ssl.key.location",
            "ssl.key.password",
            "ssl.key.pem",
            "ssl.certificate.location",
            "ssl.certificate.pem",
            "ssl.ca.location",
            "ssl.ca.pem",
            "ssl.ca.certificate.stores",
            "ssl.crl.location",
            "ssl.keystore.location",
            "ssl.keystore.password",
            "ssl.providers",
            "ssl.engine.location",
            "ssl.engine.id",
            "enable.ssl.certificate.verification",
            "ssl.endpoint.identification.algorithm",
            "sasl.mechanisms",
            "sasl.mechanism",
            "sasl.kerberos.service.name",
            "sasl.kerberos.principal",
            "sasl.kerberos.kinit.cmd",
            "sasl.kerberos.keytab",
            "sasl.kerberos.min.time.before.relogin",
            "sasl.username",
            "sasl.password",
            "sasl.oauthbearer.config",
            "enable.sasl.oauthbearer.unsecure.jwt",
            "sasl.oauthbearer.method",
            "sasl.oauthbearer.client.id",
            "sasl.oauthbearer.client.secret",
            "sasl.oauthbearer.scope",
            "sasl.oauthbearer.extensions",
            "sasl.oauthbearer.token.endpoint.url",
            "sasl.oauthbearer.grant.type",
            "sasl.oauthbearer.assertion.algorithm",
            "sasl.oauthbearer.assertion.private.key.file",
            "https.ca.location",
            "https.ca.pem",
            "socket.timeout.ms",
            "socket.send.buffer.bytes",
            "socket.receive.buffer.bytes",
            "socket.keepalive.enable",
            "socket.nagle.disable",
            "socket.max.fails",
            "socket.connection.setup.timeout.ms",
            "broker.address.ttl",
            "broker.address.family",
            "reconnect.backoff.ms",
            "reconnect.backoff.max.ms",
            "api.version.request",
            "api.version.request.timeout.ms",
            "api.version.fallback.ms",
            "client.dns.lookup",
            "connections.max.idle.ms",
            "broker.version.fallback",
            "plugin.library.paths",
            "client.id",
        ] {
            assert!(is_connection_key(key), "{key}");
        }
    }
}
