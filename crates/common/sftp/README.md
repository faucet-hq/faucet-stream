# faucet-common-sftp

Shared SFTP connection configuration and connect helper for the
[`faucet-source-sftp`](https://crates.io/crates/faucet-source-sftp) and
[`faucet-sink-sftp`](https://crates.io/crates/faucet-sink-sftp) connectors in
the [faucet-stream](https://crates.io/crates/faucet-stream) ecosystem.

This crate is a small building block, not a connector itself. It provides:

- `SftpConnectionConfig` — host, port (default `22`), username, auth, host-key
  policy. Its fields are `#[serde(flatten)]`ed into the source/sink configs, so
  end users see one flat config block.
- `SftpAuth` — `password` or `private_key` (with optional passphrase),
  serialized with the faucet `{ type, config }` shape. Its `Debug` impl never
  prints the password or passphrase.
- `HostKeyPolicy` — how the server host key is verified (see below).
- `async fn connect(&SftpConnectionConfig) -> Result<SftpSession, FaucetError>`
  — opens the SSH transport, authenticates, verifies the host key, and opens
  the `sftp` subsystem.

## Storage backend for the file writer

`SftpBackend` is the `StorageBackend` the shared file writer in
[`faucet-common-file`](https://crates.io/crates/faucet-common-file) publishes
files through; the [`faucet-sink-sftp`](https://crates.io/crates/faucet-sink-sftp)
sink is a `FileSink<SftpBackend>` (RFC 0013, #886). Build it with
`SftpBackend::builder(connection).concurrency(n).scratch_dir(dir).build(base, &template)`;
it opens no connection until the first operation.

- Each file is built in a local scratch file, uploaded to a hidden temporary
  name beside its destination and renamed into place. Replacing an existing
  file requires the server's `posix-rename` extension. Standard SFTP rename
  publishes new names and refuses an occupied destination. Missing directories
  are created.
- Only the server's typed "no such file" status means missing; every other
  refused stat or remove is an error naming the operation and the path.
- Every operation runs through the run's call context and reports to the
  run's round-trip recorder; the preflight probe opens the SSH session (host,
  host key, credentials) and writes nothing.

SFTP reserves the basename prefix `.faucet-tmp-upload-sftp-` for uploads.
Each upload exclusively creates its own temporary file and attempts to remove
only that file if the upload fails after creation. A crash, cancellation or
failed cleanup can leave a temporary file. Directory readers skip both the new
and legacy upload names. Remove leftovers offline once all writers for that
destination and their in-flight operations have stopped. Upgrade all writers
sharing a destination to protect their uploads during concurrent publication.

## Host-key verification

Man-in-the-middle protection is on by default. The policy is selected via the
`known_hosts` block:

| `mode`        | Behaviour |
|---------------|-----------|
| `accept_new`  | **Default.** Trust-on-first-use: record an unknown host key in `~/.ssh/known_hosts`, reject a key that has *changed*. |
| `strict`      | Reject any key not already present in `known_hosts` (optionally at a custom `known_hosts_path`). |

Both policies honour wildcard host patterns (`*.example`, `!skip.example`) and refuse a key marked `@revoked`. A host trusted only through `@cert-authority` is refused: host certificates are not supported, so list the host key itself.

| `insecure`    | Disable verification entirely. **Vulnerable to MITM** — use only on trusted networks / test servers. A second connection (listings on a one-session server) resolves the host name again, and under this policy nothing checks that it reaches the same server. |

The TCP connect, SSH handshake and authentication are bounded by `connect_timeout_secs` (default 30), and so is each SFTP channel's start after them. A quiet connection sends a keepalive every `keepalive_interval_secs` (default 15, `0` = off), dropping it after three go unanswered.

## Limits

- **One packet.** Every SFTP session and channel this crate opens refuses an inbound packet longer than `MAX_INBOUND_PACKET` (1 MiB + 64 bytes) at its length prefix, before reading its body (the `russh-sftp` client's `max_packet_len`): the channel closes and the request fails with an error naming the packet's length and the limit. File reads ask for at most what one such packet carries, whatever read length the server advertises, with at most four in flight per open file, and `ChunkedReader` hands a caller at most `MAX_READ_CHUNK` (1 MiB) per read. Writes go out in packets of up to 256 KiB, or the server's advertised write length when smaller.
- **One listing.** `authenticate` returns an `SftpHandle`; its `lister()` opens a short-lived channel whose `list_dir(path, limit, keep)` filters entries as each reply arrives, keeps only matches, and fails with `ListError::TooManyEntries` once more than `limit` entries arrive (`DEFAULT_MAX_LISTED_ENTRIES` is 1,000,000). `close()` waits for the server to confirm the channel closed, so a server that allows one session per connection accepts the read session opened next with `open_session()`. `SftpConnection::list_dir` does the same on the connection's second channel; on a server that refuses that channel (one session per connection) it lists over a second SSH connection with the same credentials and host-key policy, opened once and closed with the connection. A refused channel is `ListError::ChannelRefused`; a second connection that fails too is `ListError::SecondConnectionRefused`, naming both limits.
- **One channel's refusal.** A packet refused on a listing channel affects only that channel: the read session keeps working and later errors keep their own text. The sink backend opens a new connection after any refusal, and never falls back from `posix-rename` to a plain `RENAME` inside a run.

## Auth config shapes

```yaml
# Password
type: password
config:
  password: ${env:SFTP_PASSWORD}

# Private key
type: private_key
config:
  path: /home/me/.ssh/id_ed25519
  passphrase: ${env:SFTP_KEY_PASSPHRASE}   # optional
```

Licensed under MIT OR Apache-2.0.
