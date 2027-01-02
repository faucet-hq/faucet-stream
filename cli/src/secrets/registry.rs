//! Process-global registry of resolved secret values + a redaction scrubber.
//!
//! Interpolation resolves secrets on raw config strings, so by the time the
//! config is a typed structure a secret value is an ordinary `String`. Rather
//! than tag fields, we track the resolved *values* and scrub any occurrence
//! from output the CLI emits (the [`RedactingWriter`]).

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::sync::{Arc, OnceLock, RwLock};

/// Values shorter than this are not registered — masking 1–3 char strings
/// would over-redact unrelated output.
const MIN_REDACT_LEN: usize = 4;

/// Shortest line of a multi-line secret registered on its own.
const MIN_LINE_LEN: usize = 8;

/// Most forms the registry holds (#789 SERVE-24). A long-running server
/// registers every rotated token; past this the least recently registered
/// secrets are dropped so redaction cost stays bounded.
pub const MAX_FORMS: usize = 16_384;

/// Most forms of values a caller supplied (a `secret: true` template param)
/// the registry holds. They are kept apart from [`MAX_FORMS`]: a caller's
/// values only ever displace other caller-supplied values, never a secret
/// the server resolved itself.
pub const MAX_CALLER_FORMS: usize = 4_096;

/// The registered forms, each with the sequence number of its last
/// registration, plus the matcher compiled from them (rebuilt on change, not
/// per call).
struct Registry {
    forms: HashMap<String, u64>,
    /// Process-lifetime credentials (the server's own tokens and keys):
    /// never evicted, whatever the churn in `forms`.
    pinned: HashSet<String>,
    /// Credentials the server holds for a tenant (connections, rotating
    /// refresh tokens): never evicted, removed only when rotated away.
    protected: HashSet<String>,
    /// Tenant-connection holds per form ([`hold_protected`]): a form is
    /// released only when its last hold goes.
    holds: HashMap<String, usize>,
    /// Forms whose protection is owned by holds alone (no other registrar
    /// protected or pinned them): only these are removed on release.
    hold_owned: HashSet<String>,
    /// What a hold-owned form displaced from the ordinary and caller sets, so
    /// releasing it restores the form instead of losing its redaction.
    displaced: HashMap<String, (Option<u64>, Option<u64>)>,
    /// Forms of caller-supplied values, bounded on their own.
    caller: HashMap<String, u64>,
    seq: u64,
    max_forms: usize,
    max_caller_forms: usize,
    compiled: Option<Arc<Compiled>>,
    /// Counts changes to the set of forms; a matcher belongs to one value.
    generation: u64,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            forms: HashMap::new(),
            pinned: HashSet::new(),
            protected: HashSet::new(),
            holds: HashMap::new(),
            hold_owned: HashSet::new(),
            displaced: HashMap::new(),
            caller: HashMap::new(),
            seq: 0,
            max_forms: MAX_FORMS,
            max_caller_forms: MAX_CALLER_FORMS,
            compiled: None,
            generation: 0,
        }
    }
}

struct Compiled {
    /// Every form, longest first (ties by text).
    patterns: Vec<String>,
    /// One automaton over every form, scanned once per input however many
    /// forms are registered. Every (overlapping) occurrence is found and
    /// overlapping occurrences are masked as one run, so no part of any
    /// secret — the tail of a longer one, the head of one overlapping
    /// another — is left exposed.
    matcher: Option<aho_corasick::AhoCorasick>,
    max_len: usize,
}

impl Registry {
    /// The set of forms changed: the matcher no longer covers it.
    fn invalidate(&mut self) {
        self.compiled = None;
        self.generation += 1;
    }

    fn insert(&mut self, forms: Vec<String>) {
        self.seq += 1;
        let mut changed = false;
        for f in forms {
            if !self.pinned.contains(&f) && !self.protected.contains(&f) {
                changed |= self.forms.insert(f, self.seq).is_none();
            }
        }
        changed |= evict_oldest(&mut self.forms, self.max_forms);
        if changed {
            self.invalidate();
        }
    }

    fn insert_caller(&mut self, forms: Vec<String>) {
        self.seq += 1;
        let mut changed = false;
        for f in forms {
            if !self.pinned.contains(&f)
                && !self.protected.contains(&f)
                && !self.forms.contains_key(&f)
            {
                changed |= self.caller.insert(f, self.seq).is_none();
            }
        }
        changed |= evict_oldest(&mut self.caller, self.max_caller_forms);
        if changed {
            self.invalidate();
        }
    }

    fn pin(&mut self, forms: Vec<String>) {
        let mut changed = false;
        for f in forms {
            changed |= self.forms.remove(&f).is_some();
            changed |= self.pinned.insert(f);
        }
        if changed {
            self.invalidate();
        }
    }

    /// A hold on `forms` for a tenant connection: protected like
    /// [`protect`](Self::protect) but reference-counted and releasable.
    fn hold(&mut self, forms: Vec<String>) {
        let mut changed = false;
        for f in forms {
            let n = self.holds.entry(f.clone()).or_insert(0);
            *n += 1;
            if *n > 1 || self.pinned.contains(&f) || self.protected.contains(&f) {
                continue;
            }
            let displaced = (self.forms.remove(&f), self.caller.remove(&f));
            self.displaced.insert(f.clone(), displaced);
            self.hold_owned.insert(f.clone());
            changed |= self.protected.insert(f);
        }
        if changed {
            self.invalidate();
        }
    }

    /// Drop one hold on each of `forms`; the last hold of a hold-owned form
    /// removes its protection and restores what it displaced.
    fn release(&mut self, forms: Vec<String>) {
        let mut changed = false;
        for f in forms {
            let Some(n) = self.holds.get_mut(&f) else {
                continue;
            };
            *n -= 1;
            if *n > 0 {
                continue;
            }
            self.holds.remove(&f);
            if self.hold_owned.remove(&f) {
                changed |= self.protected.remove(&f);
                if let Some((form, caller)) = self.displaced.remove(&f) {
                    if let Some(seq) = form {
                        self.forms.insert(f.clone(), seq);
                    }
                    if let Some(seq) = caller {
                        self.caller.insert(f.clone(), seq);
                    }
                }
            }
        }
        if changed {
            self.invalidate();
        }
    }

    fn protect(&mut self, forms: Vec<String>) {
        let mut changed = false;
        for f in forms {
            // Another registrar now owns this form's protection.
            self.hold_owned.remove(&f);
            self.displaced.remove(&f);
            if !self.pinned.contains(&f) {
                changed |= self.forms.remove(&f).is_some();
                changed |= self.caller.remove(&f).is_some();
                changed |= self.protected.insert(f);
            }
        }
        if changed {
            self.invalidate();
        }
    }

    fn compile(&self) -> Compiled {
        Compiled::of(self.patterns())
    }

    /// Every form to scrub, longest first (ties by text).
    fn patterns(&self) -> Vec<String> {
        let mut patterns: Vec<String> = self
            .forms
            .keys()
            .chain(self.pinned.iter())
            .chain(self.protected.iter())
            .chain(self.caller.keys().filter(|f| !self.forms.contains_key(*f)))
            .cloned()
            .collect();
        patterns.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        patterns
    }
}

impl Compiled {
    fn of(patterns: Vec<String>) -> Self {
        let matcher = (!patterns.is_empty())
            .then(|| {
                aho_corasick::AhoCorasick::builder()
                    .match_kind(aho_corasick::MatchKind::Standard)
                    // A DFA over thousands of forms costs far more to build
                    // (on every registry change) than it saves per line.
                    .kind(Some(aho_corasick::AhoCorasickKind::ContiguousNFA))
                    .build(&patterns)
                    .ok()
            })
            .flatten();
        Compiled {
            max_len: patterns.first().map(String::len).unwrap_or(0),
            matcher,
            patterns,
        }
    }
}

/// Drop the least recently registered forms of `forms` once it is above `max`,
/// down to a low-water mark (90% of `max`); whether any was dropped.
///
/// Evicting to the mark instead of to `max` means the sort and the matcher
/// rebuild an eviction forces happen once per ~`max / 10` registrations, not on
/// every registration at capacity (#1190 CLI-RUN-L18). The forms dropped are
/// the oldest ones, as before; a set this small (under ten) is trimmed to `max`
/// exactly.
fn evict_oldest(forms: &mut HashMap<String, u64>, max: usize) -> bool {
    let over = forms.len() > max;
    if over {
        let keep = max - max / 10;
        let mut by_age: Vec<(u64, String)> = forms.iter().map(|(f, s)| (*s, f.clone())).collect();
        by_age.sort();
        let excess = forms.len() - keep;
        let cutoff = by_age[excess - 1].0;
        forms.retain(|_, s| *s > cutoff);
    }
    over
}

fn registry() -> &'static RwLock<Registry> {
    static REG: OnceLock<RwLock<Registry>> = OnceLock::new();
    REG.get_or_init(|| RwLock::new(Registry::default()))
}

fn compiled() -> Arc<Compiled> {
    if let Some(c) = &registry()
        .read()
        .expect("secret registry lock poisoned")
        .compiled
    {
        return Arc::clone(c);
    }
    // One builder at a time; a matcher is used only while its set is current.
    static BUILDING: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _building = BUILDING.lock().unwrap_or_else(|e| e.into_inner());
    for _ in 0..BUILDS_OUTSIDE_THE_LOCK {
        let (patterns, generation) = {
            let reg = registry().read().expect("secret registry lock poisoned");
            if let Some(c) = &reg.compiled {
                return Arc::clone(c);
            }
            (reg.patterns(), reg.generation)
        };
        let built = Arc::new(Compiled::of(patterns));
        let mut reg = registry().write().expect("secret registry lock poisoned");
        if reg.generation == generation {
            reg.compiled = Some(Arc::clone(&built));
            return built;
        }
    }
    let mut reg = registry().write().expect("secret registry lock poisoned");
    if let Some(c) = &reg.compiled {
        return Arc::clone(c);
    }
    let c = Arc::new(reg.compile());
    reg.compiled = Some(Arc::clone(&c));
    c
}

/// Matcher builds tried without holding the registry before one is done
/// under its lock (registrations kept changing the set).
const BUILDS_OUTSIDE_THE_LOCK: usize = 2;

/// The forms a secret takes in output: itself, escaped as JSON and `{:?}`,
/// and for a multi-line secret each line on its own.
fn forms_of(secret: &str) -> Vec<String> {
    let mut forms = vec![secret.to_owned()];
    let quoted = |s: String| s[1..s.len() - 1].to_owned();
    if let Ok(json) = serde_json::to_string(secret) {
        forms.push(quoted(json));
    }
    forms.push(quoted(format!("{secret:?}")));
    if secret.contains(['\n', '\r']) {
        forms.extend(
            secret
                .lines()
                .map(str::trim)
                .filter(|l| l.len() >= MIN_LINE_LEN)
                .map(str::to_owned),
        );
    }
    forms
}

tokio::task_local! {
    static CALLER_SCOPE: ();
}

/// Run `fut` with every [`register`] in it counted as a caller's: a config a
/// caller submitted is being loaded or built.
pub async fn as_caller<F: std::future::Future>(fut: F) -> F::Output {
    CALLER_SCOPE.scope((), fut).await
}

/// Whether a value registered now belongs to a caller's run: inside
/// [`as_caller`], or under a caller's reference policy (a run of a config a
/// caller submitted, which bounds its local paths).
fn in_caller_scope() -> bool {
    CALLER_SCOPE.try_with(|_| ()).is_ok()
        || faucet_core::http::current_reference_policy().is_some_and(|p| p.path_roots().is_some())
}

/// Register a resolved secret value so it is scrubbed from future output —
/// along with the forms it takes once escaped (JSON logs, `{:?}` fields) and,
/// for a multi-line secret such as a PEM key, each line on its own. Inside a
/// caller's load or run it is held with the caller's values
/// ([`register_caller`]), so a caller's config cannot crowd out the
/// server's.
pub fn register(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    if in_caller_scope() {
        return register_caller(secret);
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .insert(forms_of(secret));
}

/// [`register`] for a value the server resolved from its own environment or
/// secret managers: held with the server's values even inside a caller's load
/// or run, so a caller's own values cannot crowd it out.
pub fn register_server(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .insert(forms_of(secret));
}

/// [`register`] for a value a caller supplied (a `secret: true` template
/// param): scrubbed like any secret, but held in its own bounded set, so
/// however many a caller sends, no secret registered with [`register`] or
/// [`register_pinned`] is dropped for it.
pub fn register_caller(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .insert_caller(forms_of(secret));
}

/// [`register`] for a credential the process holds for its whole life (a
/// server's bearer tokens, vault keys, provider client secrets): it is never
/// evicted when the registry reaches [`MAX_FORMS`], and never unregistered.
pub fn register_pinned(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .pin(forms_of(secret));
}

/// [`register`] for a credential the server holds for a tenant (a
/// connection's secrets, a refresh token): never evicted however many other
/// values are registered, and kept until [`unregister`]ed when it is rotated
/// away.
pub fn register_protected(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .protect(forms_of(secret));
}

/// Hold `secret` protected on behalf of one tenant connection (#1190
/// SERVE-API-M1). Unlike [`register_protected`] the hold is counted:
/// [`release_protected`] takes one back, and the last release of a value this
/// hold alone protected restores it as it was. A value the server pinned, or
/// another registrar protected, is never removed by a release.
pub fn hold_protected(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .hold(forms_of(secret));
}

/// Take back one [`hold_protected`] on `secret`.
pub fn release_protected(secret: &str) {
    if secret.len() < MIN_REDACT_LEN {
        return;
    }
    registry()
        .write()
        .expect("secret registry lock poisoned")
        .release(forms_of(secret));
}

/// Stop scrubbing `secret`: a refresh token rotated away (#789 SERVE-24).
pub fn unregister(secret: &str) {
    let mut reg = registry().write().expect("secret registry lock poisoned");
    for f in forms_of(secret) {
        reg.holds.remove(&f);
        reg.hold_owned.remove(&f);
        reg.displaced.remove(&f);
    }
    let before = reg.forms.len() + reg.caller.len() + reg.protected.len();
    for f in forms_of(secret) {
        reg.forms.remove(&f);
        reg.caller.remove(&f);
        reg.protected.remove(&f);
    }
    if reg.forms.len() + reg.caller.len() + reg.protected.len() != before {
        reg.invalidate();
    }
}

/// Replace every registered secret value in `input` with `***`.
pub fn redact(input: &str) -> Cow<'_, str> {
    redact_with(input, |_| "***".to_owned())
}

/// Characters that end a URL embedded in a message.
fn url_boundary(c: char) -> bool {
    c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '<' | '>' | '(' | ')' | '[' | ']')
}

/// Redact a message that leaves the process (#874): every registered secret,
/// and the credentials of every URL in it (`scheme://user:pass@host`,
/// credential query parameters), so text persisted to a shared store is clean
/// whichever instance later reads it.
pub fn redact_message(input: &str) -> String {
    let secrets = redact(input);
    let text = secrets.as_ref();
    let plain = faucet_core::util::redact_uri_credentials;
    if !text.contains("://") {
        return plain(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let start = rest[..at]
            .char_indices()
            .rev()
            .find(|&(_, c)| url_boundary(c) || c == '=' || c == ',')
            .map_or(0, |(i, c)| i + c.len_utf8());
        let end = rest[at..]
            .char_indices()
            .find(|&(_, c)| url_boundary(c))
            .map_or(rest.len(), |(i, _)| at + i);
        out.push_str(&plain(&rest[..start]));
        out.push_str(&plain(&rest[start..end]));
        rest = &rest[end..];
    }
    out.push_str(&plain(rest));
    out
}

/// Replace every registered secret value in `input` with a caller-supplied
/// token. `token(secret)` receives the raw secret and returns its replacement;
/// it is called only for secrets actually present in `input`. Used by the
/// config-snapshot writer (#374) to swap secrets for stable `<secret:hmac:…>`
/// tokens instead of `***`, so a rotation surfaces as a changed hash without
/// ever persisting the secret. Longer secrets are replaced first.
pub fn redact_with(input: &str, token: impl Fn(&str) -> String) -> Cow<'_, str> {
    let c = compiled();
    let Some(matcher) = c.matcher.as_ref() else {
        return redact_each(input, &c.patterns, token);
    };
    // Merge overlapping occurrences into runs; each run is replaced by the
    // token of the longest secret in it.
    // Overlapping matches arrive in end order, so sort them by start first.
    let mut runs: Vec<(usize, usize, usize)> = matcher
        .find_overlapping_iter(input)
        .map(|m| (m.start(), m.end(), m.pattern().as_usize()))
        .collect();
    if runs.is_empty() {
        return Cow::Borrowed(input);
    }
    runs.sort_unstable();
    let mut merged: Vec<(usize, usize, usize)> = Vec::with_capacity(runs.len());
    for r in runs {
        match merged.last_mut() {
            Some(m) if r.0 < m.1 => {
                m.1 = m.1.max(r.1);
                if c.patterns[r.2].len() > c.patterns[m.2].len() {
                    m.2 = r.2;
                }
            }
            _ => merged.push(r),
        }
    }
    let mut out = String::with_capacity(input.len());
    let mut last = 0;
    for (start, end, p) in merged {
        out.push_str(&input[last..start]);
        out.push_str(&token(&c.patterns[p]));
        last = end;
    }
    out.push_str(&input[last..]);
    Cow::Owned(out)
}

/// The pattern-by-pattern fallback for a registry the automaton could not be
/// built for (never expected; kept so redaction never silently stops).
fn redact_each<'a>(
    input: &'a str,
    patterns: &[String],
    token: impl Fn(&str) -> String,
) -> Cow<'a, str> {
    let mut out: Option<String> = None;
    for secret in patterns {
        let current = out.as_deref().unwrap_or(input);
        if current.contains(secret.as_str()) {
            out = Some(current.replace(secret.as_str(), &token(secret)));
        }
    }
    match out {
        Some(s) => Cow::Owned(s),
        None => Cow::Borrowed(input),
    }
}

/// Longest registered secret in bytes (0 if none). Sizes the [`RedactingWriter`]
/// hold-back window so a secret split across two `write()` calls is still caught.
fn max_secret_len() -> usize {
    compiled().max_len
}

/// An `io::Write` adapter that runs [`redact`] over every chunk before
/// forwarding it to the inner writer. Wrapping the tracing subscriber's
/// writer in this scrubs secret values out of *all* CLI log/diagnostic output
/// at the I/O boundary, regardless of which field carried the value.
pub struct RedactingWriter<W: Write> {
    inner: W,
    /// Trailing bytes withheld from the previous `write` — the window that might
    /// be the *start* of a secret completing in a later write. Bounded by the
    /// longest registered secret; flushed on `flush`/drop.
    pending: Vec<u8>,
}

impl<W: Write> RedactingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            pending: Vec::new(),
        }
    }
}

impl<W: Write> Write for RedactingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.pending.extend_from_slice(buf);
        // Withhold the last `max_secret_len - 1` bytes so a secret straddling
        // this write and the next is scrubbed once the two are joined. Everything
        // before that window is safe to emit: any *complete* secret in it has
        // already been masked, and an *incomplete* prefix can only sit in the
        // withheld tail.
        let keep = max_secret_len().saturating_sub(1);
        if self.pending.len() > keep {
            // `into_owned` drops the borrow of `self.pending` so we can mutate it.
            let scrubbed = redact(&String::from_utf8_lossy(&self.pending)).into_owned();
            let mut split = scrubbed.len().saturating_sub(keep);
            while split > 0 && !scrubbed.is_char_boundary(split) {
                split -= 1;
            }
            // Snapped to a char boundary above, so the byte split is also a char
            // boundary — emit the prefix, retain the suffix.
            let bytes = scrubbed.as_bytes();
            self.inner.write_all(&bytes[..split])?;
            self.pending.clear();
            self.pending.extend_from_slice(&bytes[split..]);
        }
        // Report the original length consumed — the tracing fmt layer treats a
        // short write as an error, and the withheld bytes are an internal detail.
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.pending.is_empty() {
            let scrubbed = redact(&String::from_utf8_lossy(&self.pending)).into_owned();
            self.inner.write_all(scrubbed.as_bytes())?;
            self.pending.clear();
        }
        self.inner.flush()
    }
}

impl<W: Write> Drop for RedactingWriter<W> {
    fn drop(&mut self) {
        // Emit any withheld tail so the final bytes of a stream (e.g. a log event
        // formatted then dropped without an explicit flush) are never lost.
        let _ = self.flush();
    }
}

/// `MakeWriter` that produces a [`RedactingWriter`] over stderr, for the
/// tracing fmt subscriber. Only needed when the `observability` feature wires
/// a subscriber (the sole place the CLI formats tracing output).
#[cfg(feature = "observability")]
pub struct RedactingMakeWriter;

#[cfg(feature = "observability")]
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RedactingMakeWriter {
    type Writer = RedactingWriter<std::io::Stderr>;
    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter::new(std::io::stderr())
    }
}

#[cfg(test)]
mod tests;
