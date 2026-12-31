//! Recorded attempt lifecycle, worker host identity and bounded failure text.
//!
//! The native stores record coordinator instants in the same transaction as
//! the transition that defines them, using the database clock. Values the
//! worker measures (body start and end, CPU time, peak memory and a failure
//! message) are a separate, optional report and are always labelled as
//! worker-reported. All instants are integer milliseconds since the Unix epoch.

use crate::native_task::{InvocationId, valid_key};
use serde::{Deserialize, Serialize};

/// Largest stored failure message, in UTF-8 bytes, including the class prefix.
pub const MAX_FAILURE_MESSAGE_BYTES: usize = 1024;
/// Input bound before redaction; longer worker text is cut before it is read.
pub const MAX_FAILURE_INPUT_BYTES: usize = 16 * 1024;
/// Longest stored host or configured node name.
pub const MAX_NODE_BYTES: usize = 253;
/// Largest declared slot count of one worker process group.
pub const MAX_WORKER_SLOTS: u32 = 4096;
/// Configured node name; when unset or invalid, the system hostname is used.
pub const NODE_NAME_ENV: &str = "RUSTFLOW_NODE_NAME";
/// Replacement for every redacted span.
pub const REDACTED: &str = "[REDACTED]";
const TRUNCATED: &str = " [truncated]";
// Later than any plausible clock, below 2^53 so JSON readers keep it exact.
const MAX_INSTANT_MS: i64 = 9_007_199_254_740_991;
const MAX_CPU_MS: i64 = 1_000_000_000_000;
const MAX_RSS_BYTES: i64 = 1 << 50;

/// Where a worker incarnation ran, recorded once at registration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerHost {
    /// Configured node name, else the system hostname; `None` when unknown.
    pub node: Option<String>,
    /// This worker's slot within the process group that registered it.
    pub slot: Option<WorkerSlot>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerSlot {
    pub index: u32,
    pub count: u32,
}

impl WorkerSlot {
    pub fn new(index: u32, count: u32) -> Option<Self> {
        (count > 0 && count <= MAX_WORKER_SLOTS && index < count).then_some(Self { index, count })
    }
}

impl WorkerHost {
    /// The configured node name, else this host's name, without a slot.
    pub fn detect() -> Self {
        let configured = std::env::var(NODE_NAME_ENV).ok();
        let system = || {
            std::fs::read_to_string("/proc/sys/kernel/hostname")
                .ok()
                .or_else(|| std::env::var("HOSTNAME").ok())
        };
        let node = configured
            .map(|name| name.trim().to_owned())
            .filter(|name| valid_node(name))
            .or_else(|| {
                system()
                    .map(|name| name.trim().to_owned())
                    .filter(|name| valid_node(name))
            });
        Self { node, slot: None }
    }

    /// The detected host with one slot of a process group.
    pub fn detect_slot(index: usize, count: usize) -> Self {
        let slot = u32::try_from(index)
            .ok()
            .zip(u32::try_from(count).ok())
            .and_then(|(index, count)| WorkerSlot::new(index, count));
        Self {
            slot,
            ..Self::detect()
        }
    }

    pub fn is_valid(&self) -> bool {
        self.node.as_deref().is_none_or(valid_node)
            && self
                .slot
                .is_none_or(|slot| WorkerSlot::new(slot.index, slot.count).is_some())
    }
}

/// A DNS-style host or configured node label: never a credential or URL.
pub fn valid_node(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_NODE_BYTES
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
}

/// Optional facts the worker measured for one attempt. Instants come from the
/// worker's clock and are never compared with coordinator instants in storage.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptReport {
    /// The worker's clock just before the task body was called.
    pub started_at_ms: Option<i64>,
    /// The worker's clock just after the task body returned or raised.
    pub finished_at_ms: Option<i64>,
    /// User plus system CPU time of the attempt process and its reaped children.
    pub cpu_ms: Option<i64>,
    /// Largest resident set size of the attempt process or a reaped child.
    pub peak_rss_bytes: Option<i64>,
    /// Redacted, bounded failure text (see [`redact_failure`]).
    pub failure_message: Option<String>,
    /// The units the body spent itself in the named limits its dispatch
    /// held exclusively, and how long it waited for them, ascending by
    /// limit; empty for a body that paced itself by none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<LimitUnits>,
    /// What a success's body confirmed of the versions its consumer ports
    /// received, and the output slots it returned unchanged; `None` for a
    /// body that reported neither. The worker copies it into the
    /// envelope, as it does `limits`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumption: Option<Consumption>,
}

/// What a success reports of its consumer ports (`batches.confirm`) and
/// of the output slots it left as they were (`rflow.UNCHANGED`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Consumption {
    /// Ascending by parameter; a consumer port it does not name is
    /// confirmed whole.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<PortConsumption>,
    /// Plain output slots the body returned `UNCHANGED`: no value, no
    /// materialization. Ascending.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchanged: Vec<String>,
}

/// One consumer port's confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortConsumption {
    pub parameter: String,
    /// The first `count` versions, in delivery order, are confirmed and
    /// the rest are pending again; `None` confirms every one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_rows: Option<i64>,
    /// The body's own receipt of the operation (a target transaction id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<String>,
}

/// Longest consumption receipt, in bytes.
pub const MAX_RECEIPT_BYTES: usize = 512;
/// Most consumer ports one task declares.
pub const MAX_CONSUMER_PORTS: usize = 16;

impl Consumption {
    pub fn is_empty(&self) -> bool {
        self.ports.is_empty() && self.unchanged.is_empty()
    }

    pub fn is_valid(&self) -> bool {
        self.ports.len() <= MAX_CONSUMER_PORTS
            && self
                .ports
                .windows(2)
                .all(|pair| pair[0].parameter < pair[1].parameter)
            && self.ports.iter().all(|port| {
                crate::native_task::valid_key(&port.parameter)
                    && port
                        .count
                        .is_none_or(|count| (0..=1 << 20).contains(&count))
                    && port.changed_rows.is_none_or(|rows| rows >= 0)
                    && port
                        .receipt
                        .as_deref()
                        .is_none_or(|text| !text.is_empty() && text.len() <= MAX_RECEIPT_BYTES)
            })
            && self.unchanged.len() <= 256
            && self.unchanged.windows(2).all(|pair| pair[0] < pair[1])
            && self
                .unchanged
                .iter()
                .all(|slot| crate::native_task::valid_key(slot))
    }

    /// The canonical text the outcome digest appends.
    pub fn digest_text(&self, text: &mut String) {
        text.push_str("\0consumption");
        for port in &self.ports {
            text.push_str(&format!(
                "\0{}\0{}\0{}\0{}",
                port.parameter,
                port.count
                    .map_or_else(String::new, |count| count.to_string()),
                port.changed_rows
                    .map_or_else(String::new, |rows| rows.to_string()),
                port.receipt.as_deref().unwrap_or_default()
            ));
        }
        text.push_str("\0unchanged");
        for slot in &self.unchanged {
            text.push_str(&format!("\0{slot}"));
        }
    }
}

/// What one attempt's body spent of one named limit it paced itself by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitUnits {
    pub limit: String,
    /// Units spent, the one its dispatch itself counts included.
    pub units: i64,
    /// Time the body waited for its units, in milliseconds.
    pub waited_ms: i64,
    /// How long before the body ended it spent its last unit, in
    /// milliseconds, rounded down.
    pub age_ms: i64,
}

/// Most limits one attempt report names.
pub const MAX_REPORT_LIMITS: usize = 64;

impl AttemptReport {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub fn is_valid(&self) -> bool {
        let instant = |value: Option<i64>| value.is_none_or(|ms| ms > 0 && ms <= MAX_INSTANT_MS);
        instant(self.started_at_ms)
            && instant(self.finished_at_ms)
            && match (self.started_at_ms, self.finished_at_ms) {
                (Some(start), Some(end)) => start <= end,
                (None, Some(_)) => false,
                _ => true,
            }
            && self.cpu_ms.is_none_or(|ms| (0..=MAX_CPU_MS).contains(&ms))
            && self
                .peak_rss_bytes
                .is_none_or(|bytes| (0..=MAX_RSS_BYTES).contains(&bytes))
            && self
                .failure_message
                .as_deref()
                .is_none_or(valid_failure_message)
            && self.consumption.as_ref().is_none_or(Consumption::is_valid)
            && self.limits.len() <= MAX_REPORT_LIMITS
            && self.limits.iter().all(|spent| {
                !spent.limit.is_empty()
                    && spent.limit.len() <= 64
                    && spent.limit.chars().all(|c| !hidden(c) && c != ' ')
                    && (1..=MAX_INSTANT_MS).contains(&spent.units)
                    && (0..=MAX_INSTANT_MS).contains(&spent.waited_ms)
                    && (0..=MAX_INSTANT_MS).contains(&spent.age_ms)
            })
            && self
                .limits
                .windows(2)
                .all(|pair| pair[0].limit < pair[1].limit)
    }
}

/// The stored form: non-empty, bounded, single-line text without controls.
pub fn valid_failure_message(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_FAILURE_MESSAGE_BYTES
        && value.trim() == value
        && !value.chars().any(hidden)
        && !value.contains("  ")
}

// Control, line-break and invisible formatting characters (including bidi
// overrides) never reach storage; each becomes one space.
fn hidden(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{2069}' | '\u{feff}')
        || (c.is_whitespace() && c != ' ')
}

const SECRET_KEYS: [&str; 14] = [
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "api_key",
    "api-key",
    "access_key",
    "accesskey",
    "private_key",
    "credential",
    "authorization",
    "cookie",
];
const AUTH_SCHEMES: [&str; 3] = ["bearer", "basic", "token"];

/// The bounded failure-message rule for D5 (no logs, no tracebacks).
///
/// 1. The class is kept only as a dotted identifier of at most 128 bytes
///    with no credential-shaped run (see step 3), otherwise `Error`. The message is cut to `MAX_FAILURE_INPUT_BYTES`.
/// 2. Control, line-break and invisible formatting characters become spaces,
///    runs of whitespace collapse, and the ends are trimmed. A multi-line
///    traceback therefore cannot survive as structure.
/// 3. Redaction, per whitespace-separated word:
///    - URL user information (`scheme://user:pass@host`) becomes `[REDACTED]`;
///    - the value of `key=value`/`key:value` where the key contains a secret
///      word (password, passwd, pwd, secret, token, apikey, api_key, api-key,
///      access_key, accesskey, private_key, credential, authorization, cookie)
///      becomes `[REDACTED]`, as does the next word after such a key ending
///      in `=`/`:` or followed by a lone `=`/`:`;
///    - the word after an authorization scheme (bearer, basic, token);
///    - every run of at least 32 characters from `[A-Za-z0-9+/=_-]` that has
///      both a letter and a digit, and every `AKIA`/`ASIA` access key ID.
/// 4. The result is `Class: message`, cut on a character boundary to
///    `MAX_FAILURE_MESSAGE_BYTES` with a ` [truncated]` marker.
///
/// The worker sends only the exception class and `str(exc)`, never a
/// traceback, source, path or output stream. The rule is idempotent.
pub fn redact_failure(class: &str, message: &str) -> String {
    let class = if !class.is_empty()
        && class.len() <= 128
        && class
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
        // A dynamically created class can be named after a credential.
        && redact_tokens(class) == class
    {
        class
    } else {
        "Error"
    };
    let message = truncate(message, MAX_FAILURE_INPUT_BYTES);
    let normalized: String = message
        .chars()
        .map(|c| if hidden(c) { ' ' } else { c })
        .collect();
    let words: Vec<&str> = normalized.split(' ').filter(|w| !w.is_empty()).collect();
    let mut out: Vec<String> = Vec::with_capacity(words.len());
    let mut redact_next = false;
    for (index, word) in words.iter().enumerate() {
        let lower = word.to_ascii_lowercase();
        let bare = lower.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-');
        if redact_next {
            // A separator or an authorization scheme precedes the value.
            if matches!(*word, "=" | ":") || AUTH_SCHEMES.contains(&bare) {
                out.push((*word).to_owned());
            } else {
                redact_next = false;
                out.push(REDACTED.to_owned());
            }
            continue;
        }
        if AUTH_SCHEMES.contains(&bare) && words.get(index + 1).is_some() && !lower.contains('=') {
            out.push((*word).to_owned());
            redact_next = true;
            continue;
        }
        let (word, next) = redact_word(word);
        redact_next = next
            || (secret_key(bare)
                && words
                    .get(index + 1)
                    .is_some_and(|next| matches!(*next, "=" | ":")));
        out.push(redact_tokens(&word));
    }
    let text = format!("{class}: {}", out.join(" "));
    let text = text.trim_end().to_owned();
    if text.len() <= MAX_FAILURE_MESSAGE_BYTES {
        return text;
    }
    let mut cut = truncate(&text, MAX_FAILURE_MESSAGE_BYTES - TRUNCATED.len())
        .trim_end()
        .to_owned();
    cut.push_str(TRUNCATED);
    cut
}

/// The class of a stored `Class: message` failure text: the part before the
/// first `:`, when it is a class name as [`redact_failure`] writes one,
/// otherwise `Error`. Never any part of the message.
pub fn failure_class(text: &str) -> &str {
    let class = text.split_once(':').map_or(text, |(class, _)| class);
    if !class.is_empty()
        && class.len() <= 128
        && class
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
    {
        class
    } else {
        "Error"
    }
}

/// The message of a stored `Class: message` failure text, if it has one.
pub fn failure_message(text: &str) -> Option<&str> {
    text.split_once(':')
        .map(|(_, message)| message.trim_start())
        .filter(|message| !message.is_empty())
}

/// Failure text cut on a character boundary to `MAX_FAILURE_MESSAGE_BYTES`
/// with the ` [truncated]` marker; text within the bound is unchanged.
pub fn bound_failure(text: &str) -> std::borrow::Cow<'_, str> {
    if text.len() <= MAX_FAILURE_MESSAGE_BYTES {
        return text.into();
    }
    let mut cut = truncate(text, MAX_FAILURE_MESSAGE_BYTES - TRUNCATED.len())
        .trim_end()
        .to_owned();
    cut.push_str(TRUNCATED);
    cut.into()
}

fn truncate(text: &str, limit: usize) -> &str {
    if text.len() <= limit {
        return text;
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn secret_key(lower: &str) -> bool {
    SECRET_KEYS.iter().any(|key| lower.contains(key))
}

/// Redact URL user information and `key=value` secrets in one word. Returns
/// the word and whether the following word is a secret value.
fn redact_word(word: &str) -> (String, bool) {
    let mut word = word.to_owned();
    if let Some(scheme) = word.find("://") {
        let rest = scheme + 3;
        let authority_end = word[rest..]
            .find(['/', '?', '#'])
            .map_or(word.len(), |end| rest + end);
        if let Some(at) = word[rest..authority_end].rfind('@') {
            word.replace_range(rest..rest + at, REDACTED);
        }
    }
    let lower = word.to_ascii_lowercase();
    if let Some(separator) = lower.find(['=', ':'])
        && !lower[separator..].starts_with("://")
    {
        let key = lower[..separator]
            .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-');
        if secret_key(key) {
            let value = &word[separator + 1..];
            let quoted = value.trim_matches(|c| c == '"' || c == '\'');
            if quoted.is_empty()
                || value
                    .trim_matches(|c| {
                        c == '"' || c == '\'' || c == ',' || c == '}' || c == ')' || c == ']'
                    })
                    .is_empty()
            {
                // `password:` or `"password":` — the value is the next word.
                return (word, true);
            }
            if quoted == REDACTED {
                return (word, false);
            }
            word.replace_range(separator + 1.., REDACTED);
        }
    }
    (word, false)
}

fn token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '_' | '-')
}

/// Replace long opaque credential-like runs and AWS access key IDs.
fn redact_tokens(word: &str) -> String {
    let mut out = String::with_capacity(word.len());
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        let letters = run.chars().any(|c| c.is_ascii_alphabetic());
        let digits = run.chars().any(|c| c.is_ascii_digit());
        let aws = run.len() >= 20
            && (run.starts_with("AKIA") || run.starts_with("ASIA"))
            && run[4..]
                .chars()
                .take(16)
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit());
        if (run.len() >= 32 && letters && digits) || aws {
            out.push_str(REDACTED);
        } else {
            out.push_str(run);
        }
        run.clear();
    };
    for c in word.chars() {
        if token_char(c) {
            run.push(c);
        } else {
            flush(&mut run, &mut out);
            out.push(c);
        }
    }
    flush(&mut run, &mut out);
    out
}

/// Public attempt status projected from either backend's native state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    /// Live dispatch: the lease may still be renewed or completed.
    Running,
    Succeeded,
    /// Definitive failure accepted on this fence.
    Failed,
    /// Classified failure that scheduled a new attempt.
    RetryScheduled,
    /// The lease expired and a retry-safe repeat was admitted.
    Expired,
    /// Ended with unknown effects (lost lease, cancellation or restore).
    Held,
    /// A cooperative segment ended and the continuation waits.
    Deferred,
}

impl AttemptStatus {
    /// Map a SQLite or PostgreSQL attempt state. `succeeded` is the accepted
    /// receipt's status, present only for an accepted attempt.
    pub fn from_native(state: &str, succeeded: Option<bool>) -> Option<Self> {
        Some(match (state, succeeded) {
            ("dispatch" | "active", None) => Self::Running,
            ("accepted" | "complete", Some(true)) => Self::Succeeded,
            ("accepted" | "complete", Some(false)) => Self::Failed,
            ("retry_failed" | "retry_scheduled", None) => Self::RetryScheduled,
            ("expired", None) => Self::Expired,
            ("held", None) => Self::Held,
            ("deferred", None) => Self::Deferred,
            _ => return None,
        })
    }
}

/// One attempt with its recorded instants, as read in one store snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptLifecycle {
    pub attempt: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    /// The deployment incarnation that admitted the claim.
    pub deployment: String,
    /// The worker incarnation in the attempt's fence.
    pub worker: String,
    pub status: AttemptStatus,
    /// How the live dispatch first ended; later hold resolution keeps it.
    pub ended_as: Option<AttemptStatus>,
    /// Coordinator: when the last recorded condition for this claim became
    /// true (see the store documentation for the exact rule).
    pub ready_at_ms: i64,
    /// Coordinator: the claim transaction.
    pub claimed_at_ms: i64,
    /// Coordinator: the first transition out of live dispatch.
    pub ended_at_ms: Option<i64>,
    /// Number of acknowledged lease extensions.
    pub renewals: i64,
    pub last_renewed_at_ms: Option<i64>,
    /// The current lease deadline (renewal overwrites it).
    pub lease_deadline_ms: i64,
    /// Worker-reported facts, applied with the transition that ended it.
    pub report: Option<AttemptReport>,
}

impl AttemptLifecycle {
    pub fn is_valid(&self) -> bool {
        valid_key(&self.attempt)
            && self.invocation.is_valid()
            && self.epoch > 0
            && valid_key(&self.deployment)
            && valid_key(&self.worker)
            && self.ready_at_ms > 0
            && self.ready_at_ms <= self.claimed_at_ms
            && self.ended_at_ms.is_some() == self.ended_as.is_some()
            && (self.status == AttemptStatus::Running) == self.ended_at_ms.is_none()
            && self.ended_as != Some(AttemptStatus::Running)
            && self.renewals >= 0
            && (self.renewals == 0) == self.last_renewed_at_ms.is_none()
            && self
                .report
                .as_ref()
                .is_none_or(|report| self.ended_at_ms.is_some() && report.is_valid())
    }
}

/// One registered worker incarnation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRecord {
    pub incarnation: String,
    pub deployment: String,
    pub logical_id: String,
    pub host: WorkerHost,
    /// Coordinator: the registration transaction; `None` when unrecorded.
    pub registered_at_ms: Option<i64>,
}

/// Minimal run summary derived from recorded invocation and attempt instants.
/// A run is one `(run, revision)` pair of native invocations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLifecycle {
    pub run: String,
    pub revision: String,
    pub invocations: i64,
    pub attempts: i64,
    /// Coordinator: the first invocation submission of the run.
    pub created_at_ms: i64,
    /// Coordinator: the first claim, if any.
    pub started_at_ms: Option<i64>,
    /// Coordinator: the latest end of any attempt, if any.
    pub last_ended_at_ms: Option<i64>,
    pub running_attempts: i64,
}

/// Every run, worker and attempt from one consistent store read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleSnapshot {
    /// Coordinator clock at the read.
    pub read_at_ms: i64,
    pub runs: Vec<RunLifecycle>,
    pub workers: Vec<WorkerRecord>,
    pub attempts: Vec<AttemptLifecycle>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_class_never_carries_the_message() {
        let text = redact_failure("ValueError", "bad row {'ssn': '123-45-6789'}");
        assert_eq!(failure_class(&text), "ValueError");
        assert_eq!(
            failure_message(&text),
            Some("bad row {'ssn': '123-45-6789'}")
        );
        assert_eq!(failure_class("pkg.DbError"), "pkg.DbError");
        assert_eq!(failure_message("pkg.DbError"), None);
        for text in ["", "row 123-45-6789", "a b: c", ": no class"] {
            assert_eq!(failure_class(text), "Error", "{text}");
        }
    }

    #[test]
    fn bound_failure_truncates_with_marker() {
        assert_eq!(bound_failure("ValueError: short"), "ValueError: short");
        let long = format!("ValueError: {}", "é".repeat(1000));
        let cut = bound_failure(&long);
        assert!(cut.len() <= MAX_FAILURE_MESSAGE_BYTES, "{}", cut.len());
        assert!(cut.ends_with(TRUNCATED) && cut.starts_with("ValueError: é"));
    }

    #[test]
    fn failure_text_is_single_line_bounded_and_redacted() {
        let message = "connect failed\n  File \"x.py\", line 3\npassword=hunter2 token: abc \
            url=postgres://alice:s3cret@db.example/x Authorization: Bearer eyJhbGciOi \
            key AKIAIOSFODNN7EXAMPLE blob 0123456789abcdef0123456789ABCDEFxyz ok";
        let text = redact_failure("pkg.DbError", message);
        assert!(valid_failure_message(&text), "{text}");
        for secret in [
            "hunter2",
            "abc",
            "alice",
            "s3cret",
            "eyJhbGciOi",
            "AKIAIOSFODNN7EXAMPLE",
            "0123456789abcdef0123456789ABCDEF",
        ] {
            assert!(!text.contains(secret), "{secret} leaked: {text}");
        }
        assert!(text.starts_with("pkg.DbError: connect failed File \"x.py\", line 3 "));
        assert!(text.contains("db.example/x"));
        assert!(text.ends_with(" ok"));
        assert_eq!(
            redact_failure("pkg.DbError", &text["pkg.DbError: ".len()..]),
            text
        );
    }

    #[test]
    fn spaced_and_json_keys_redact_the_following_value() {
        for (input, leak) in [
            ("password = hunter2", "hunter2"),
            ("{\"api_key\": \"zz9\"}", "zz9"),
            ("secret: topsecret", "topsecret"),
            ("COOKIE=a1", "a1"),
        ] {
            let text = redact_failure("E", input);
            assert!(!text.contains(leak), "{input} -> {text}");
            assert!(text.contains(REDACTED), "{input} -> {text}");
        }
        assert_eq!(
            redact_failure("ValueError", "bad value 3"),
            "ValueError: bad value 3"
        );
        assert_eq!(redact_failure("<lambda>", "x"), "Error: x");
        // A class named after a credential is not kept.
        for class in [
            "G1KEY7c4e9a2f1b8d6e3a5c0f9b2d4e7a1c8f3b6",
            "pkg.AKIAIOSFODNN7EXAMPLE",
        ] {
            let text = redact_failure(class, "x");
            assert_eq!(text, "Error: x");
            assert_eq!(redact_failure("Error", &text["Error: ".len()..]), text);
        }
    }

    #[test]
    fn long_text_is_cut_on_a_character_boundary() {
        let text = redact_failure("E", &"é".repeat(MAX_FAILURE_INPUT_BYTES));
        assert!(text.len() <= MAX_FAILURE_MESSAGE_BYTES);
        assert!(text.ends_with(TRUNCATED));
        assert!(valid_failure_message(&text));
        let hidden = redact_failure("E", "a\u{202e}b\tc\r\nd\u{0}e");
        assert_eq!(hidden, "E: a b c d e");
    }

    #[test]
    fn reports_and_hosts_are_bounded() {
        assert!(AttemptReport::default().is_valid());
        let report = AttemptReport {
            started_at_ms: Some(5),
            finished_at_ms: Some(4),
            ..AttemptReport::default()
        };
        assert!(!report.is_valid());
        assert!(
            !AttemptReport {
                failure_message: Some("a\nb".into()),
                ..AttemptReport::default()
            }
            .is_valid()
        );
        assert!(WorkerSlot::new(1, 2).is_some());
        assert!(WorkerSlot::new(2, 2).is_none());
        assert!(WorkerSlot::new(0, MAX_WORKER_SLOTS + 1).is_none());
        assert!(valid_node("node-1.example"));
        assert!(!valid_node("user@host"));
        assert!(!valid_node(""));
        assert!(WorkerHost::detect().is_valid());
    }

    #[test]
    fn native_states_map_once() {
        assert_eq!(
            AttemptStatus::from_native("dispatch", None),
            Some(AttemptStatus::Running)
        );
        assert_eq!(
            AttemptStatus::from_native("complete", Some(false)),
            Some(AttemptStatus::Failed)
        );
        assert_eq!(
            AttemptStatus::from_native("retry_failed", None),
            Some(AttemptStatus::RetryScheduled)
        );
        assert_eq!(AttemptStatus::from_native("accepted", None), None);
        assert_eq!(AttemptStatus::from_native("other", None), None);
    }
}
