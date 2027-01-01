//! Retry policy: classification, backoff, jitter and maximum delay.
//!
//! A retry follows an accepted, classified failure. It is never a response to
//! a lost attempt; that is the loss policy. Counting is in retries: with
//! `max_retries = 2` an invocation runs at most three times because of
//! failures. The chosen next-eligible time is stored on the invocation, so it
//! and the consumed budget survive any restart.

use flow_model::identity::blob_digest;
use flow_model::native_task::valid_key;
use serde::{Deserialize, Serialize};

pub const MAX_RETRIES: u32 = 10_000;
/// Longest configurable delay between attempts: 30 days.
pub const MAX_DELAY_MS: u64 = 30 * 24 * 3_600_000;
pub const MAX_CLASSES: usize = 32;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    #[default]
    Fixed,
    /// The delay doubles with each retry.
    Exponential,
}

/// Which failure classes are retried. A class is the key the worker reports
/// in the completion envelope.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryOn {
    #[default]
    Any,
    Only(Vec<String>),
    Except(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub max_retries: u32,
    pub delay_ms: u64,
    #[serde(default)]
    pub backoff: Backoff,
    /// Cap on the delay after backoff, before jitter.
    #[serde(default)]
    pub max_delay_ms: Option<u64>,
    /// Up to this fraction of the delay, in thousandths, is subtracted.
    #[serde(default)]
    pub jitter_permille: u16,
    #[serde(default)]
    pub retry_on: RetryOn,
    /// Error types, by name, that the executor reports under its retryable
    /// class when the body raises one of them or a subclass (Python's
    /// `retry={"on": [...]}`). Strictly ascending, at most [`MAX_CLASSES`];
    /// empty: only the executor's explicit retry signal. The engine stores
    /// them with the revision and never interprets them: they classify a
    /// failure before it reaches `admits`, and never make a lost attempt a
    /// failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

impl RetryPolicy {
    pub fn fixed(max_retries: u32, delay_ms: u64) -> Self {
        Self {
            max_retries,
            delay_ms,
            backoff: Backoff::Fixed,
            max_delay_ms: None,
            jitter_permille: 0,
            retry_on: RetryOn::Any,
            errors: Vec::new(),
        }
    }

    pub fn is_valid(&self) -> bool {
        let classes = match &self.retry_on {
            RetryOn::Any => &[][..],
            RetryOn::Only(classes) | RetryOn::Except(classes) => classes,
        };
        (1..=MAX_RETRIES).contains(&self.max_retries)
            && self.delay_ms <= MAX_DELAY_MS
            && self.max_delay_ms.is_none_or(|cap| cap <= MAX_DELAY_MS)
            && self.jitter_permille <= 1000
            && classes.len() <= MAX_CLASSES
            && classes.iter().all(|class| valid_key(class))
            && self.errors.len() <= MAX_CLASSES
            && self.errors.iter().all(|name| valid_key(name))
            && self.errors.windows(2).all(|pair| pair[0] < pair[1])
    }

    pub fn admits(&self, class: &str) -> bool {
        match &self.retry_on {
            RetryOn::Any => true,
            RetryOn::Only(classes) => classes.iter().any(|known| known == class),
            RetryOn::Except(classes) => !classes.iter().any(|known| known == class),
        }
    }

    /// Delay before the one-based `ordinal`-th retry, with backoff and cap.
    pub fn delay_ms(&self, ordinal: u32) -> u64 {
        let delay = match self.backoff {
            Backoff::Fixed => self.delay_ms,
            Backoff::Exponential => {
                let doublings = ordinal.saturating_sub(1).min(63);
                self.delay_ms.saturating_mul(1u64 << doublings)
            }
        };
        delay.min(self.max_delay_ms.unwrap_or(MAX_DELAY_MS))
    }

    /// Earliest time of the `ordinal`-th retry, or `None` when the budget is
    /// spent, the class is not retried or the time overflows. `seed` selects
    /// the jitter; the same failed attempt always yields the same time.
    pub fn not_before_ms(&self, now_ms: i64, ordinal: u32, class: &str, seed: &str) -> Option<i64> {
        if ordinal == 0 || ordinal > self.max_retries || !self.admits(class) {
            return None;
        }
        let delay = self.delay_ms(ordinal);
        let span = u128::from(delay) * u128::from(self.jitter_permille) / 1000;
        let reduction = (span * u128::from(jitter_unit(seed))) >> 64;
        now_ms.checked_add(i64::try_from(delay - reduction as u64).ok()?)
    }
}

/// A fraction of 2^64 fixed by the seed.
fn jitter_unit(seed: &str) -> u64 {
    let digest = blob_digest(format!("rustflow/retry-jitter/v1\0{seed}").as_bytes());
    let hex = digest.trim_start_matches("sha256:");
    u64::from_str_radix(&hex[..16], 16).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_cap_and_budget() {
        let mut policy = RetryPolicy::fixed(3, 1_000);
        assert_eq!(policy.not_before_ms(10, 1, "error", "a"), Some(1_010));
        assert_eq!(policy.not_before_ms(10, 3, "error", "a"), Some(1_010));
        assert_eq!(policy.not_before_ms(10, 4, "error", "a"), None);
        assert_eq!(policy.not_before_ms(10, 0, "error", "a"), None);
        policy.backoff = Backoff::Exponential;
        assert_eq!(
            (1..=3).map(|n| policy.delay_ms(n)).collect::<Vec<_>>(),
            [1_000, 2_000, 4_000]
        );
        policy.max_delay_ms = Some(2_500);
        assert_eq!(policy.delay_ms(3), 2_500);
        policy.max_retries = MAX_RETRIES;
        assert_eq!(policy.delay_ms(MAX_RETRIES), 2_500);
        policy.max_delay_ms = None;
        assert_eq!(policy.delay_ms(200), MAX_DELAY_MS);
        assert_eq!(policy.not_before_ms(i64::MAX, 1, "error", "a"), None);
    }

    #[test]
    fn classification_selects_retried_failures() {
        let mut policy = RetryPolicy::fixed(1, 5);
        policy.retry_on = RetryOn::Only(vec!["timeout".into()]);
        assert_eq!(policy.not_before_ms(0, 1, "timeout", "a"), Some(5));
        assert_eq!(policy.not_before_ms(0, 1, "error", "a"), None);
        policy.retry_on = RetryOn::Except(vec!["timeout".into()]);
        assert_eq!(policy.not_before_ms(0, 1, "timeout", "a"), None);
        assert_eq!(policy.not_before_ms(0, 1, "error", "a"), Some(5));
        policy.retry_on = RetryOn::Only(vec!["not a key".into()]);
        assert!(!policy.is_valid());
    }

    #[test]
    fn error_names_are_canonical_and_stored_only_when_listed() {
        let mut policy = RetryPolicy::fixed(1, 5);
        let plain = serde_json::to_string(&policy).unwrap();
        assert!(!plain.contains("errors"), "{plain}");
        policy.errors = vec!["TimeoutError".into(), "http.client.HTTPException".into()];
        assert!(policy.is_valid());
        let listed: RetryPolicy =
            serde_json::from_str(&serde_json::to_string(&policy).unwrap()).unwrap();
        assert_eq!(listed, policy);
        assert_eq!(
            serde_json::from_str::<RetryPolicy>(&plain).unwrap().errors,
            Vec::<String>::new()
        );
        policy.errors.reverse();
        assert!(!policy.is_valid(), "names are strictly ascending");
        policy.errors = vec!["A".into(), "A".into()];
        assert!(!policy.is_valid(), "names are distinct");
        policy.errors = vec!["not a name".into()];
        assert!(!policy.is_valid());
        policy.errors = (0..=MAX_CLASSES).map(|n| format!("E{n:02}")).collect();
        assert!(!policy.is_valid());
    }

    #[test]
    fn jitter_is_bounded_and_fixed_by_its_seed() {
        let mut policy = RetryPolicy::fixed(1, 10_000);
        policy.jitter_permille = 250;
        let mut seen = std::collections::BTreeSet::new();
        for seed in 0..200 {
            let seed = seed.to_string();
            let at = policy.not_before_ms(0, 1, "error", &seed).unwrap();
            assert_eq!(policy.not_before_ms(0, 1, "error", &seed), Some(at));
            assert!((7_500..=10_000).contains(&at), "{at}");
            seen.insert(at);
        }
        assert!(seen.len() > 150, "jitter must spread: {}", seen.len());
        policy.jitter_permille = 1001;
        assert!(!policy.is_valid());
    }
}
