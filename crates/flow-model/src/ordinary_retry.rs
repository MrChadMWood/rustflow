//! Bounded scheduling policy for an explicitly classified ordinary failure.

use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryBackoff {
    #[default]
    Fixed,
    Exponential,
}

fn one() -> u8 {
    1
}

fn is_one(value: &u8) -> bool {
    *value == 1
}

fn is_fixed(value: &RetryBackoff) -> bool {
    *value == RetryBackoff::Fixed
}

/// Presence opts in to scheduled retries, not to retry after lease loss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub delay_ms: u32,
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub max_retries: u8,
    #[serde(default, skip_serializing_if = "is_fixed")]
    pub backoff: RetryBackoff,
}

impl RetryPolicy {
    pub const fn fixed(delay_ms: u32) -> Self {
        Self {
            delay_ms,
            max_retries: 1,
            backoff: RetryBackoff::Fixed,
        }
    }

    pub fn is_extended(&self) -> bool {
        self.max_retries != 1 || self.backoff != RetryBackoff::Fixed
    }

    pub fn is_valid(&self) -> bool {
        (1..=60_000).contains(&self.delay_ms) && (1..=3).contains(&self.max_retries)
    }

    /// Earliest retry time in Unix epoch milliseconds, using the store's time
    /// at scheduling. Refuses invalid policies, nonpositive times and overflow.
    pub fn eligible_after(&self, now_ms: i64) -> Option<i64> {
        self.eligible_for_retry(now_ms, 1)
    }

    /// Use a one-based retry ordinal (the epoch of the failed attempt).
    pub fn eligible_for_retry(&self, now_ms: i64, ordinal: i64) -> Option<i64> {
        if now_ms <= 0 || !self.is_valid() || !(1..=i64::from(self.max_retries)).contains(&ordinal)
        {
            return None;
        }
        let delay = match self.backoff {
            RetryBackoff::Fixed => self.delay_ms,
            RetryBackoff::Exponential => (self.delay_ms << (ordinal - 1)).min(60_000),
        };
        now_ms.checked_add(i64::from(delay))
    }
}
