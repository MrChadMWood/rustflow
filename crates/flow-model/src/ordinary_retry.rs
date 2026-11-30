//! Fixed-delay policy for an explicitly classified ordinary task failure.

use serde::{Deserialize, Serialize};

/// Presence opts in to exactly one retry. This is not a lease-loss policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    pub delay_ms: u32,
}

impl RetryPolicy {
    pub fn is_valid(&self) -> bool {
        (1..=60_000).contains(&self.delay_ms)
    }

    /// Earliest retry time in Unix epoch milliseconds, using the store's time
    /// at scheduling. Refuses invalid policies, nonpositive times and overflow.
    pub fn eligible_after(&self, now_ms: i64) -> Option<i64> {
        if now_ms <= 0 || !self.is_valid() {
            return None;
        }
        now_ms.checked_add(i64::from(self.delay_ms))
    }
}
