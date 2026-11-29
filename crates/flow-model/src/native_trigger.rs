//! Backend-neutral data and bounds for native trigger progress.

use crate::native_task::valid_key;
use std::{collections::HashSet, fmt};

pub const MAX_TRIGGER_CURSOR_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUEST_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUESTS: usize = 64;

#[derive(Clone, PartialEq, Eq, Default)]
pub struct TriggerCursor {
    pub revision: i64,
    /// Opaque, secret-free bytes; the initial cursor is empty at revision zero.
    pub value: Vec<u8>,
}

impl fmt::Debug for TriggerCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TriggerCursor")
            .field("revision", &self.revision)
            .field("value_bytes", &self.value.len())
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TriggerRequest {
    pub key: String,
    /// Exact, secret-free intent bytes. Never store credentials or signed URLs.
    pub payload: Vec<u8>,
}

/// The immutable logical run for one accepted request, not a task plan or an ACK.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRun {
    pub id: String,
    pub trigger: String,
    pub request: TriggerRequest,
}

impl TriggerRequest {
    pub fn is_valid(&self) -> bool {
        valid_key(&self.key) && (1..=MAX_TRIGGER_REQUEST_BYTES).contains(&self.payload.len())
    }
}

impl fmt::Debug for TriggerRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TriggerRequest")
            .field("payload_bytes", &self.payload.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct TriggerEvaluation {
    pub trigger: String,
    pub id: String,
    pub expected_revision: i64,
    pub next_cursor: Vec<u8>,
    /// The order is part of exact replay; keys must be unique in an evaluation.
    pub requests: Vec<TriggerRequest>,
}

impl TriggerEvaluation {
    /// Validate shape and compute the next revision before taking a writer lock.
    /// Does not authorize an evaluation or its request payloads.
    pub fn validated_next_revision(&self) -> Option<i64> {
        if self.expected_revision < 0
            || !valid_key(&self.trigger)
            || !valid_key(&self.id)
            || self.next_cursor.len() > MAX_TRIGGER_CURSOR_BYTES
            || self.requests.len() > MAX_TRIGGER_REQUESTS
        {
            return None;
        }
        let mut keys = HashSet::with_capacity(self.requests.len());
        if self
            .requests
            .iter()
            .any(|request| !request.is_valid() || !keys.insert(&request.key))
        {
            return None;
        }
        self.expected_revision.checked_add(1)
    }
}

impl fmt::Debug for TriggerEvaluation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TriggerEvaluation")
            .field("expected_revision", &self.expected_revision)
            .field("cursor_bytes", &self.next_cursor.len())
            .field("requests", &self.requests.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_duplicate_keys_and_unrepresentable_revisions_without_logging_payloads() {
        let request = TriggerRequest {
            key: "orders".into(),
            payload: vec![79, 222, 17],
        };
        let mut evaluation = TriggerEvaluation {
            trigger: "sensor".into(),
            id: "first".into(),
            expected_revision: 0,
            next_cursor: vec![222, 17, 79],
            requests: vec![request.clone()],
        };
        assert_eq!(evaluation.validated_next_revision(), Some(1));
        assert!(!format!("{evaluation:?}{request:?}").contains("222"));
        evaluation.requests.push(request);
        assert_eq!(evaluation.validated_next_revision(), None);
        evaluation.requests.clear();
        evaluation.expected_revision = i64::MAX;
        assert_eq!(evaluation.validated_next_revision(), None);
    }
}
