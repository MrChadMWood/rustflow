//! Backend-neutral data and bounds for native trigger progress.

use crate::native_task::valid_key;
use std::{collections::HashSet, fmt};

pub const MAX_TRIGGER_CURSOR_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUEST_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUESTS: usize = 64;

/// A bounded catalog cut for one ordinary task, with no resources or custom
/// capabilities. Only the catalog authority may publish it to a backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogTaskCut {
    pub task: String,
    pub definition: String,
    pub inputs: String,
    pub output_contract: String,
}

const CATALOG_REQUEST_PREFIX: &[u8] = b"rustflow/catalog-task/v1\0";

impl CatalogTaskCut {
    pub fn digest(&self) -> Option<String> {
        use crate::native_task::valid_digest;
        if !valid_key(&self.task)
            || ![&self.definition, &self.inputs, &self.output_contract]
                .into_iter()
                .all(|pin| valid_digest(pin))
        {
            return None;
        }
        Some(crate::identity::blob_digest(
            format!(
                "rustflow/catalog-task-cut/v1\0{}\0{}\0{}\0{}",
                self.task, self.definition, self.inputs, self.output_contract
            )
            .as_bytes(),
        ))
    }

    pub fn invocation(&self, run: &str) -> Option<crate::native_task::Invocation> {
        use crate::native_task::{Invocation, InvocationId, LossPolicy};
        let revision = self.digest()?;
        Some(Invocation {
            id: InvocationId {
                run: run.into(),
                revision,
                task: self.task.clone(),
            },
            definition: self.definition.clone(),
            inputs: self.inputs.clone(),
            output_contract: self.output_contract.clone(),
            loss_policy: LossPolicy::Hold,
        })
    }
}

impl TriggerRequest {
    /// Typed intent for exactly one immutable cut; no fallback to "latest".
    pub fn for_catalog_task(key: &str, cut: &CatalogTaskCut) -> Option<Self> {
        Self::for_catalog_cut(key, &cut.digest()?)
    }

    /// Build an intent from an already pinned cut digest. Does not prove that
    /// the cut has been published or authorize it for execution.
    pub fn for_catalog_cut(key: &str, digest: &str) -> Option<Self> {
        if !valid_key(key) || !crate::native_task::valid_digest(digest) {
            return None;
        }
        let mut payload = CATALOG_REQUEST_PREFIX.to_vec();
        payload.extend_from_slice(digest.as_bytes());
        Some(Self {
            key: key.into(),
            payload,
        })
    }

    /// `Err` denotes a malformed reserved envelope; `Ok(None)` is opaque legacy intent.
    pub fn catalog_cut(&self) -> Result<Option<&str>, crate::native_task::Rejection> {
        let Some(bytes) = self.payload.strip_prefix(CATALOG_REQUEST_PREFIX) else {
            return Ok(None);
        };
        let digest = std::str::from_utf8(bytes)
            .ok()
            .filter(|pin| crate::native_task::valid_digest(pin))
            .ok_or(crate::native_task::Rejection::Invalid)?;
        Ok(Some(digest))
    }
}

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
        valid_key(&self.key)
            && (1..=MAX_TRIGGER_REQUEST_BYTES).contains(&self.payload.len())
            && self.catalog_cut().is_ok()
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
    fn catalog_request_pins_all_task_fields_and_reserves_wire_prefix() {
        let cut = CatalogTaskCut {
            task: "sync".into(),
            definition: crate::identity::blob_digest(b"definition"),
            inputs: crate::identity::blob_digest(b"input"),
            output_contract: crate::identity::blob_digest(b"output"),
        };
        let original = TriggerRequest::for_catalog_task("request", &cut).unwrap();
        let derived = cut.invocation("run").unwrap();
        assert_eq!(
            original.catalog_cut().unwrap(),
            Some(derived.id.revision.as_str())
        );
        let mut other = cut.clone();
        other.inputs = crate::identity::blob_digest(b"other");
        assert_ne!(
            original,
            TriggerRequest::for_catalog_task("request", &other).unwrap()
        );
        let mut broken = original.clone();
        broken.payload.push(0);
        assert!(!broken.is_valid());
        assert!(broken.catalog_cut().is_err());
    }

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
