//! Exact native outcome membership and immutable archive pins.

use crate::{
    identity::blob_digest,
    native_task::{Deployment, InvocationId, MAX_DISCOVERY_PAGE, valid_digest, valid_key},
};
use serde::{Deserialize, Serialize};

pub const BATCH_FORMAT: &str = "rustflow.native-outcome-batch.v1";
pub const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
pub const MAX_PARQUET_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPin {
    pub path: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OutcomeEvent {
    pub event_id: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    pub succeeded: bool,
    pub outcome_digest: String,
}

impl OutcomeEvent {
    pub fn is_valid(&self) -> bool {
        valid_key(&self.event_id)
            && self.invocation.is_valid()
            && self.epoch > 0
            && valid_digest(&self.outcome_digest)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutcomeBatch {
    pub batch_id: String,
    /// Authority at reservation, retained across an inactive restore.
    pub source: Deployment,
    pub events: Vec<OutcomeEvent>,
    pub manifest: Option<ObjectPin>,
}

impl OutcomeBatch {
    pub fn member_ids(&self) -> Vec<String> {
        self.events
            .iter()
            .map(|event| event.event_id.clone())
            .collect()
    }

    pub fn identity(source: &Deployment, events: &[OutcomeEvent]) -> Option<String> {
        if events.len() > MAX_DISCOVERY_PAGE as usize
            || events.iter().any(|event| !event.is_valid())
        {
            return None;
        }
        batch_identity(
            &source.namespace,
            &source.incarnation,
            events.iter().map(|e| e.event_id.as_str()),
        )
    }

    pub fn manifest_path(batch_id: &str) -> Option<String> {
        valid_digest(batch_id).then(|| format!("batch-{}.json", &batch_id[7..]))
    }

    pub fn is_valid(&self) -> bool {
        Self::identity(&self.source, &self.events).as_ref() == Some(&self.batch_id)
            && self.manifest.as_ref().is_none_or(|pin| {
                valid_digest(&pin.sha256)
                    && (1..=MAX_MANIFEST_BYTES).contains(&pin.size)
                    && Self::manifest_path(&self.batch_id).as_ref() == Some(&pin.path)
            })
    }
}

fn batch_identity<'a>(
    namespace: &'a str,
    incarnation: &'a str,
    ids: impl ExactSizeIterator<Item = &'a str>,
) -> Option<String> {
    if !(1..=MAX_DISCOVERY_PAGE as usize).contains(&ids.len()) {
        return None;
    }
    let mut bytes = b"rustflow/native/outcome-batch/v1\0".to_vec();
    let mut previous = "";
    for (i, key) in [namespace, incarnation].into_iter().chain(ids).enumerate() {
        if !valid_key(key) || (i > 2 && key <= previous) {
            return None;
        }
        previous = key;
        bytes.extend_from_slice(&u16::try_from(key.len()).ok()?.to_be_bytes());
        bytes.extend_from_slice(key.as_bytes());
    }
    Some(blob_digest(&bytes))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchManifest {
    pub format: String,
    pub batch_id: String,
    pub namespace: String,
    pub reserved_incarnation: String,
    pub member_ids: Vec<String>,
    pub parquet: ObjectPin,
}

impl BatchManifest {
    /// Decode a manifest from a pinned snapshot-generation reference.
    /// The caller must enforce a bounded read before supplying the bytes.
    pub fn decode_pinned(pin: &ObjectPin, bytes: &[u8]) -> Option<Self> {
        if bytes.len() as u64 != pin.size
            || !(1..=MAX_MANIFEST_BYTES).contains(&pin.size)
            || blob_digest(bytes) != pin.sha256
        {
            return None;
        }
        let manifest: Self = serde_json::from_slice(bytes).ok()?;
        (manifest.is_valid()
            && OutcomeBatch::manifest_path(&manifest.batch_id).as_ref() == Some(&pin.path))
        .then_some(manifest)
    }

    pub fn parquet_path(digest: &str) -> Option<String> {
        valid_digest(digest).then(|| format!("outcomes-{}.parquet", &digest[7..]))
    }

    pub fn matches(&self, batch: &OutcomeBatch) -> bool {
        self.is_valid()
            && self.batch_id == batch.batch_id
            && self.namespace == batch.source.namespace
            && self.reserved_incarnation == batch.source.incarnation
            && self
                .member_ids
                .iter()
                .map(String::as_str)
                .eq(batch.events.iter().map(|e| e.event_id.as_str()))
    }

    /// Validate a manifest independently of the SQL database. A static reader
    /// must also verify the exact bytes against the manifest's parent pin.
    pub fn is_valid(&self) -> bool {
        self.format == BATCH_FORMAT
            && batch_identity(
                &self.namespace,
                &self.reserved_incarnation,
                self.member_ids.iter().map(String::as_str),
            )
            .as_ref()
                == Some(&self.batch_id)
            && (1..=MAX_PARQUET_BYTES).contains(&self.parquet.size)
            && Self::parquet_path(&self.parquet.sha256).as_ref() == Some(&self.parquet.path)
    }
}
