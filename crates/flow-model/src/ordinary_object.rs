//! Retained decoder contracts for ordinary managed Python returns.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::identity::BlobHasher;

pub const DEFAULT_OBJECT_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_OBJECT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodecId {
    Json,
    Pickle,
    Custom,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCodec {
    pub id: CodecId,
    pub version: u32,
    pub max_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
}

impl ObjectCodec {
    pub fn is_valid(&self) -> bool {
        (1..=MAX_OBJECT_BYTES).contains(&self.max_bytes)
            && match self.id {
                CodecId::Custom => {
                    self.version > 0
                        && self.module.as_deref().is_some_and(|name| {
                            name.len() <= 128 && crate::prepared_project::python_module(name)
                        })
                }
                CodecId::Json | CodecId::Pickle => self.version == 1 && self.module.is_none(),
            }
    }
}

/// The graph's shared output contract. Tasks missing from `outputs` use inline
/// scalars. Retain this value alongside its digest, not just the digest.
/// The opt-in per-task [`crate::result_bundle::NamedReturnContract`] reuses
/// `ObjectCodec` but is not admitted by this single-return graph plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPlan {
    pub outputs: BTreeMap<String, ObjectCodec>,
}

impl ObjectPlan {
    pub fn is_builtin_json(&self) -> bool {
        self.is_valid() && self.outputs.values().all(|codec| codec.id == CodecId::Json)
    }

    /// The built-in codecs of the trusted local Python runtime.
    pub fn uses_builtin_codecs(&self) -> bool {
        self.is_valid()
            && self
                .outputs
                .values()
                .all(|codec| matches!(codec.id, CodecId::Json | CodecId::Pickle))
    }

    pub fn is_valid(&self) -> bool {
        (1..=64).contains(&self.outputs.len())
            && self.outputs.iter().all(|(task, codec)| {
                task.len() <= 64
                    && !task.contains('.')
                    && crate::prepared_project::python_module(task)
                    && codec.is_valid()
            })
    }

    pub fn digest(&self) -> String {
        // Struct field order and BTreeMap ordering define this v1 encoding.
        let mut bytes = b"rustflow/local-preview/object-plan/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, self).expect("ordinary object plan JSON");
        crate::identity::blob_digest(&bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectFailure {
    InputRead,
    Decode,
    Encode,
    OutputWrite,
    SizeLimit,
}

impl ObjectFailure {
    const ALL: [Self; 5] = [
        Self::InputRead,
        Self::Decode,
        Self::Encode,
        Self::OutputWrite,
        Self::SizeLimit,
    ];

    pub fn digest(self) -> String {
        let mut hash = BlobHasher::default();
        hash.update(b"rustflow/local-preview/object-failure/v1\0")
            .expect("bounded tag");
        let code: &[u8] = match self {
            Self::InputRead => b"input_read",
            Self::Decode => b"decode",
            Self::Encode => b"encode",
            Self::OutputWrite => b"output_write",
            Self::SizeLimit => b"size_limit",
        };
        hash.update(code).expect("bounded code");
        hash.finish().0
    }

    pub fn from_digest(digest: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|stage| stage.digest() == digest)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceFailure {
    #[serde(rename = "resource_setup")]
    Setup,
    #[serde(rename = "resource_cleanup")]
    Cleanup,
    #[serde(rename = "resource_setup_and_cleanup")]
    SetupAndCleanup,
}

impl ResourceFailure {
    pub const ALL: [Self; 3] = [Self::Setup, Self::Cleanup, Self::SetupAndCleanup];

    pub fn digest(self) -> String {
        let code = match self {
            Self::Setup => "setup",
            Self::Cleanup => "cleanup",
            Self::SetupAndCleanup => "setup-and-cleanup",
        };
        crate::identity::blob_digest(
            format!("rustflow/local-preview/resource-failure/v1\0{code}").as_bytes(),
        )
    }

    pub fn from_digest(digest: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|stage| stage.digest() == digest)
    }
}

/// The narrow, redacted stage of a definitive ordinary-attempt failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AttemptFailure {
    Object(ObjectFailure),
    Resource(ResourceFailure),
}

impl AttemptFailure {
    pub fn digest(self) -> String {
        match self {
            Self::Object(stage) => stage.digest(),
            Self::Resource(stage) => stage.digest(),
        }
    }
}

impl From<ObjectFailure> for AttemptFailure {
    fn from(stage: ObjectFailure) -> Self {
        Self::Object(stage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_descriptor_pins_format_module_and_limit() {
        let plan = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id: CodecId::Custom,
                    version: 2,
                    max_bytes: DEFAULT_OBJECT_BYTES,
                    module: Some("project.codec".into()),
                },
            )]),
        };
        assert!(plan.is_valid());
        let roundtrip: ObjectPlan =
            serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
        assert_eq!(roundtrip.digest(), plan.digest());
        let mut changed = roundtrip;
        changed.outputs.get_mut("producer").unwrap().max_bytes += 1;
        assert_ne!(changed.digest(), plan.digest());
        changed.outputs.get_mut("producer").unwrap().module = None;
        assert!(!changed.is_valid());
    }

    #[test]
    fn object_failure_codes_roundtrip_without_payloads() {
        for stage in ObjectFailure::ALL {
            assert_eq!(ObjectFailure::from_digest(&stage.digest()), Some(stage));
        }
        assert_eq!(
            ObjectFailure::from_digest(&crate::identity::blob_digest(b"unknown")),
            None
        );
    }
}
