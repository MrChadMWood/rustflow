//! Stable protected-dispatch bindings and separate write-exclusion predicates.
//! No evidence, persistence, dispatch, or repeat authority is established here.

use crate::{Error, asset::content_ref, native_task::valid_key};
use std::num::NonZeroU64;

pub const MAX_APPLICATIONS: usize = 256;
pub const MAX_WRITE_SCOPES: usize = 256;

/// A bounded control-plane identifier, never a credential or location URL.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct StableKey(String);

impl StableKey {
    pub fn new(value: &str) -> Result<Self, Error> {
        if !valid_key(value) {
            return Err(Error("INVALID_PROTECTED_KEY"));
        }
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OperationBinding {
    /// Stable coordination namespace, NOT the deployment incarnation.
    pub namespace: StableKey,
    /// Canonical business operation ID within the namespace, not a dispatch ID.
    pub operation: StableKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum InputVersionKind {
    AcceptedBatch,
    Materialization,
}

/// Reference to one exact accepted input record, not to mutable data or a head.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExactInputVersion {
    kind: InputVersionKind,
    id: StableKey,
}

impl ExactInputVersion {
    pub fn new(kind: InputVersionKind, id: &str) -> Result<Self, Error> {
        if kind == InputVersionKind::Materialization {
            content_ref(id, "materialization")?;
        }
        Ok(Self {
            kind,
            id: StableKey::new(id)?,
        })
    }

    pub fn kind(&self) -> InputVersionKind {
        self.kind
    }

    pub fn id(&self) -> &StableKey {
        &self.id
    }
}

/// Independent of the destination operation and of the other group members.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ApplicationBinding {
    pub namespace: StableKey,
    /// Stable logical consumer/target, not a task, package, or worker ID.
    pub consumer: StableKey,
    /// An already-authorized consumer/target reprocessing generation, not a lease,
    /// resource fence, definition revision or repeat permit. This model cannot
    /// validate who was entitled to change it.
    pub processing_generation: NonZeroU64,
    pub input: ExactInputVersion,
}

impl ApplicationBinding {
    /// Stable storage identity independent of operation, run and attempt.
    pub fn digest(&self) -> String {
        let kind = match self.input.kind() {
            InputVersionKind::AcceptedBatch => "batch",
            InputVersionKind::Materialization => "materialization",
        };
        crate::identity::blob_digest(
            format!(
                "rustflow/protected-application/v1\0{}\0{}\0{}\0{kind}\0{}",
                self.namespace.as_str(),
                self.consumer.as_str(),
                self.processing_generation,
                self.input.id().as_str()
            )
            .as_bytes(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum WriteScope {
    Asset {
        asset: StableKey,
        /// None covers the whole asset; Some is a stable partition identity.
        partition: Option<StableKey>,
    },
    Resource(StableKey),
}

impl WriteScope {
    fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Asset { asset, partition },
                Self::Asset {
                    asset: other_asset,
                    partition: other_partition,
                },
            ) => {
                asset == other_asset
                    && (partition.is_none()
                        || other_partition.is_none()
                        || partition == other_partition)
            }
            (Self::Resource(id), Self::Resource(other_id)) => id == other_id,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteSet {
    namespace: StableKey,
    scopes: Vec<WriteScope>,
}

impl WriteSet {
    pub fn new(namespace: StableKey, scopes: &[WriteScope]) -> Result<Self, Error> {
        Ok(Self {
            namespace,
            scopes: bounded_set(scopes, MAX_WRITE_SCOPES)?,
        })
    }

    pub fn namespace(&self) -> &StableKey {
        &self.namespace
    }

    pub fn scopes(&self) -> &[WriteScope] {
        &self.scopes
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        self.namespace == other.namespace
            && self
                .scopes
                .iter()
                .any(|scope| other.scopes.iter().any(|other| scope.overlaps(other)))
    }
}

/// Complete declared write set and repeat-prevention bindings for one indivisible
/// invocation under operation-scoped protection. No subset is implicitly admitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectedAdmission {
    operation: OperationBinding,
    applications: Vec<ApplicationBinding>,
    writes: WriteSet,
}

impl ProtectedAdmission {
    pub fn new(
        operation: OperationBinding,
        applications: &[ApplicationBinding],
        writes: WriteSet,
    ) -> Result<Self, Error> {
        let applications = bounded_set(applications, MAX_APPLICATIONS)?;
        if writes.scopes.is_empty() {
            return Err(Error("MISSING_PROTECTED_WRITE_SCOPES"));
        }
        if writes.namespace != operation.namespace
            || applications
                .iter()
                .any(|app| app.namespace != operation.namespace)
        {
            return Err(Error("PROTECTED_NAMESPACE_MISMATCH"));
        }
        Ok(Self {
            operation,
            applications,
            writes,
        })
    }

    pub fn operation(&self) -> &OperationBinding {
        &self.operation
    }

    pub fn applications(&self) -> &[ApplicationBinding] {
        &self.applications
    }

    pub fn writes(&self) -> &WriteSet {
        &self.writes
    }

    /// Canonical native storage pin; the write declaration is stored separately.
    pub fn binding_pin(&self) -> String {
        binding_pin(&self.operation, &self.applications)
    }

    /// Compare a candidate to a prior admission whose bindings still block
    /// repeat. The caller must also check write exclusion. No match against one
    /// record is not an admission decision.
    pub fn repeat_conflict(&self, prior: &Self) -> Option<RepeatConflict> {
        if self.operation == prior.operation {
            Some(RepeatConflict::Operation)
        } else if self
            .applications
            .iter()
            .any(|app| prior.applications.binary_search(app).is_ok())
        {
            Some(RepeatConflict::Application)
        } else {
            None
        }
    }

    /// Check even for writers that do not request protected admission. Releasing
    /// exclusion has no effect on the separate retained bindings.
    pub fn blocks_writes(&self, exclusion: WriteExclusion, candidate: &WriteSet) -> bool {
        exclusion == WriteExclusion::Held && self.writes.overlaps(candidate)
    }
}

pub(crate) fn binding_pin(
    operation: &OperationBinding,
    applications: &[ApplicationBinding],
) -> String {
    let mut keys: Vec<_> = applications
        .iter()
        .map(ApplicationBinding::digest)
        .collect();
    keys.sort_unstable();
    serde_json::to_string(&(
        operation.namespace.as_str(),
        operation.operation.as_str(),
        keys,
    ))
    .expect("bounded serializable protected admission keys")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatConflict {
    Operation,
    Application,
}

/// View of a prior admission's recorded exclusion, not a recovery event. There
/// is no timeout and no transition based on retry policy, lease or placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteExclusion {
    Held,
    Released,
}

fn bounded_set<T: Clone + Ord>(items: &[T], limit: usize) -> Result<Vec<T>, Error> {
    if items.len() > limit {
        return Err(Error("PROTECTED_SET_LIMIT"));
    }
    let mut sorted = items.to_vec();
    sorted.sort_unstable();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error("DUPLICATE_PROTECTED_BINDING"));
    }
    Ok(sorted)
}
