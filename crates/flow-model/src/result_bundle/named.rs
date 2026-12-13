//! Opt-in model for a complete set of required ordinary managed return slots.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use super::*;
use crate::{
    ordinary_object::{CodecId, MAX_OBJECT_BYTES, ObjectCodec},
    workflow::partitions::ports::{PortKind, TaskOwner, TaskPort},
};

const CONTRACT_FORMAT: &str = "named-return-contract-v1";
const KIND: &str = "named_artifacts";
const MAX_SLOTS: usize = 64;
const TASK_LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 16,
    ..WIRE
};
const SLOT_LIMITS: Limits = Limits { bytes: 64, ..WIRE };
const CONTRACT_LIMITS: Limits = Limits {
    bytes: 32 * 1024,
    ..WIRE
};
const INVALID_CONTRACT: Error = Error("INVALID_NAMED_RETURN_CONTRACT");
const MISMATCH: Error = Error("NAMED_RETURN_MISMATCH");

/// One task's retained required named slots, with one existing codec pin per
/// slot. The separate single-return contract still uses `ObjectPlan` v1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedReturnContract {
    task: TaskOwner,
    slots: BTreeMap<String, ObjectCodec>,
    canonical: Vec<u8>,
}

impl NamedReturnContract {
    /// The bounded built-in codec profile used by the stock local named runtime.
    pub fn is_builtin_pair(slots: &BTreeMap<String, ObjectCodec>) -> bool {
        slots.len() == 2
            && slots.values().all(|codec| {
                matches!(codec.id, CodecId::Json | CodecId::Pickle) && codec.is_valid()
            })
            && slots.values().map(|codec| codec.max_bytes).sum::<u64>() <= MAX_OBJECT_BYTES
    }

    pub fn new(task: TaskOwner, slots: Vec<(String, ObjectCodec)>) -> Result<Self, Error> {
        // An existing shared owner may have been constructed with looser limits.
        let task = named_task(task.definition_id(), task.task_path())?;
        let slots = slot_map(&task, slots)?;
        if !slots.values().all(ObjectCodec::is_valid) {
            return Err(INVALID_CONTRACT);
        }
        let canonical = identity::canonical(
            &json!({"format": CONTRACT_FORMAT, "task": task, "slots": slots}),
            CONTRACT_LIMITS,
        )?;
        Ok(Self {
            task,
            slots,
            canonical,
        })
    }

    pub fn parse(raw: &[u8]) -> Result<Self, Error> {
        let wire = json::parse(raw, CONTRACT_LIMITS)?;
        fields(&wire, &["format", "task", "slots"])?;
        if text(&wire, "format")? != CONTRACT_FORMAT {
            return Err(INVALID_CONTRACT);
        }
        Self::new(
            parse_task(&wire["task"])?,
            parse_slots(&wire["slots"], |value| {
                ObjectCodec::deserialize(value).map_err(|_| INVALID_CONTRACT)
            })?,
        )
    }

    pub fn task(&self) -> &TaskOwner {
        &self.task
    }

    pub fn slots(&self) -> &BTreeMap<String, ObjectCodec> {
        &self.slots
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(self.canonical_bytes())
    }

    /// Compare exact task, retained pin, complete required slot set and each
    /// slot's size ceiling. This is also suitable for passive metadata checks.
    pub fn validate_bundle(&self, bundle: &NamedReturnBundle) -> Result<(), Error> {
        self.validate_proposal(bundle.proposal())
    }

    /// Resolve only the exact named producer port from a complete bundle.
    /// The caller must authenticate that the bundle belongs to the pinned
    /// producer invocation and authorized receipt before using this metadata.
    pub fn resolve_port<'a>(
        &'a self,
        bundle: &'a NamedReturnBundle,
        upstream: &TaskPort,
    ) -> Result<(&'a ObjectCodec, &'a ArtifactRef), Error> {
        self.validate_bundle(bundle)?;
        let name = self.slot_name(upstream)?;
        self.slots
            .get(name)
            .zip(bundle.proposal().slots.get(name))
            .ok_or(MISMATCH)
    }

    fn slot_name<'a>(&self, port: &'a TaskPort) -> Result<&'a str, Error> {
        if port.kind() != PortKind::NamedOutput || port.owner() != &self.task {
            return Err(MISMATCH);
        }
        Ok(port.name())
    }

    fn validate_proposal(&self, proposal: &NamedReturns) -> Result<(), Error> {
        if proposal.task != self.task
            || proposal.contract != self.digest()
            || proposal.slots.len() != self.slots.len()
            || !self.slots.iter().all(|(name, codec)| {
                proposal
                    .slots
                    .get(name)
                    .is_some_and(|artifact| artifact.byte_count() <= codec.max_bytes)
            })
        {
            return Err(MISMATCH);
        }
        Ok(())
    }

    /// Compare the full proposal to independently verified, slot-keyed exact
    /// references in one operation. This neither verifies bytes nor authorizes
    /// acceptance. The caller must authenticate the workspace, native fence
    /// and invocation contract separately, and supply actual verification results.
    pub fn match_verified(
        &self,
        bundle: &NamedReturnBundle,
        verified: &[(&TaskPort, &ArtifactRef)],
    ) -> Result<(), Error> {
        self.validate_bundle(bundle)?;
        let slots = &bundle.proposal().slots;
        if slots.len() != verified.len() {
            return Err(MISMATCH);
        }
        let mut seen = BTreeSet::new();
        for (port, reference) in verified {
            let name = self.slot_name(port)?;
            if slots.get(name) != Some(*reference) || !seen.insert(name) {
                return Err(MISMATCH);
            }
        }
        Ok(())
    }
}

/// Typed terminal proposal only; it contains no asset or check evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedReturns {
    task: TaskOwner,
    contract: String,
    slots: BTreeMap<String, ArtifactRef>,
}

impl NamedReturns {
    pub fn task(&self) -> &TaskOwner {
        &self.task
    }

    pub fn slots(&self) -> &BTreeMap<String, ArtifactRef> {
        &self.slots
    }
}

/// The ordinary `ResultBundle` envelope, with an opt-in proposal type so
/// existing native routes cannot consume it before their contract join.
pub type NamedReturnBundle = ResultBundle<NamedReturns>;

impl ResultBundle<NamedReturns> {
    pub fn new_named(
        workspace: &str,
        contract: &NamedReturnContract,
        slots: Vec<(String, ArtifactRef)>,
    ) -> Result<Self, Error> {
        Self::from_named(
            workspace,
            contract,
            NamedReturns {
                task: contract.task.clone(),
                contract: contract.digest(),
                slots: slot_map(contract.task(), slots)?,
            },
        )
    }

    /// Both the ordinary envelope and the pinned complete slot set must match.
    pub fn parse_named(raw: &[u8], contract: &NamedReturnContract) -> Result<Self, Error> {
        let wire = json::parse(raw, WIRE)?;
        fields(&wire, SUCCESS_FIELDS)?;
        if text(&wire, "format")? != FORMAT
            || text(&wire, "status")? != "SUCCEEDED"
            || !empty_array(&wire["outputs"])
            || !empty_array(&wire["checks"])
        {
            return Err(INVALID);
        }
        let returned = &wire["returned"];
        fields(returned, &["kind", "task", "contract", "slots"])?;
        if text(returned, "kind")? != KIND {
            return Err(INVALID);
        }
        let task = parse_task(&returned["task"])?;
        let slots = slot_map(
            &task,
            parse_slots(&returned["slots"], ArtifactRef::parse_value)?,
        )?;
        Self::from_named(
            text(&wire, "workspace")?,
            contract,
            NamedReturns {
                task,
                contract: text(returned, "contract")?.to_owned(),
                slots,
            },
        )
    }

    fn from_named(
        workspace: &str,
        contract: &NamedReturnContract,
        proposal: NamedReturns,
    ) -> Result<Self, Error> {
        if !identity::is_event_id("workspace", workspace) {
            return Err(INVALID);
        }
        contract.validate_proposal(&proposal)?;
        let mut slots = serde_json::Map::new();
        for (name, reference) in &proposal.slots {
            in_workspace(workspace, reference)?;
            slots.insert(name.clone(), reference.to_value());
        }
        let returned = json!({"kind": KIND, "task": proposal.task, "contract": proposal.contract, "slots": slots});
        let wire = success_wire(workspace, returned, &[], &[]);
        Self::from_wire(workspace, proposal, &wire)
    }

    pub fn status(&self) -> OutcomeStatus {
        OutcomeStatus::Succeeded
    }

    pub fn artifacts(&self) -> impl Iterator<Item = &ArtifactRef> {
        self.proposal().slots.values()
    }
}

fn parse_task(value: &Value) -> Result<TaskOwner, Error> {
    fields(value, &["definition_id", "task_path"])?;
    named_task(text(value, "definition_id")?, text(value, "task_path")?)
}

fn named_task(definition_id: &str, task_path: &str) -> Result<TaskOwner, Error> {
    let task = TaskOwner::new(definition_id, task_path, TASK_LIMITS)?;
    if task_path
        .split('/')
        .any(|part| part.len() > SLOT_LIMITS.bytes)
    {
        return Err(RESOURCE_LIMIT);
    }
    Ok(task)
}

fn empty_array(value: &Value) -> bool {
    value.as_array().is_some_and(Vec::is_empty)
}

fn check_slot_count(count: usize) -> Result<(), Error> {
    match count {
        0 => Err(MISMATCH),
        1..=MAX_SLOTS => Ok(()),
        _ => Err(RESOURCE_LIMIT),
    }
}

fn parse_slots<T>(
    value: &Value,
    decode: impl Fn(&Value) -> Result<T, Error>,
) -> Result<Vec<(String, T)>, Error> {
    let object = value.as_object().ok_or(INVALID)?;
    check_slot_count(object.len())?;
    object
        .iter()
        .map(|(name, value)| Ok((name.clone(), decode(value)?)))
        .collect()
}

fn slot_map<T>(task: &TaskOwner, slots: Vec<(String, T)>) -> Result<BTreeMap<String, T>, Error> {
    check_slot_count(slots.len())?;
    let mut map = BTreeMap::new();
    for (name, value) in slots {
        TaskPort::named_output(task, &name, SLOT_LIMITS)?;
        if map.insert(name, value).is_some() {
            return Err(Error("DUPLICATE_NAMED_RETURN_SLOT"));
        }
    }
    Ok(map)
}
