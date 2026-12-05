//! Canonical native input pins, not an admission token or a caller decoder.
use super::{Domain, Evidence, PortPlan, PortPlanBasis, Requirements, Selection};
use flow_model::{
    Error, Limits,
    identity::{BlobHasher, CanonicalValue},
    json,
    native_task::{Invocation, InvocationId, valid_digest},
    partition::{PartitionSelection, time::InvocationTimePin},
    workflow::partitions::ports::{
        AssetSlice, MappedPortInput, MaterializationPin, PortCut, TaskOwner, TaskPort,
    },
};
use serde::Serialize;
use std::io::{self, Write};

const FORMAT: &str = "rustflow/exact-port-pins/v1";
const NEW_SUBMISSION_FORMAT: &str = "rustflow/new-submission-port-pins/v1";

/// Read-only access to mapped inputs after exact replay. The caller supplies
/// the expected cut and port configuration independently of the retained bytes.
/// The plan must come from trusted registry and acceptance reads at that cut.
pub struct RetainedMappedInputs<'a> {
    plan: &'a PortPlan<'a>,
    pins: SubmissionPins<'a>,
}

impl std::fmt::Debug for RetainedMappedInputs<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetainedMappedInputs")
            .finish_non_exhaustive()
    }
}

impl<'a> RetainedMappedInputs<'a> {
    pub fn verify(
        plan: &'a PortPlan<'a>,
        expected_cut: PortCut<'_>,
        retained: &[u8],
        limits: Limits,
    ) -> Result<Self, Error> {
        if plan.basis() != PortPlanBasis::AtCut(expected_cut) {
            return Err(Error("MAPPED_INPUT_REPLAY_CUT_MISMATCH"));
        }
        let pins = SubmissionPins::prepare(plan, limits)?;
        pins.verify_retained(retained)?;
        Ok(Self { plan, pins })
    }

    /// The exact canonical pins already compared at the expected cut. This
    /// transports the verified identity to the next handoff without encoding
    /// the plan again; it grants no admission or dispatch authority.
    pub fn submission_pins(&self) -> &SubmissionPins<'a> {
        &self.pins
    }

    /// Select only the configured invocation and mapped input. The existing
    /// requirement type preserves both a proved empty mapping and evidence
    /// missing for a required slice. No further registry or history reads occur.
    pub fn input(
        &self,
        invocation: &InvocationId,
        configured: MappedPortInput<'_>,
    ) -> Result<&'a Requirements<'a>, Error> {
        let mismatch = Error("MAPPED_INPUT_REPLAY_BINDING_MISMATCH");
        let (_, inputs) = self
            .plan
            .batch()
            .iter()
            .zip(self.plan.inputs())
            .find(|(node, _)| node.invocation == invocation)
            .ok_or(mismatch)?;
        let input = inputs
            .iter()
            .find(|input| input.binding.input == configured.input)
            .ok_or(mismatch)?;
        let Selection::Mapped(mapped) = input.binding.selection else {
            return Err(mismatch);
        };
        let actual = mapped.binding();
        if actual.upstream != configured.upstream
            || actual.relation_revision != configured.relation_revision
            || actual.anchors != configured.anchors
        {
            return Err(mismatch);
        }
        Ok(&input.requirements)
    }
}

#[derive(Serialize)]
struct Payload<'a> {
    format: &'static str,
    namespace: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    cut: Option<String>,
    invocations: Vec<Node<'a>>,
}

#[derive(Serialize)]
struct Node<'a> {
    invocation: &'a InvocationId,
    owner: &'a TaskOwner,
    asset_inputs: Vec<Input<'a>>,
    asset_outputs: Vec<Output<'a>>,
}

#[derive(Serialize)]
struct Input<'a> {
    port: &'a TaskPort,
    upstream: &'a TaskPort,
    mapping: Option<Mapping<'a>>,
    selection: InputSelection<'a>,
}

#[derive(Serialize)]
struct Mapping<'a> {
    relation_revision: &'a str,
    anchors: &'a [PartitionSelection],
    source_asset_key_id: &'a str,
    source: DomainPin<'a>,
    target: DomainPin<'a>,
}

#[derive(Serialize)]
struct DomainPin<'a> {
    space_revision_id: &'a str,
    time: Option<&'a InvocationTimePin>,
}

impl<'a> From<Domain<'a>> for DomainPin<'a> {
    fn from(domain: Domain<'a>) -> Self {
        Self {
            space_revision_id: domain.space.id(),
            time: domain.time,
        }
    }
}

#[derive(Serialize)]
struct Output<'a> {
    port: &'a TaskPort,
    slices: &'a [AssetSlice],
}

#[derive(Serialize)]
#[serde(tag = "state", content = "slices", rename_all = "snake_case")]
enum InputSelection<'a> {
    NoDependencies,
    Required(Vec<Requirement<'a>>),
}

#[derive(Serialize)]
struct Requirement<'a> {
    slice: &'a AssetSlice,
    evidence: EvidencePin<'a>,
}

#[derive(Serialize)]
#[serde(tag = "state", content = "pin", rename_all = "snake_case")]
enum EvidencePin<'a> {
    Planned(&'a InvocationId),
    Accepted(&'a MaterializationPin),
    Missing,
}

/// Separately versioned asset pins. The ordinary result's output contract
/// remains in the existing invocation field and is not asset evidence.
pub struct SubmissionPins<'a> {
    bytes: CanonicalValue,
    digest: String,
    namespace: &'a str,
    invocations: Vec<&'a InvocationId>,
}

impl<'a> SubmissionPins<'a> {
    /// Encode only a locally resolved plan. No JSON API may supply a putatively
    /// accepted receipt: reconstruct the plan with the backend's exact lookups.
    pub fn prepare(plan: &'a PortPlan<'a>, limits: Limits) -> Result<Self, Error> {
        limits.validate()?;
        let mut budget = limits.nodes;
        let mut charge = |n| {
            budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        charge(plan.batch.len())?;
        let mut invocations = Vec::with_capacity(plan.batch.len());
        for (node, inputs) in plan.batch.iter().zip(&plan.inputs) {
            charge(node.outputs.len())?;
            charge(inputs.len())?;
            let mut asset_inputs = Vec::with_capacity(inputs.len());
            for input in inputs {
                let mapping = match input.binding.selection {
                    Selection::Exact(_) => None,
                    Selection::Mapped(mapped) => {
                        let binding = mapped.binding();
                        charge(binding.anchors.len())?;
                        let domains = mapped.domains();
                        Some(Mapping {
                            relation_revision: binding.relation_revision,
                            anchors: binding.anchors,
                            source_asset_key_id: domains.source_asset_key_id,
                            source: domains.source.into(),
                            target: domains.target.into(),
                        })
                    }
                };
                let selection = match &input.requirements {
                    Requirements::NoDependencies => InputSelection::NoDependencies,
                    Requirements::Required(slices) => {
                        charge(slices.len())?;
                        InputSelection::Required(
                            slices
                                .iter()
                                .map(|(slice, evidence)| Requirement {
                                    slice,
                                    evidence: match evidence {
                                        Evidence::Planned { producer } => {
                                            EvidencePin::Planned(producer)
                                        }
                                        Evidence::Accepted(pin) => EvidencePin::Accepted(pin),
                                        Evidence::Missing => EvidencePin::Missing,
                                    },
                                })
                                .collect(),
                        )
                    }
                };
                asset_inputs.push(Input {
                    port: input.binding.input,
                    upstream: input.binding.upstream,
                    mapping,
                    selection,
                });
            }
            let mut asset_outputs: Vec<_> = node
                .outputs
                .iter()
                .map(|out| Output {
                    port: out.output,
                    slices: out.slices,
                })
                .collect();
            asset_inputs.sort_unstable_by_key(|binding| binding.port.name());
            asset_outputs.sort_unstable_by_key(|binding| binding.port.name());
            invocations.push(Node {
                invocation: node.invocation,
                owner: node.owner,
                asset_inputs,
                asset_outputs,
            });
        }
        invocations.sort_unstable_by_key(|node| node.invocation);
        let (format, namespace, cut) = match plan.basis() {
            PortPlanBasis::AtCut(cut) => (FORMAT, cut.namespace, Some(cut.sequence.to_string())),
            PortPlanBasis::NewSubmission { namespace } => (NEW_SUBMISSION_FORMAT, namespace, None),
        };
        let payload = Payload {
            format,
            namespace,
            cut,
            invocations,
        };
        // Bound the borrowed serializer before creating any decoded JSON tree;
        // the shared parser/encoder then checks nodes/depth and canonical order.
        let mut writer = BoundedBytes {
            bytes: Vec::new(),
            max: limits.bytes,
        };
        serde_json::to_writer(&mut writer, &payload).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let bytes = CanonicalValue::new(&json::parse(&writer.bytes, limits)?, limits)?;
        let mut digest = BlobHasher::default();
        digest.update(format.as_bytes())?;
        digest.update(b"\0")?;
        digest.update(bytes.as_bytes())?;
        Ok(Self {
            bytes,
            digest: digest.finish().0,
            namespace,
            invocations: payload
                .invocations
                .iter()
                .map(|node| node.invocation)
                .collect(),
        })
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        self.bytes.as_bytes()
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Compare retained or proposed bytes to independently resolved native
    /// meaning. Noncanonical encodings and altered pins cannot be accepted.
    pub fn verify_retained(&self, bytes: &[u8]) -> Result<(), Error> {
        if self.canonical_bytes() != bytes {
            return Err(Error("PORT_PINS_MISMATCH"));
        }
        Ok(())
    }

    /// Compose with the existing native input pin, never replace the other
    /// resolved input identities. This is a digest join, not a store command.
    pub fn bind_inputs(
        &self,
        invocation: &InvocationId,
        base_inputs: &str,
    ) -> Result<String, Error> {
        if !valid_digest(base_inputs) {
            return Err(Error("INVALID_BASE_INPUTS_DIGEST"));
        }
        if self.invocations.binary_search(&invocation).is_err() {
            return Err(Error("PORT_SUBMISSION_MISMATCH"));
        }
        let mut digest = BlobHasher::default();
        digest.update(b"rustflow/inputs-with-exact-port-pins/v1\0")?;
        for key in [&invocation.run, &invocation.revision, &invocation.task] {
            digest.update(key.as_bytes())?;
            digest.update(b"\0")?;
        }
        digest.update(base_inputs.as_bytes())?;
        digest.update(self.digest.as_bytes())?;
        Ok(digest.finish().0)
    }

    /// Only the input-pin join. The native command still validates the
    /// definition, ordinary output contract, route and deployment authority.
    pub fn verify_invocation_inputs(
        &self,
        namespace: &str,
        invocation: &Invocation,
        base_inputs: &str,
    ) -> Result<(), Error> {
        if !invocation.is_valid()
            || namespace != self.namespace
            || invocation.inputs != self.bind_inputs(&invocation.id, base_inputs)?
        {
            return Err(Error("PORT_SUBMISSION_MISMATCH"));
        }
        Ok(())
    }
}

struct BoundedBytes {
    bytes: Vec<u8>,
    max: usize,
}

impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max - self.bytes.len() {
            return Err(io::Error::other("RESOURCE_LIMIT"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
