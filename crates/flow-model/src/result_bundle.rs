//! Bounded proposals for native completion. A digest binds content, not authority.
use crate::{
    Error, Limits,
    artifact_ref::ArtifactRef,
    asset,
    check::{CheckSubject, Verdict},
    identity, json,
    native_task::{OutcomeStatus, valid_key},
    protected_admission::{StableKey, WriteScope, WriteSet},
    value::exact_fields,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

mod asset_outputs;
mod named;
pub use asset_outputs::{
    ASSET_ID_LIMITS, AssetOutputContract, CheckSeverity, DeclaredAssetCheck, RecordedAsset,
    asset_key_id,
};
pub use named::{NamedReturnBundle, NamedReturnContract, NamedReturns};

/// Exact landing slot shared by the stock inbox writer and its passive readers.
#[doc(hidden)]
pub fn stock_capture_landing_slot(source: &str) -> EmptyOutputSlot {
    let owner = crate::native_task::STOCK_INBOX_CAPTURE_RUN;
    let landing = identity::blob_digest(format!("{owner}\0landing\0{source}").as_bytes());
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{landing}"),
        binding: format!("asset_binding:{}", identity::blob_digest(owner.as_bytes())),
        asset: format!("landing:{landing}"),
    }
}

const FORMAT: &str = "result-bundle-v1";
const SUCCESS_FIELDS: &[&str] = &[
    "format",
    "workspace",
    "status",
    "returned",
    "outputs",
    "checks",
];
const INVALID: Error = Error("INVALID_RESULT_BUNDLE");
const RESOURCE_LIMIT: Error = Error("RESOURCE_LIMIT");
const WIRE: Limits = Limits {
    bytes: 128 * 1024,
    nodes: 8192,
    depth: 5,
    integer_digits: 20,
};
const MAX_EVIDENCE: usize = 256;
const MAX_OUTPUT_SLOTS: usize = 64;
const MAX_CHECK_SLOTS: usize = 64;
const MAX_OUTPUT_PIN_BYTES: usize = 24 * 1024;
const CHECKED_OUTPUT_FORMAT: &str = "checked-output-contract-v1";
const SLICED_OUTPUT_FORMAT: &str = "sliced-materialized-output-contract-v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnValue {
    Null,
    Bool(bool),
    Integer(i64),
    /// Other ordinary values may be encoded in a managed artifact. The output
    /// contract, not the bundle, specifies the decoder and expected schema.
    Artifact(ArtifactRef),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Coverage {
    CompletedEmpty,
    Materialized(ArtifactRef),
    /// Attributed history only, not a managed output or proof of exclusion.
    LateReportedMaterialization {
        scope: AssetWriteScope,
        artifact: ArtifactRef,
    },
}

impl Coverage {
    fn artifact(&self) -> Option<&ArtifactRef> {
        match self {
            Self::Materialized(artifact) | Self::LateReportedMaterialization { artifact, .. } => {
                Some(artifact)
            }
            Self::CompletedEmpty => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputEvidence {
    pub binding: String,
    pub coordinate: String,
    pub coverage: Coverage,
}

/// Per-coordinate view of an accepted materialization bundle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeMaterialization {
    pub id: String,
    pub commit: String,
    pub binding: String,
    pub coordinate: String,
    pub artifact: ArtifactRef,
}

impl NativeMaterialization {
    /// Project accepted metadata only. This does not verify storage or confer authority.
    pub fn from_accepted_bundle(commit: &str, bundle: &ResultBundle) -> Vec<Self> {
        bundle
            .materialized_outputs()
            .or_else(|| bundle.mixed_outputs())
            .or_else(|| bundle.checked_materialized_outputs())
            .unwrap_or_default()
            .iter()
            .filter_map(|output| {
                let Coverage::Materialized(artifact) = &output.coverage else {
                    return None;
                };
                Some(Self::of(bundle.workspace(), commit, output, artifact))
            })
            .collect()
    }

    /// The identity one materialized output takes when accepted under `commit`.
    pub(crate) fn of(
        workspace: &str,
        commit: &str,
        output: &OutputEvidence,
        artifact: &ArtifactRef,
    ) -> Self {
        let digest = identity::blob_digest(
            format!(
                "rustflow/native-materialization/v1\0{workspace}\0{commit}\0{}",
                output.coordinate
            )
            .as_bytes(),
        );
        Self {
            id: format!("materialization:{digest}"),
            commit: commit.into(),
            binding: output.binding.clone(),
            coordinate: output.coordinate.clone(),
            artifact: artifact.clone(),
        }
    }

    /// Exact native result paired with this materialization. This is metadata,
    /// not evidence of prior acceptance, storage availability, or evaluation.
    pub fn check_subject(&self) -> CheckSubject {
        // The artifact includes the workspace and the exact backend/version.
        // Frame the remaining identity fields as a JSON array, so distinct
        // field boundaries cannot collide even on an unvalidated projection.
        let mut bytes = b"rustflow/native-materialization-result/v1\0".to_vec();
        bytes.extend(
            serde_json::to_vec(&(&self.commit, &self.coordinate, &self.binding))
                .expect("serialization of string fields"),
        );
        bytes.extend(
            self.artifact
                .canonical_bytes()
                .expect("validated artifact reference"),
        );
        CheckSubject {
            materialization_id: self.id.clone(),
            result_id: format!("result:{}", identity::blob_digest(&bytes)),
        }
    }
}

/// One required output slot and its canonical whole-asset scope key.
/// The trusted planner resolves the relationship between these identities.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyOutputSlot {
    pub coordinate: String,
    pub binding: String,
    pub asset: String,
}

/// A canonical asset or stable partition key, independent of the producer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "AssetWriteScopePin<String, Value>")]
pub struct AssetWriteScope {
    pub asset: StableKey,
    /// None covers the whole asset; Some identifies one logical slice.
    pub partition: Option<StableKey>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AssetWriteScopePin<A, P> {
    asset: A,
    partition: P,
}

impl TryFrom<AssetWriteScopePin<String, Value>> for AssetWriteScope {
    type Error = Error;

    fn try_from(pin: AssetWriteScopePin<String, Value>) -> Result<Self, Error> {
        Ok(Self {
            asset: StableKey::new(&pin.asset)?,
            partition: match pin.partition {
                Value::Null => None,
                Value::String(key) => Some(StableKey::new(&key)?),
                _ => return Err(INVALID),
            },
        })
    }
}

impl Serialize for AssetWriteScope {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        AssetWriteScopePin {
            asset: self.asset.as_str(),
            partition: self.partition.as_ref().map(StableKey::as_str),
        }
        .serialize(serializer)
    }
}

/// One required output and its exact asset or partition reservation scope.
/// Trusted planning must resolve the relationship between these identities.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedOutputSlot {
    pub coordinate: String,
    pub binding: String,
    pub scope: AssetWriteScope,
}

fn validate_slot_order<T: Ord>(
    slots: &mut [T],
    identity: impl Fn(&T) -> (&str, &str),
) -> Result<(), Error> {
    if !(1..=MAX_OUTPUT_SLOTS).contains(&slots.len()) {
        return Err(INVALID);
    }
    for slot in slots.iter() {
        let (coordinate, binding) = identity(slot);
        asset::content_ref(coordinate, "asset_coordinate")?;
        asset::content_ref(binding, "asset_binding")?;
    }
    slots.sort_unstable();
    if slots
        .windows(2)
        .any(|pair| identity(&pair[0]).0 == identity(&pair[1]).0)
    {
        return Err(INVALID);
    }
    Ok(())
}

fn matches_slots<'a>(
    slots: impl ExactSizeIterator<Item = (&'a str, &'a str)>,
    outputs: Option<&[OutputEvidence]>,
) -> bool {
    outputs.is_some_and(|outputs| {
        outputs.len() == slots.len()
            && outputs
                .iter()
                .zip(slots)
                .all(|(output, (coordinate, binding))| {
                    output.coordinate == coordinate && output.binding == binding
                })
    })
}

/// Exact required coverage for a bounded prebound invocation.
#[derive(Clone)]
pub struct EmptyOutputContract(Vec<EmptyOutputSlot>);

impl EmptyOutputContract {
    pub fn new(mut slots: Vec<EmptyOutputSlot>) -> Result<Self, Error> {
        validate_slot_order(&mut slots, |slot| (&slot.coordinate, &slot.binding))?;
        for slot in &slots {
            StableKey::new(&slot.asset)?;
        }
        Ok(Self(slots))
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&self.0).expect("serialization of validated string fields")
    }

    pub fn parse(raw: &str) -> Result<Self, Error> {
        if raw.len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        let contract = Self::new(serde_json::from_str(raw).map_err(|_| INVALID)?)?;
        if contract.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(contract)
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(
            format!(
                "rustflow/empty-output-contract/v1\0{}",
                self.canonical_json()
            )
            .as_bytes(),
        )
    }

    pub fn writes(&self, namespace: &str) -> Result<WriteSet, Error> {
        let keys: BTreeSet<_> = self.0.iter().map(|slot| slot.asset.as_str()).collect();
        let scopes = keys
            .into_iter()
            .map(|key| {
                Ok(WriteScope::Asset {
                    asset: StableKey::new(key)?,
                    partition: None,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        WriteSet::new(StableKey::new(namespace)?, &scopes)
    }

    pub fn matches(&self, bundle: &ResultBundle) -> bool {
        self.matches_slots(bundle.empty_outputs())
    }

    fn matches_slots(&self, outputs: Option<&[OutputEvidence]>) -> bool {
        matches_slots(
            self.0
                .iter()
                .map(|slot| (slot.coordinate.as_str(), slot.binding.as_str())),
            outputs,
        )
    }
}

/// Exact slots that must all publish verified managed artifacts, not empty or
/// history-only coverage. The pin, not the bundle, determines the write scopes.
#[derive(Clone)]
pub struct MaterializedOutputContract(MaterializedSlots);

#[derive(Clone)]
enum MaterializedSlots {
    Whole(EmptyOutputContract),
    Sliced(Vec<ScopedOutputSlot>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SlicedOutputPin<F, S> {
    format: F,
    slots: S,
}

impl MaterializedOutputContract {
    pub fn new(slots: Vec<EmptyOutputSlot>) -> Result<Self, Error> {
        EmptyOutputContract::new(slots).map(|slots| Self(MaterializedSlots::Whole(slots)))
    }

    /// Pin an exact scope per slot. All-whole declarations use the existing
    /// untagged pin; any slice requires the tagged scoped encoding.
    pub fn new_scoped(mut slots: Vec<ScopedOutputSlot>) -> Result<Self, Error> {
        if !(1..=MAX_OUTPUT_SLOTS).contains(&slots.len()) {
            return Err(INVALID);
        }
        if slots.iter().all(|slot| slot.scope.partition.is_none()) {
            return Self::new(
                slots
                    .into_iter()
                    .map(|slot| EmptyOutputSlot {
                        coordinate: slot.coordinate,
                        binding: slot.binding,
                        asset: slot.scope.asset.as_str().into(),
                    })
                    .collect(),
            );
        }
        validate_slot_order(&mut slots, |slot| (&slot.coordinate, &slot.binding))?;
        let contract = Self(MaterializedSlots::Sliced(slots));
        if contract.canonical_json().len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        Ok(contract)
    }

    pub fn is_sliced(&self) -> bool {
        matches!(self.0, MaterializedSlots::Sliced(_))
    }

    pub fn parse(raw: &str) -> Result<Self, Error> {
        if raw.len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        if raw.starts_with('[') {
            return EmptyOutputContract::parse(raw)
                .map(|slots| Self(MaterializedSlots::Whole(slots)));
        }
        let pin: SlicedOutputPin<String, Vec<ScopedOutputSlot>> =
            serde_json::from_str(raw).map_err(|_| INVALID)?;
        if pin.format != SLICED_OUTPUT_FORMAT {
            return Err(INVALID);
        }
        let contract = Self::new_scoped(pin.slots)?;
        if contract.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(contract)
    }

    pub fn canonical_json(&self) -> String {
        match &self.0 {
            MaterializedSlots::Whole(slots) => slots.canonical_json(),
            MaterializedSlots::Sliced(slots) => serde_json::to_string(&SlicedOutputPin {
                format: SLICED_OUTPUT_FORMAT,
                slots,
            })
            .expect("serialization of validated string fields"),
        }
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(
            format!(
                "rustflow/materialized-output-contract/v1\0{}",
                self.canonical_json()
            )
            .as_bytes(),
        )
    }

    pub fn writes(&self, namespace: &str) -> Result<WriteSet, Error> {
        match &self.0 {
            MaterializedSlots::Whole(slots) => slots.writes(namespace),
            MaterializedSlots::Sliced(slots) => {
                let scopes: BTreeSet<_> = slots
                    .iter()
                    .map(|slot| WriteScope::Asset {
                        asset: slot.scope.asset.clone(),
                        partition: slot.scope.partition.clone(),
                    })
                    .collect();
                WriteSet::new(
                    StableKey::new(namespace)?,
                    &scopes.into_iter().collect::<Vec<_>>(),
                )
            }
        }
    }

    pub fn matches(&self, bundle: &ResultBundle) -> bool {
        let outputs = bundle.materialized_outputs();
        match &self.0 {
            MaterializedSlots::Whole(slots) => slots.matches_slots(outputs),
            MaterializedSlots::Sliced(slots) => matches_slots(
                slots
                    .iter()
                    .map(|slot| (slot.coordinate.as_str(), slot.binding.as_str())),
                outputs,
            ),
        }
    }
}

/// One required check slot. The commit identifies the prior accepted bundle
/// in which storage must resolve the exact subject pair before publication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckSlot {
    pub contract: String,
    pub subject_commit: String,
    pub subject: CheckSubject,
}

impl CheckSlot {
    fn key(&self) -> (&str, &str) {
        check_key(&self.contract, &self.subject)
    }
}

/// Required materializations and check verdicts, with neither returned values
/// nor empty coverage. The tagged pin is limited to 24 KiB, with 1–64 slots of
/// each kind. Storage must independently bind each `subject_commit` and pair
/// to a prior check-free accepted bundle. `matches` compares exact slots but
/// does not establish that provenance or require passing verdicts.
#[derive(Clone)]
pub struct CheckedOutputContract {
    outputs: EmptyOutputContract,
    checks: Vec<CheckSlot>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckedOutputPin<F, S, C> {
    format: F,
    slots: S,
    checks: C,
}

impl CheckedOutputContract {
    pub fn new(
        outputs: MaterializedOutputContract,
        mut checks: Vec<CheckSlot>,
    ) -> Result<Self, Error> {
        let MaterializedSlots::Whole(outputs) = outputs.0 else {
            return Err(INVALID);
        };
        if !(1..=MAX_CHECK_SLOTS).contains(&checks.len()) {
            return Err(INVALID);
        }
        for slot in &checks {
            asset::content_ref(&slot.contract, "contract")?;
            slot.subject.validate()?;
            if !valid_key(&slot.subject_commit) {
                return Err(INVALID);
            }
        }
        checks.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
        if checks.windows(2).any(|pair| pair[0].key() == pair[1].key()) {
            return Err(Error("DUPLICATE_RESULT_EVIDENCE"));
        }
        let contract = Self { outputs, checks };
        if contract.canonical_json().len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        Ok(contract)
    }

    pub fn parse(raw: &str) -> Result<Self, Error> {
        if raw.len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        let pin: CheckedOutputPin<String, Vec<EmptyOutputSlot>, Vec<CheckSlot>> =
            serde_json::from_str(raw).map_err(|_| INVALID)?;
        if pin.format != CHECKED_OUTPUT_FORMAT {
            return Err(INVALID);
        }
        let contract = Self::new(MaterializedOutputContract::new(pin.slots)?, pin.checks)?;
        if contract.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(contract)
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&CheckedOutputPin {
            format: CHECKED_OUTPUT_FORMAT,
            slots: &self.outputs.0,
            checks: &self.checks,
        })
        .expect("serialization of validated string fields")
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(
            format!(
                "rustflow/{CHECKED_OUTPUT_FORMAT}\0{}",
                self.canonical_json()
            )
            .as_bytes(),
        )
    }

    pub fn writes(&self, namespace: &str) -> Result<crate::protected_admission::WriteSet, Error> {
        self.outputs.writes(namespace)
    }

    pub fn matches(&self, bundle: &ResultBundle) -> bool {
        let Some((outputs, checks)) = bundle.checked_materialized_evidence() else {
            return false;
        };
        self.outputs.matches_slots(Some(outputs))
            && checks.len() == self.checks.len()
            && checks.iter().zip(&self.checks).all(|(check, slot)| {
                check.contract == slot.contract && check.subject == slot.subject
            })
    }

    pub fn check_slots(&self) -> &[CheckSlot] {
        &self.checks
    }

    pub fn output_slots(&self) -> &[EmptyOutputSlot] {
        &self.outputs.0
    }
}

/// Two exact slots, one explicitly completed empty and one materialized.
#[derive(Clone)]
pub struct MixedOutputContract {
    slots: EmptyOutputContract,
    empty_coordinate: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MixedOutputPin<S, C> {
    slots: S,
    empty_coordinate: C,
}

impl MixedOutputContract {
    pub fn new(slots: Vec<EmptyOutputSlot>, empty_coordinate: &str) -> Result<Self, Error> {
        if slots.len() != 2 || !slots.iter().any(|slot| slot.coordinate == empty_coordinate) {
            return Err(INVALID);
        }
        Ok(Self {
            slots: EmptyOutputContract::new(slots)?,
            empty_coordinate: empty_coordinate.into(),
        })
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&MixedOutputPin {
            slots: &self.slots.0,
            empty_coordinate: &self.empty_coordinate,
        })
        .expect("serialization of validated string fields")
    }

    pub fn parse(raw: &str) -> Result<Self, Error> {
        if raw.len() > MAX_OUTPUT_PIN_BYTES {
            return Err(RESOURCE_LIMIT);
        }
        let pin: MixedOutputPin<Vec<EmptyOutputSlot>, String> =
            serde_json::from_str(raw).map_err(|_| INVALID)?;
        let contract = Self::new(pin.slots, &pin.empty_coordinate)?;
        if contract.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(contract)
    }

    pub fn digest(&self) -> String {
        identity::blob_digest(
            format!(
                "rustflow/mixed-output-contract/v1\0{}",
                self.canonical_json()
            )
            .as_bytes(),
        )
    }

    pub fn writes(&self, namespace: &str) -> Result<crate::protected_admission::WriteSet, Error> {
        self.slots.writes(namespace)
    }

    pub fn matches(&self, bundle: &ResultBundle) -> bool {
        let outputs = bundle.mixed_outputs();
        self.slots.matches_slots(outputs)
            && outputs.is_some_and(|outputs| {
                outputs.iter().all(|output| {
                    (output.coordinate == self.empty_coordinate)
                        == matches!(output.coverage, Coverage::CompletedEmpty)
                })
            })
    }
}

/// Fixed pin for a history-only invocation. Reported scopes are not predeclared
/// writes: the bundle binds them as evidence, not as reservation authority.
pub fn late_reported_output_contract() -> String {
    identity::blob_digest(b"rustflow/late-reported-output-contract/v1\0")
}

/// Proposed verdict against one exact existing native materialization/result
/// pair. Not proof that the subject exists, was examined, or passed a gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProposedCheck {
    pub contract: String,
    pub subject: CheckSubject,
    pub verdict: Verdict,
}

impl ProposedCheck {
    fn key(&self) -> (&str, &str) {
        check_key(&self.contract, &self.subject)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposedOutcome {
    Succeeded {
        returned: Option<ReturnValue>,
        outputs: Vec<OutputEvidence>,
        checks: Vec<ProposedCheck>,
    },
    /// No publishable results and no raw exception payload. An earlier yield
    /// or an external effect must not become native success evidence here.
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultBundle<P = ProposedOutcome> {
    workspace: String,
    proposal: P,
    canonical: Vec<u8>,
}

impl<P> ResultBundle<P> {
    fn from_wire(workspace: &str, proposal: P, wire: &Value) -> Result<Self, Error> {
        let canonical = identity::canonical_with_signed_i64(wire, WIRE)?;
        Ok(Self {
            workspace: workspace.to_owned(),
            proposal,
            canonical,
        })
    }

    pub fn workspace(&self) -> &str {
        &self.workspace
    }

    pub fn proposal(&self) -> &P {
        &self.proposal
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }

    /// Exact SHA-256 over the canonical, version-tagged bundle. A completion
    /// caller must separately bind the fence, commit ID and status.
    pub fn outcome_digest(&self) -> String {
        identity::blob_digest(self.canonical_bytes())
    }
}

impl ResultBundle {
    pub fn new(workspace: &str, mut proposal: ProposedOutcome) -> Result<Self, Error> {
        if !identity::is_event_id("workspace", workspace) {
            return Err(INVALID);
        }
        if let ProposedOutcome::Succeeded {
            returned,
            outputs,
            checks,
        } = &mut proposal
        {
            if outputs.len().saturating_add(checks.len()) > MAX_EVIDENCE {
                return Err(RESOURCE_LIMIT);
            }
            if outputs.iter().any(is_late_report)
                && !is_late_reported_bundle(returned, outputs, checks)
            {
                return Err(INVALID);
            }
            if let Some(ReturnValue::Artifact(reference)) = returned {
                in_workspace(workspace, reference)?;
            }
            for entry in outputs.iter() {
                asset::content_ref(&entry.binding, "asset_binding")?;
                asset::content_ref(&entry.coordinate, "asset_coordinate")?;
                if let Some(reference) = entry.coverage.artifact() {
                    in_workspace(workspace, reference)?;
                }
            }
            for check in checks.iter() {
                asset::content_ref(&check.contract, "contract")?;
                check.subject.validate()?;
            }
            outputs.sort_unstable_by(|a, b| a.coordinate.cmp(&b.coordinate));
            checks.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
            if outputs
                .windows(2)
                .any(|pair| pair[0].coordinate == pair[1].coordinate)
                || checks.windows(2).any(|pair| pair[0].key() == pair[1].key())
            {
                return Err(Error("DUPLICATE_RESULT_EVIDENCE"));
            }
        }
        let wire = wire(workspace, &proposal);
        Self::from_wire(workspace, proposal, &wire)
    }

    /// Strict bounded wire admission. Field order and order within evidence
    /// sets do not affect the digest; duplicates and extra fields are refused.
    pub fn parse(raw: &[u8]) -> Result<Self, Error> {
        let wire = json::parse_with_signed_i64(raw, WIRE)?;
        if text(&wire, "format")? != FORMAT {
            return Err(INVALID);
        }
        let workspace = text(&wire, "workspace")?;
        let proposal = match text(&wire, "status")? {
            "FAILED" => {
                fields(&wire, &["format", "workspace", "status"])?;
                ProposedOutcome::Failed
            }
            "SUCCEEDED" => {
                fields(&wire, SUCCESS_FIELDS)?;
                let outputs = wire["outputs"].as_array().ok_or(INVALID)?;
                let checks = wire["checks"].as_array().ok_or(INVALID)?;
                if outputs.len().saturating_add(checks.len()) > MAX_EVIDENCE {
                    return Err(RESOURCE_LIMIT);
                }
                ProposedOutcome::Succeeded {
                    returned: parse_return(&wire["returned"])?,
                    outputs: outputs.iter().map(parse_output).collect::<Result<_, _>>()?,
                    checks: checks
                        .iter()
                        .map(|entry| ProposedCheck::deserialize(entry).map_err(|_| INVALID))
                        .collect::<Result<_, _>>()?,
                }
            }
            _ => return Err(INVALID),
        };
        Self::new(workspace, proposal)
    }

    /// The bounded inline return subset admitted by the native stores.
    pub fn is_inline_ordinary(&self) -> bool {
        matches!(&self.proposal, ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null | ReturnValue::Bool(_) | ReturnValue::Integer(_)),
            outputs, checks,
        } if outputs.is_empty() && checks.is_empty())
    }

    pub fn empty_outputs(&self) -> Option<&[OutputEvidence]> {
        match &self.proposal {
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks,
            } if (1..=MAX_OUTPUT_SLOTS).contains(&outputs.len())
                && checks.is_empty()
                && outputs
                    .iter()
                    .all(|output| output.coverage == Coverage::CompletedEmpty) =>
            {
                Some(outputs)
            }
            _ => None,
        }
    }

    pub fn materialized_outputs(&self) -> Option<&[OutputEvidence]> {
        let (outputs, checks) = self.materialized_evidence()?;
        checks.is_empty().then_some(outputs)
    }

    /// History-only materializations; never projected as managed outputs or
    /// eligible check subjects. The accepting store supplies attribution.
    pub fn late_reported_materializations(&self) -> Option<&[OutputEvidence]> {
        match &self.proposal {
            ProposedOutcome::Succeeded {
                returned,
                outputs,
                checks,
            } if is_late_reported_bundle(returned, outputs, checks) => Some(outputs),
            _ => None,
        }
    }

    /// Bounded materialized outputs accompanied by checks, without a returned
    /// value. Shape alone does not prove a pinned contract or subject binding.
    pub fn checked_materialized_outputs(&self) -> Option<&[OutputEvidence]> {
        self.checked_materialized_evidence()
            .map(|(outputs, _)| outputs)
    }

    fn checked_materialized_evidence(&self) -> Option<(&[OutputEvidence], &[ProposedCheck])> {
        let (outputs, checks) = self.materialized_evidence()?;
        (1..=MAX_CHECK_SLOTS)
            .contains(&checks.len())
            .then_some((outputs, checks))
    }

    fn materialized_evidence(&self) -> Option<(&[OutputEvidence], &[ProposedCheck])> {
        match &self.proposal {
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks,
            } if (1..=MAX_OUTPUT_SLOTS).contains(&outputs.len())
                && outputs
                    .iter()
                    .all(|o| matches!(o.coverage, Coverage::Materialized(_))) =>
            {
                Some((outputs, checks))
            }
            _ => None,
        }
    }

    /// The bounded two-slot mixed-coverage shape, not proof of a pinned contract.
    pub fn mixed_outputs(&self) -> Option<&[OutputEvidence]> {
        match &self.proposal {
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks,
            } if outputs.len() == 2
                && checks.is_empty()
                && outputs
                    .iter()
                    .any(|output| matches!(output.coverage, Coverage::CompletedEmpty))
                && outputs
                    .iter()
                    .any(|output| matches!(output.coverage, Coverage::Materialized(_))) =>
            {
                Some(outputs)
            }
            _ => None,
        }
    }

    pub fn status(&self) -> OutcomeStatus {
        match self.proposal {
            ProposedOutcome::Succeeded { .. } => OutcomeStatus::Succeeded,
            ProposedOutcome::Failed => OutcomeStatus::Failed,
        }
    }

    /// Enumerate all proposed new artifact references for validation before
    /// acceptance. Existing subjects named by checks are resolved separately.
    pub fn artifacts(&self) -> impl Iterator<Item = &ArtifactRef> {
        let (returned, outputs) = match &self.proposal {
            ProposedOutcome::Succeeded {
                returned, outputs, ..
            } => (returned.as_ref(), outputs.as_slice()),
            ProposedOutcome::Failed => (None, &[][..]),
        };
        returned
            .into_iter()
            .filter_map(|value| match value {
                ReturnValue::Artifact(reference) => Some(reference),
                _ => None,
            })
            .chain(outputs.iter().filter_map(|entry| entry.coverage.artifact()))
    }
}

fn is_late_report(output: &OutputEvidence) -> bool {
    matches!(
        output.coverage,
        Coverage::LateReportedMaterialization { .. }
    )
}

fn is_late_reported_bundle(
    returned: &Option<ReturnValue>,
    outputs: &[OutputEvidence],
    checks: &[ProposedCheck],
) -> bool {
    returned.is_none()
        && checks.is_empty()
        && (1..=MAX_OUTPUT_SLOTS).contains(&outputs.len())
        && outputs.iter().all(is_late_report)
}

fn in_workspace(workspace: &str, artifact: &ArtifactRef) -> Result<(), Error> {
    if artifact.workspace_id() != workspace {
        return Err(Error("ARTIFACT_WORKSPACE_MISMATCH"));
    }
    Ok(())
}

fn check_key<'a>(contract: &'a str, subject: &'a CheckSubject) -> (&'a str, &'a str) {
    (contract, &subject.materialization_id)
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str, Error> {
    value.get(field).and_then(Value::as_str).ok_or(INVALID)
}

fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(value.as_object().ok_or(INVALID)?, names).map_err(|_| INVALID)
}

fn parse_return(value: &Value) -> Result<Option<ReturnValue>, Error> {
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(match text(value, "kind")? {
        "null" => {
            fields(value, &["kind"])?;
            ReturnValue::Null
        }
        "bool" => {
            fields(value, &["kind", "value"])?;
            ReturnValue::Bool(value["value"].as_bool().ok_or(INVALID)?)
        }
        "integer" => {
            fields(value, &["kind", "value"])?;
            ReturnValue::Integer(value["value"].as_i64().ok_or(INVALID)?)
        }
        "artifact" => {
            fields(value, &["kind", "artifact"])?;
            ReturnValue::Artifact(ArtifactRef::parse_value(&value["artifact"])?)
        }
        _ => return Err(INVALID),
    }))
}

fn parse_output(value: &Value) -> Result<OutputEvidence, Error> {
    let coverage = match text(value, "kind")? {
        "completed_empty" => {
            fields(value, &["kind", "binding", "coordinate"])?;
            Coverage::CompletedEmpty
        }
        "materialized" => {
            fields(value, &["kind", "binding", "coordinate", "artifact"])?;
            Coverage::Materialized(ArtifactRef::parse_value(&value["artifact"])?)
        }
        "late_reported_materialization" => {
            fields(
                value,
                &["kind", "binding", "coordinate", "scope", "artifact"],
            )?;
            let scope = &value["scope"];
            fields(scope, &["asset", "partition"])?;
            Coverage::LateReportedMaterialization {
                scope: AssetWriteScope::deserialize(scope).map_err(|_| INVALID)?,
                artifact: ArtifactRef::parse_value(&value["artifact"])?,
            }
        }
        _ => return Err(INVALID),
    };
    Ok(OutputEvidence {
        binding: text(value, "binding")?.to_owned(),
        coordinate: text(value, "coordinate")?.to_owned(),
        coverage,
    })
}

fn wire(workspace: &str, proposal: &ProposedOutcome) -> Value {
    match proposal {
        ProposedOutcome::Failed => {
            json!({"format": FORMAT,"workspace":workspace,"status":"FAILED"})
        }
        ProposedOutcome::Succeeded {
            returned,
            outputs,
            checks,
        } => {
            let returned = match returned {
                None => Value::Null,
                Some(ReturnValue::Null) => json!({"kind":"null"}),
                Some(ReturnValue::Bool(value)) => json!({"kind":"bool","value":value}),
                Some(ReturnValue::Integer(value)) => json!({"kind":"integer","value":value}),
                Some(ReturnValue::Artifact(reference)) => {
                    json!({"kind":"artifact","artifact":reference.to_value()})
                }
            };
            let outputs: Vec<_> = outputs.iter().map(|entry| match &entry.coverage {
                Coverage::CompletedEmpty => json!({"kind":"completed_empty","binding":entry.binding,"coordinate":entry.coordinate}),
                Coverage::Materialized(reference) => json!({"kind":"materialized","binding":entry.binding,"coordinate":entry.coordinate,"artifact":reference.to_value()}),
                Coverage::LateReportedMaterialization { scope, artifact } => json!({"kind":"late_reported_materialization","binding":entry.binding,"coordinate":entry.coordinate,"scope":scope,"artifact":artifact.to_value()}),
            }).collect();
            success_wire(workspace, returned, &outputs, checks)
        }
    }
}

fn success_wire(
    workspace: &str,
    returned: Value,
    outputs: &[Value],
    checks: &[ProposedCheck],
) -> Value {
    json!({"format":FORMAT,"workspace":workspace,"status":"SUCCEEDED",
        "returned":returned,"outputs":outputs,"checks":checks})
}
