//! Private freshness evidence encoding, shared by the detached and format-76
//! fixtures. Neither writes evidence into bundle or history event bytes.
use super::*;
use crate::{
    native_history::{HistoryArchive, HistoryOutbox},
    workspace::{RetentionPinAction, RetentionRoot, publication},
};
use flow_model::{
    Error,
    asset::content_ref,
    identity::{canonical, is_event_id},
    native_task::{valid_digest, valid_key},
    partition::coverage::CoverageRequest,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::Read;

#[path = "capture_attestation.rs"]
mod capture_attestation;
#[path = "custody.rs"]
mod custody;
#[path = "native_acceptance.rs"]
mod native_acceptance;

pub(crate) const MAX_ATTACHMENT_BYTES: usize = 4096;
const LIMIT: usize = MAX_ATTACHMENT_BYTES;
const REFERENCE: &str = "rustflow.native-source-evidence.v1";
const POLICY: &str = "rustflow.native-pinned-prefix-unix-seconds.v1";
const ACCEPTED_CLOSURE: &str = "rustflow.native-freshness-accepted-closure.v1";
const INVALID: Error = Error("INVALID_FRESHNESS_OPERAND");
const NOT_BOUND: Error = Error("FRESHNESS_OPERAND_NOT_BOUND");
const MISSING: Error = Error("MISSING_FRESHNESS_OPERAND");

type Result<T> = std::result::Result<T, Error>;

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    canonical(
        &serde_json::to_value(value).map_err(|_| INVALID)?,
        crate::storage_format::limits(),
    )
}

fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > LIMIT {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let value: T = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
    if encode(&value)? != bytes {
        return Err(INVALID);
    }
    Ok(value)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceRef {
    workspace: String,
    incarnation: String,
    coverage: CoverageRequest,
    member_index: u32,
    publication_root: String,
    asset_binding: String,
    producer_binding: String,
    producer: String,
    attempt: String,
    subject: CheckSubject,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    format: String,
    accepted: Completion,
    coordinate: String,
    binding: String,
    subject: CheckSubject,
    source: SourceRef,
    policy_digest: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    format: String,
    deployment: Deployment,
    producer: InvocationId,
    coordinate: String,
    binding: String,
    snapshot: String,
    observed_at: u64,
    required_before: u64,
    expires_at: u64,
    evaluated_at: u64,
}

#[derive(Serialize)]
struct AcceptedClosure<'a> {
    format: &'static str,
    completion: &'a Completion,
    source_reference_digest: Option<&'a str>,
}

/// Metadata only: parsing this value grants no first-acceptance authority.
#[derive(Debug)]
pub(crate) struct Attachment {
    bytes: Vec<u8>,
    reference: AttachmentReference,
    commitment: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
enum AttachmentReference {
    Workspace(Box<Reference>),
    Capture(Box<capture_attestation::CaptureReference>),
}

/// Only the two checked custody preparations can create first-acceptance authority.
pub(crate) struct Prepared(Attachment);

impl Prepared {
    pub(crate) fn attachment(&self) -> &Attachment {
        &self.0
    }
}

impl Attachment {
    pub(crate) fn parse(bytes: Vec<u8>) -> Result<Self> {
        let reference = decode(&bytes)?;
        let accepted = match &reference {
            AttachmentReference::Workspace(reference) => {
                if reference.format != REFERENCE || !valid_digest(&reference.policy_digest) {
                    return Err(INVALID);
                }
                reference.subject.validate()?;
                reference.source.validate()?;
                &reference.accepted
            }
            AttachmentReference::Capture(reference) => {
                reference.validate()?;
                &reference.accepted
            }
        };
        let commitment = AcceptedClosure::new(accepted, Some(&blob_digest(&bytes))).commitment()?;
        Ok(Self {
            bytes,
            reference,
            commitment,
        })
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn commitment(&self) -> &str {
        &self.commitment
    }

    pub(crate) fn same_as(&self, other: &Self) -> bool {
        self.bytes == other.bytes && self.commitment == other.commitment
    }

    pub(crate) fn check(
        &self,
        accepted: &Completion,
        output: &NativeMaterialization,
        capture: Option<&flow_model::native_task::EmptyCapture>,
    ) -> Result<()> {
        match (&self.reference, capture) {
            (AttachmentReference::Workspace(reference), None) => {
                reference.check_target(accepted, output)
            }
            (AttachmentReference::Capture(reference), Some(capture)) => {
                reference.check_target(accepted, output, capture)
            }
            _ => Err(NOT_BOUND),
        }
    }

    pub(crate) fn capture(&self) -> Option<&flow_model::native_task::EmptyCapture> {
        self.capture_reference().map(|reference| &reference.capture)
    }

    fn capture_reference(&self) -> Option<&capture_attestation::CaptureReference> {
        match &self.reference {
            AttachmentReference::Capture(reference) => Some(reference),
            AttachmentReference::Workspace(_) => None,
        }
    }
}

impl<'a> AcceptedClosure<'a> {
    // Identity only. Admission must already have checked the Completion and
    // authenticated the exact canonical reference and its policy, if present.
    fn new(completion: &'a Completion, source_reference_digest: Option<&'a str>) -> Self {
        Self {
            format: ACCEPTED_CLOSURE,
            completion,
            source_reference_digest,
        }
    }

    fn commitment(&self) -> Result<String> {
        Ok(blob_digest(&encode(self)?))
    }

    fn require_replay(&self, committed: &str) -> Result<()> {
        if self.commitment()? != committed {
            return Err(NOT_BOUND);
        }
        Ok(())
    }
}

fn text(value: &Value, key: &str) -> Result<String> {
    value[key].as_str().map(str::to_owned).ok_or(INVALID)
}

impl SourceRef {
    fn from_authenticated(coverage: CoverageRequest, prefix: &SourcePrefix) -> Result<Self> {
        let value = &prefix.value;
        let member = &value["member"];
        if value["acceptance"] != coverage.acceptance_event_id {
            return Err(NOT_BOUND);
        }
        let source = Self {
            workspace: text(value, "workspace")?,
            incarnation: text(value, "incarnation")?,
            coverage,
            member_index: member["member_index"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or(INVALID)?,
            publication_root: prefix.publication_root.clone(),
            asset_binding: text(member, "asset_binding_id")?,
            producer_binding: prefix.producer_binding.clone(),
            producer: text(value, "producer")?,
            attempt: text(value, "attempt")?,
            subject: CheckSubject {
                materialization_id: text(member, "materialization_id")?,
                result_id: text(member, "result_id")?,
            },
        };
        source.validate()?;
        Ok(source)
    }

    fn validate(&self) -> Result<()> {
        CoverageRequest::parse(
            &serde_json::to_value(&self.coverage).map_err(|_| INVALID)?,
            crate::storage_format::limits(),
        )?;
        for (kind, id) in [
            ("workspace", &self.workspace),
            ("incarnation", &self.incarnation),
            ("command", &self.producer),
        ] {
            if !is_event_id(kind, id) {
                return Err(INVALID);
            }
        }
        if !valid_key(&self.attempt) {
            return Err(INVALID);
        }
        content_ref(&self.publication_root, "publication_root")?;
        content_ref(&self.asset_binding, "asset_binding")?;
        content_ref(&self.producer_binding, "producer_binding")?;
        self.subject.validate()
    }

    fn read(&self, workspace: &Path) -> Result<SourcePrefix> {
        self.validate()?;
        let selected = object!({"coverage":self.coverage,"member_index":self.member_index});
        let authenticated = SourcePrefix::reopen(workspace, &selected)?.ok_or(MISSING)?;
        let derived = Self::from_authenticated(self.coverage.clone(), &authenticated)?;
        if encode(&derived)? != encode(self)? {
            return Err(NOT_BOUND);
        }
        Ok(authenticated)
    }
}

impl Reference {
    fn check_target(&self, accepted: &Completion, output: &NativeMaterialization) -> Result<()> {
        if self.format != REFERENCE
            || self.accepted != *accepted
            || accepted.status != OutcomeStatus::Succeeded
            || output.commit != accepted.commit
            || self.coordinate != output.coordinate
            || self.binding != output.binding
            || self.subject != output.check_subject()
        {
            return Err(NOT_BOUND);
        }
        self.subject.validate()
    }

    fn assess(
        &self,
        trusted_policy_digest: &str,
        policy_bytes: &[u8],
        accepted: &Completion,
        output: &NativeMaterialization,
        workspace: &Path,
    ) -> Result<Value> {
        if policy_bytes.len() > LIMIT {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.check_target(accepted, output)?;
        if self.policy_digest != trusted_policy_digest
            || self.policy_digest != blob_digest(policy_bytes)
        {
            return Err(NOT_BOUND);
        }
        let policy: Policy = decode(policy_bytes)?;
        policy.check_target(accepted, output)?;
        let evidence = self.source.read(workspace)?;
        policy.evaluate(evidence.claim().ok_or(NOT_BOUND)?)
    }
}

impl Policy {
    fn check_target(&self, accepted: &Completion, output: &NativeMaterialization) -> Result<()> {
        if self.format != POLICY
            || self.deployment != accepted.fence.deployment
            || self.producer != accepted.fence.invocation
            || self.coordinate != output.coordinate
            || self.binding != output.binding
            || !valid_digest(&self.snapshot)
            || self.required_before >= self.expires_at
            || [self.observed_at, self.expires_at, self.evaluated_at]
                .iter()
                .any(|n| *n > super::super::super::MAX_UNIX_SECOND)
        {
            return Err(NOT_BOUND);
        }
        Ok(())
    }

    fn evaluate(&self, claim: Claim<'_>) -> Result<Value> {
        if claim.observed_at != self.observed_at
            || claim.coordinate != self.coordinate
            || claim.snapshot != self.snapshot
            || claim.complete_before > claim.observed_at
        {
            return Err(NOT_BOUND);
        }
        Ok(
            match assess_prefix(
                &claim,
                self.required_before,
                self.expires_at,
                self.evaluated_at,
            ) {
                Ok((status, reaches_horizon)) => {
                    object!({"status":status,"reaches_horizon":reaches_horizon})
                }
                Err(reason) => unknown(reason),
            },
        )
    }
}

fn read_operand(path: &Path, digest: &str) -> Result<Vec<u8>> {
    let file = fs::File::open(path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            MISSING
        } else {
            Error("FRESHNESS_OPERAND_IO")
        }
    })?;
    let mut bytes = Vec::new();
    file.take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("FRESHNESS_OPERAND_IO"))?;
    if bytes.len() > LIMIT {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if blob_digest(&bytes) != digest {
        return Err(NOT_BOUND);
    }
    Ok(bytes)
}

#[test]
#[ignore = "requires the stopped workspaces from event_time_freshness_journey.py"]
fn native_source_reference_retained_closure_reopens_exact_operands() {
    let fixtures = std::path::PathBuf::from(std::env::var_os("FRESHNESS_RUN").unwrap());
    let selectors: Value =
        serde_json::from_slice(&fs::read(fixtures.join("native-source-selectors.json")).unwrap())
            .unwrap();
    let source_path = fixtures.join("qualified/workspace");
    let selected = &selectors["accepted"];
    let prefix = SourcePrefix::reopen(&source_path, selected)
        .unwrap()
        .unwrap();
    let coverage = |selector: &Value| {
        CoverageRequest::parse(&selector["coverage"], crate::storage_format::limits()).unwrap()
    };
    let source = SourceRef::from_authenticated(coverage(selected), &prefix).unwrap();

    let scratch = Scratch::new("freshness-closure");
    let root = scratch.path();
    let directory = |name: &str| {
        let path = root.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    };
    let archive_dir = directory("archive");
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let cas_dir = directory("cas");
    let cas = LocalArtifacts::initialize(&cas_dir, WS).unwrap();
    let db = root.join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("closure-producer").unwrap();
    let slot = EmptyOutputSlot {
        coordinate: COORDINATE.into(),
        binding: format!("asset_binding:{}", blob_digest(b"covered")),
        asset: "covered".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let invocation = |task: &str| Invocation {
        id: InvocationId {
            run: "closure".into(),
            revision: "ordinary-r1".into(),
            task: task.into(),
        },
        definition: blob_digest(b"publish an ordinary materialization"),
        inputs: blob_digest(b"ordinary inputs, not the policy pin"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let original = invocation("v1");
    let policy = Policy {
        format: POLICY.into(),
        deployment: writer.deployment().clone(),
        producer: original.id.clone(),
        coordinate: slot.coordinate.clone(),
        binding: slot.binding.clone(),
        snapshot: SNAPSHOT.into(),
        observed_at: OBSERVED_AT,
        required_before: REQUIRED_BEFORE,
        expires_at: EXPIRES_AT,
        evaluated_at: EVALUATED_AT,
    };
    // Independent fixture provisioning, not supplied by the source producer.
    let policy_bytes = encode(&policy).unwrap();
    let policy_digest = blob_digest(&policy_bytes);
    let deadline = || Instant::now() + Duration::from_secs(10);
    let artifact = cas
        .install(&b"ordinary payload"[..], 2048, deadline())
        .unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                binding: slot.binding.clone(),
                coordinate: slot.coordinate.clone(),
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![],
        },
    )
    .unwrap();
    let claim = |writer: &mut SqliteTaskStore, inv: &Invocation, commit: &str| {
        writer.submit_materialized_outputs(inv, &contract).unwrap();
        Completion {
            fence: writer
                .claim(&inv.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence,
            commit: commit.into(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        }
    };
    let complete = |writer: &mut SqliteTaskStore, cmd: &Completion| {
        writer
            .complete_local_materializations(cmd, &bundle, &cas, 2048, deadline())
            .unwrap()
    };
    let cmd = claim(&mut writer, &original, "closure-v1");
    let output = NativeMaterialization::from_accepted_bundle(&cmd.commit, &bundle).remove(0);
    let reference = Reference {
        format: REFERENCE.into(),
        accepted: cmd.clone(),
        coordinate: output.coordinate.clone(),
        binding: output.binding.clone(),
        subject: output.check_subject(),
        source,
        policy_digest: policy_digest.clone(),
    };
    let expected = object!({"status":"FRESH","reaches_horizon":true});
    assert!(writer.lookup(&cmd.commit).unwrap().is_none());
    assert_eq!(
        reference.assess(&policy_digest, &policy_bytes, &cmd, &output, &source_path),
        Ok(expected.clone())
    );
    let reference_bytes = encode(&reference).unwrap();
    let reference_digest = blob_digest(&reference_bytes);
    // Detached stand-in for a commitment recorded with the original receipt.
    // Neither Completion nor the reference contains this new digest.
    let committed = AcceptedClosure::new(&cmd, Some(&reference_digest))
        .commitment()
        .unwrap();
    let custody_root = directory("custody");
    // Before submitting completion the owners publish both distinct holds,
    // and the sender publishes the pending reference addressing the pair.
    let receiver_submission = custody::Custody::stage(
        &custody_root,
        &db,
        &source_path,
        &reference_bytes,
        &policy_bytes,
        &output,
    )
    .unwrap();
    let reopen_custody =
        || custody::Custody::open(&custody_root, &db, &cmd.fence.deployment, &cmd.commit).unwrap();
    let recovering = reopen_custody();
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Retain));
    assert_eq!(recovering.reopen(&output), Ok(expected.clone()));

    // The ordinary SQL commit happens, but no completion response reaches
    // the sender. Reconstruct custody and acceptance from disk, not the reply.
    let receipt = complete(&mut writer, &cmd);
    assert_eq!(receipt.completion, cmd);
    drop(writer);
    let recovering = reopen_custody();
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Retain));
    assert_eq!(recovering.reopen(&output), Ok(expected.clone()));

    let mut writer = SqliteTaskStore::open(&db).unwrap();
    let batch = writer.reserve_history(1).unwrap().unwrap();
    assert!(archive.read_batch_references(&batch).unwrap().is_none());
    let published = archive.publish(&batch).unwrap();
    let archive_pins = archive.read_batch_references(&batch).unwrap().unwrap();
    writer.acknowledge_history(&published).unwrap();
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Retain));
    // Detached receiver stand-in only: real SQL has no atomic attachment
    // receipt. Only this exact attachment proof (not ACK) permits transfer.
    let mut wrong_receipt = receipt.clone();
    wrong_receipt.completion.fence.epoch += 1;
    assert_eq!(
        receiver_submission.record_detached_receiver_proof(&wrong_receipt),
        Err(NOT_BOUND)
    );
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Retain));
    receiver_submission
        .record_detached_receiver_proof(&receipt)
        .unwrap();
    drop(receiver_submission);
    let recovering = reopen_custody();
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Transfer));
    assert_eq!(complete(&mut writer, &cmd), receipt);
    let newer = claim(&mut writer, &invocation("v2"), "closure-v2");
    complete(&mut writer, &newer);
    drop(writer);
    drop(archive);
    drop(cas);
    fs::remove_dir_all(&cas_dir).unwrap();

    // After loss of the writer and its local CAS, a fresh reader can reopen
    // the exact held operands, including after the equal-artifact successor.
    let recovering = reopen_custody();
    assert_eq!(recovering.reconcile(), Ok(custody::Disposition::Transfer));
    assert_eq!(recovering.reopen(&output), Ok(expected.clone()));
    let retained = recovering.source_path();
    let policy_hold = recovering.policy_path();
    let unmounted_policy = root.join("unmounted-policy-hold");
    fs::rename(&policy_hold, &unmounted_policy).unwrap();
    assert!(recovering.reconcile().is_err()); // no other policy can satisfy custody
    fs::rename(&unmounted_policy, &policy_hold).unwrap();
    // These detached files are used for the corruption tests below; the
    // actual held policy and pending reference are not edited.
    let reference_path = root.join("reference.json");
    let policy_path = root.join("policy.json");
    fs::write(&reference_path, &reference_bytes).unwrap();
    fs::write(&policy_path, &policy_bytes).unwrap();
    drop(reference);
    drop(prefix);
    drop(reference_bytes);
    drop(policy_bytes);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let point = exact_point(&reader, &cmd.commit, &output.id, "no-check")
        .unwrap()
        .unwrap();
    assert_eq!(point.accepted, receipt);
    let reopened_batch = reader.history_batch(&batch.batch_id).unwrap().unwrap();
    assert_eq!(reopened_batch.source, cmd.fence.deployment);
    assert_eq!(reopened_batch.events, batch.events);
    let [event] = &reopened_batch.events[..] else {
        panic!("expected one original event")
    };
    assert_eq!(event.event_id, cmd.commit);
    assert_eq!(event.invocation, cmd.fence.invocation);
    assert_eq!(event.epoch, cmd.fence.epoch);
    assert!(event.succeeded);
    assert_eq!(event.outcome_digest, cmd.outcome);
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    assert_eq!(
        archive
            .read_batch_references(&reopened_batch)
            .unwrap()
            .as_ref(),
        Some(&archive_pins)
    );
    let bytes = read_operand(&reference_path, &reference_digest).unwrap();
    let reference: Reference = decode(&bytes).unwrap();
    assert_eq!(encode(&reference).unwrap(), bytes);
    let replay = |workspace: &Path, reference_pin: &str, policy_pin: &str| {
        let bytes = read_operand(&reference_path, reference_pin)?;
        let reference: Reference = decode(&bytes)?;
        let assessment = reference.assess(
            policy_pin,
            &read_operand(&policy_path, policy_pin)?,
            &point.accepted.completion,
            &point.materialization,
            workspace,
        )?;
        let reopened_digest = blob_digest(&bytes);
        AcceptedClosure::new(&point.accepted.completion, Some(&reopened_digest))
            .require_replay(&committed)?;
        Ok(assessment)
    };
    let reopen = |workspace: &Path| replay(workspace, &reference_digest, &policy_digest);
    assert_eq!(reopen(&retained), Ok(expected));
    let absent = AcceptedClosure::new(&point.accepted.completion, None);
    assert_eq!(absent.require_replay(&committed), Err(NOT_BOUND));
    assert_eq!(
        AcceptedClosure::new(&point.accepted.completion, Some(&reference_digest))
            .require_replay(&absent.commitment().unwrap()),
        Err(NOT_BOUND)
    );

    // The existing source root walker proves the selected Result and exact
    // producer even after a different publication has become current.
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(&retained, &profile).unwrap();
    let acceptance = &reference.source.coverage.acceptance_event_id;
    let operation = snapshot.read_operation().unwrap();
    let contains_original = |selected| -> Result<bool> {
        let mut found = false;
        publication::visit_retained_results(
            &snapshot.connection,
            &profile,
            snapshot.cut,
            selected,
            &mut |id, producer| {
                found |= id == reference.source.subject.result_id
                    && producer == reference.source.producer;
                Ok(())
            },
        )?;
        Ok(found)
    };
    let both = contains_original(Some((acceptance.as_str(), true)))
        .and_then(|selected| contains_original(None).map(|current| (selected, current)));
    assert_eq!(
        operation.finish(&snapshot.connection, both).unwrap(),
        (true, false)
    );
    assert_eq!(
        snapshot
            .retention_pin_preview(
                &RetentionRoot::Acceptance(acceptance.clone()),
                RetentionPinAction::Pin
            )
            .unwrap_err(),
        Error("UNSUPPORTED_STORE_CONTRACT")
    );
    drop(snapshot);

    let policy_bytes = read_operand(&policy_path, &policy_digest).unwrap();
    let assess = |candidate: &Reference, cmd: &Completion, output: &NativeMaterialization| {
        candidate.assess(&policy_digest, &policy_bytes, cmd, output, &retained)
    };
    let mut wrong: Reference = decode(&bytes).unwrap();
    wrong.source.subject.result_id = format!("result:{}", blob_digest(b"other"));
    assert_eq!(assess(&wrong, &cmd, &output), Err(NOT_BOUND));
    let mut wrong: Reference = decode(&bytes).unwrap();
    wrong.source.coverage = coverage(&selectors["equal_result_successor"]);
    assert_eq!(assess(&wrong, &cmd, &output), Err(MISSING));
    let mut wrong_fence = cmd.clone();
    wrong_fence.fence.worker_incarnation.push_str("-other");
    assert_eq!(assess(&reference, &wrong_fence, &output), Err(NOT_BOUND));
    assert_eq!(wrong_fence.outcome, point.accepted.completion.outcome);
    assert_eq!(
        AcceptedClosure::new(&wrong_fence, Some(&reference_digest)).require_replay(&committed),
        Err(NOT_BOUND)
    );
    let mut wrong: Reference = decode(&bytes).unwrap();
    wrong.subject.result_id = format!("result:{}", blob_digest(b"other"));
    assert_eq!(assess(&wrong, &cmd, &output), Err(NOT_BOUND));
    let mut wrong: Reference = decode(&bytes).unwrap();
    wrong.coordinate = format!("asset_coordinate:{}", blob_digest(b"other"));
    assert_eq!(assess(&wrong, &cmd, &output), Err(NOT_BOUND));
    let successor = reader.materializations(&newer.commit).unwrap().remove(0);
    assert_eq!(successor.artifact, output.artifact);
    assert_eq!(assess(&reference, &newer, &successor), Err(NOT_BOUND));
    assert!(reopen(&fixtures.join("short/workspace")).is_err());
    let unmounted = root.join("unmounted-source");
    fs::rename(&retained, &unmounted).unwrap();
    assert!(reopen(&retained).is_err()); // the original workspace is still available
    assert!(recovering.reopen(&output).is_err());
    assert!(recovering.reconcile().is_err());
    fs::rename(&unmounted, &retained).unwrap();

    let mut changed = policy;
    changed.evaluated_at = EXPIRES_AT;
    let changed_bytes = encode(&changed).unwrap();
    let changed_digest = blob_digest(&changed_bytes);
    fs::write(&policy_path, &changed_bytes).unwrap();
    assert_eq!(reopen(&source_path), Err(NOT_BOUND));
    let mut wrong: Reference = decode(&bytes).unwrap();
    wrong.policy_digest = changed_digest.clone();
    let changed_reference_bytes = encode(&wrong).unwrap();
    let changed_reference_digest = blob_digest(&changed_reference_bytes);
    fs::write(&reference_path, &changed_reference_bytes).unwrap();
    assert_eq!(
        read_operand(&reference_path, &reference_digest),
        Err(NOT_BOUND)
    );
    assert_eq!(
        wrong.assess(&policy_digest, &changed_bytes, &cmd, &output, &source_path),
        Err(NOT_BOUND)
    );
    // A deliberately different trusted pin changes the computation, not the
    // accepted Result. It is not a replay of the original closure.
    assert_eq!(
        wrong.assess(
            &changed_digest,
            &changed_bytes,
            &point.accepted.completion,
            &point.materialization,
            &retained,
        ),
        Ok(object!({"status":"EXPIRED","reaches_horizon":true}))
    );
    // Both substituted pins resolve and authenticate for the exact same
    // ordinary Completion, but they cannot replace the accepted attachment.
    assert_eq!(
        replay(&retained, &changed_reference_digest, &changed_digest),
        Err(NOT_BOUND)
    );
    fs::write(&reference_path, &bytes).unwrap();
    fs::remove_file(&policy_path).unwrap();
    assert_eq!(reopen(&source_path), Err(MISSING));
    let mut with_verdict: Value = serde_json::from_slice(&bytes).unwrap();
    with_verdict["verdict"] = "FRESH".into();
    assert_eq!(
        decode::<Reference>(&encode(&with_verdict).unwrap()).unwrap_err(),
        INVALID
    );
    assert_eq!(
        decode::<Reference>(&vec![b' '; LIMIT + 1]).unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    fs::remove_file(&reference_path).unwrap();
    assert_eq!(
        read_operand(&reference_path, &reference_digest),
        Err(MISSING)
    );
    let parquet = archive_dir.join(&archive_pins.parquet.path);
    let unmounted = root.join("unmounted-parquet");
    fs::rename(&parquet, &unmounted).unwrap();
    assert!(archive.read_batch_references(&reopened_batch).is_err());
    fs::rename(&unmounted, &parquet).unwrap();
    fs::write(&reference_path, &bytes).unwrap();
    fs::write(&policy_path, &policy_bytes).unwrap();
    assert_eq!(reopen(&retained).unwrap()["status"], "FRESH");
    assert_eq!(recovering.reopen(&output).unwrap()["status"], "FRESH");
    assert_eq!(
        archive
            .read_batch_references(&reopened_batch)
            .unwrap()
            .as_ref(),
        Some(&archive_pins)
    );
    println!(
        "custody original_commit={}: missing receipt, ordinary-only receipt and archive ACK retained both holds; matching attachment transferred custody without release\nbatch={} accepted_closure={committed}\nreference={reference_digest} {}\npolicy={policy_digest} {}\narchive={archive_pins:?}",
        cmd.commit,
        batch.batch_id,
        String::from_utf8_lossy(&bytes),
        String::from_utf8_lossy(&policy_bytes)
    );
    if std::env::var_os("FRESHNESS_KEEP_CLOSURE").is_some() {
        scratch.retain();
    }
}
