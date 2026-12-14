//! Stock local capture of an owner-attested first source window.
//! The deployment owner retains both operands in separate immutable CAS roots.
use super::{CommandError, Receipt, Rejection, Result, SqliteTaskStore, materialization, require};
use crate::{
    capture_prefix::{
        Attestation, CAPTURE_REFERENCE, CaptureReference, LIMIT, MAX_UNIX_SECOND, NOT_BOUND,
        Policy, Snapshot, capture_at, commitment, decode, encode, observe_attested,
    },
    native_artifacts::LocalArtifacts,
};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Completion, EmptyCapture, InvocationId},
    result_bundle::{EmptyOutputSlot, NativeMaterialization, ResultBundle},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

pub use crate::capture_prefix::STREAM as SOURCE;
pub const OPERAND_LIMIT: usize = LIMIT;
pub const SOURCE_HOLD: &str = "event-time-source";
pub const POLICY_HOLD: &str = "event-time-policy";
pub use flow_model::native_task::STOCK_INBOX_CAPTURE_RUN as RUN;
pub const TASK: &str = "poll-attested";

mod recovery;
pub(super) use recovery::{RestorableCapture, read_recovery_history};
mod catalog;
pub use catalog::CatalogAttestedCaptureSelection;

fn capture_hold_root(path: &Path) -> Result<&Path> {
    require(path.is_absolute() && path.file_name().is_some_and(|name| name == "native.sqlite"))?;
    path.parent().ok_or(Rejection::Invalid.into())
}

#[derive(Clone, Copy)]
pub struct Pins<'a> {
    pub snapshot: &'a str,
    pub attestation: &'a str,
    pub policy: &'a str,
}

impl Pins<'_> {
    pub fn capture(&self) -> std::result::Result<EmptyCapture, Error> {
        if ![self.attestation, self.policy]
            .into_iter()
            .all(super::valid_digest)
        {
            return Err(NOT_BOUND);
        }
        capture_at(0, self.snapshot)
    }

    pub fn definition(&self) -> String {
        blob_digest(
            format!(
                "rustflow/attested-capture/v1\0{}\0{}\0{}",
                self.snapshot, self.attestation, self.policy
            )
            .as_bytes(),
        )
    }
}

pub(super) fn selected(id: &InvocationId) -> bool {
    id.run == RUN && id.task == TASK
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Holds {
    snapshot: HeldObject,
    attestation: HeldObject,
    policy: HeldObject,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeldObject {
    digest: String,
    bytes: u64,
}

impl HeldObject {
    fn read(
        &self,
        cas: &LocalArtifacts,
        namespace: &str,
        deadline: Instant,
        durable: bool,
    ) -> std::result::Result<Vec<u8>, Error> {
        let reference = ArtifactRef::local(namespace, &self.digest, self.bytes)?;
        if durable {
            cas.verify_durable(&reference, LIMIT as u64, deadline)?;
        }
        cas.read_verified(&reference, LIMIT as u64, deadline)
    }
}

impl Holds {
    fn pins(&self) -> Pins<'_> {
        Pins {
            snapshot: &self.snapshot.digest,
            attestation: &self.attestation.digest,
            policy: &self.policy.digest,
        }
    }

    fn reopen(
        &self,
        root: &Path,
        namespace: &str,
        deadline: Instant,
        durable: bool,
    ) -> std::result::Result<Operands, Error> {
        let source = LocalArtifacts::open(&root.join(SOURCE_HOLD), namespace)?;
        let policy = LocalArtifacts::open(&root.join(POLICY_HOLD), namespace)?;
        operands(
            self.pins(),
            &self.snapshot.read(&source, namespace, deadline, durable)?,
            &self
                .attestation
                .read(&source, namespace, deadline, durable)?,
            &self.policy.read(&policy, namespace, deadline, durable)?,
        )
    }
}

struct Operands {
    policy: Policy,
    attestation: Attestation,
    capture: EmptyCapture,
    rows: Vec<u8>,
    assessment: Value,
}

fn operands(
    pins: Pins<'_>,
    snapshot: &[u8],
    attestation: &[u8],
    policy: &[u8],
) -> std::result::Result<Operands, Error> {
    for (bytes, pin) in [
        (snapshot, pins.snapshot),
        (attestation, pins.attestation),
        (policy, pins.policy),
    ] {
        if bytes.len() > LIMIT {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if blob_digest(bytes) != pin {
            return Err(NOT_BOUND);
        }
    }
    let snapshot: Snapshot = decode(snapshot)?;
    let attestation: Attestation = decode(attestation)?;
    let policy: Policy = decode(policy)?;
    let (capture, rows, assessment) = observe_attested(&attestation, &snapshot, &policy)?;
    if capture != pins.capture()? {
        return Err(NOT_BOUND);
    }
    Ok(Operands {
        policy,
        attestation,
        capture,
        rows,
        assessment,
    })
}

/// Opaque preparation: verifying source and policy files is required before
/// acquiring the durable holds; caller-supplied digests alone cannot accept.
pub struct HeldCapture {
    holds: Holds,
    pub capture: EmptyCapture,
    pub rows: Vec<u8>,
}

impl HeldCapture {
    pub fn pins(&self) -> Pins<'_> {
        self.holds.pins()
    }
}

impl SqliteTaskStore {
    fn capture_hold_root(&self) -> Result<&Path> {
        capture_hold_root(Path::new(self.conn.path().ok_or(Rejection::Invalid)?))
    }

    /// Verify and retain the owner-provided source and policy before admission.
    /// Copies are immutable and never released by this operation, even on error.
    #[allow(
        clippy::too_many_arguments,
        reason = "independent source and policy pins and contents"
    )]
    pub fn hold_capture_prefix(
        &self,
        pins: Pins<'_>,
        snapshot: &[u8],
        attestation: &[u8],
        policy: &[u8],
        invocation: &InvocationId,
        slot: &EmptyOutputSlot,
        deadline: Instant,
    ) -> Result<HeldCapture> {
        require(selected(invocation) && matches!(self.schema, super::NativeSchema::Configured))?;
        if self.checkpoint(SOURCE)? != Default::default() {
            return Err(Rejection::Stale.into());
        }
        let checked =
            operands(pins, snapshot, attestation, policy).map_err(CommandError::Artifact)?;
        checked
            .policy
            .check_binding(
                &self.deployment,
                invocation,
                &slot.coordinate,
                &slot.binding,
            )
            .map_err(CommandError::Artifact)?;
        let namespace = &self.deployment.namespace;
        let root = self.capture_hold_root()?;
        let source = LocalArtifacts::open(&root.join(SOURCE_HOLD), namespace)
            .map_err(CommandError::Artifact)?;
        let policy_root = LocalArtifacts::open(&root.join(POLICY_HOLD), namespace)
            .map_err(CommandError::Artifact)?;
        let hold = |cas: &LocalArtifacts, bytes: &[u8]| {
            cas.install(bytes, LIMIT as u64, deadline)
                .map(|reference| HeldObject {
                    digest: reference.blob_digest().into(),
                    bytes: reference.byte_count(),
                })
                .map_err(CommandError::Artifact)
        };
        Ok(HeldCapture {
            holds: Holds {
                snapshot: hold(&source, snapshot)?,
                attestation: hold(&source, attestation)?,
                policy: hold(&policy_root, policy)?,
            },
            capture: checked.capture,
            rows: checked.rows,
        })
    }

    /// Metadata-only proof of an already accepted attested poll. This path
    /// cannot make progress or reconstruct missing hold objects.
    pub fn check_capture_prefix_replay(
        &self,
        capture: &EmptyCapture,
        commit: &str,
        pins: Pins<'_>,
    ) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        let revision = capture.revision().ok_or(Rejection::Invalid)?;
        let (batch, receipt) = Self::select_capture_landing_at(
            &tx,
            &self.deployment,
            &capture.source,
            revision,
            commit,
        )?;
        let point = Self::read_prefix_attachment_at(&tx, &batch.capture, &receipt)?;
        let attachment = point.attachment.ok_or(Rejection::Conflict)?;
        let retained = attachment.evidence.holds.pins();
        require(
            batch.capture == *capture
                && retained.snapshot == pins.snapshot
                && retained.attestation == pins.attestation
                && retained.policy == pins.policy,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Complete the ordinary fenced capture with an authenticated closure.
    pub fn complete_attested_capture_batch(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        held: HeldCapture,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let output = batch_output(completion, bundle, &held.capture)?;
        let pins = held.holds.pins();
        let evidence = StoredEvidence {
            reference: CaptureReference {
                format: CAPTURE_REFERENCE.into(),
                accepted: completion.clone(),
                capture: held.capture,
                coordinate: output.coordinate.clone(),
                binding: output.binding.clone(),
                subject: output.check_subject(),
                attestation_digest: pins.attestation.into(),
                policy_digest: pins.policy.into(),
            },
            holds: held.holds,
        };
        evidence
            .assess(self.capture_hold_root()?, &output, deadline, false)
            .map_err(CommandError::Artifact)?;
        materialization::verify_local_outputs(bundle, cas, LIMIT as u64, deadline)?;
        let attachment = Attachment::new(evidence).map_err(CommandError::Artifact)?;
        self.complete_with(
            completion,
            Some(bundle),
            Some(&attachment.evidence.reference.capture),
            None,
            &attachment,
            None,
            None,
        )
    }

    fn read_prefix_attachment_at(
        tx: &Connection,
        capture: &EmptyCapture,
        receipt: &Receipt,
    ) -> Result<LandingProof> {
        let commit = &receipt.completion.commit;
        let bundle =
            Self::read_bundle_at(tx, &receipt.completion.fence.deployment.namespace, commit)?
                .ok_or(CommandError::Format)?;
        let output = batch_output(&receipt.completion, &bundle, capture)?;
        let Some((bytes, stored_commitment)) = read_attachment(tx, commit)? else {
            if selected(&receipt.completion.fence.invocation) {
                return Err(CommandError::Format);
            }
            return Ok(LandingProof {
                output,
                attachment: None,
            });
        };
        let evidence: StoredEvidence = decode(&bytes).map_err(|_| CommandError::Format)?;
        evidence
            .check(&receipt.completion, &output, capture)
            .map_err(|_| CommandError::Format)?;
        if attachment_commitment(&receipt.completion, &bytes).map_err(|_| CommandError::Format)?
            != stored_commitment
            || super::read_invocation(tx, &receipt.completion.fence.invocation)?.is_none_or(
                |invocation| invocation.invocation.definition != evidence.holds.pins().definition(),
            )
        {
            return Err(CommandError::Format);
        }
        Ok(LandingProof {
            output,
            attachment: Some(Attachment {
                evidence,
                bytes,
                commitment: stored_commitment,
            }),
        })
    }

    pub fn read_capture_event_time(
        &self,
        source: &str,
        revision: i64,
        commit: &str,
        materialization: &str,
        evaluated_at: u64,
        deadline: Instant,
    ) -> Result<Value> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && evaluated_at <= MAX_UNIX_SECOND
                && flow_model::asset::content_ref(materialization, "materialization").is_ok(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let (capture, receipt, proof) =
            self.select_event_time_at(&tx, source, revision, commit, materialization)?;
        tx.commit()?;
        proof.report(self, &capture, &receipt, evaluated_at, deadline)
    }

    fn select_event_time_at(
        &self,
        tx: &Connection,
        source: &str,
        revision: i64,
        commit: &str,
        materialization: &str,
    ) -> Result<(EmptyCapture, Receipt, LandingProof)> {
        let (batch, receipt) =
            Self::select_capture_landing_at(tx, &self.deployment, source, revision, commit)?;
        let proof = Self::read_prefix_attachment_at(tx, &batch.capture, &receipt)?;
        require(proof.output.id == materialization)?;
        Ok((batch.capture, receipt, proof))
    }
}

struct LandingProof {
    output: NativeMaterialization,
    attachment: Option<Attachment>,
}

impl LandingProof {
    fn report(
        &self,
        store: &SqliteTaskStore,
        capture: &EmptyCapture,
        receipt: &Receipt,
        evaluated_at: u64,
        deadline: Instant,
    ) -> Result<Value> {
        let freshness = if let Some(attachment) = &self.attachment {
            let evidence = &attachment.evidence;
            let operands = evidence
                .assess(store.capture_hold_root()?, &self.output, deadline, false)
                .map_err(CommandError::Artifact)?;
            require(operands.policy.evaluated_at == evaluated_at)?;
            json!({
                "assessment": operands.assessment,
                "snapshot_sha256": evidence.holds.snapshot.digest,
                "attestation_sha256": evidence.holds.attestation.digest,
                "policy_sha256": evidence.holds.policy.digest,
                "observed_at": operands.attestation.observed_at,
                "complete_before": operands.attestation.complete_before,
                "required_before": operands.policy.required_before,
                "expires_at": operands.policy.expires_at,
            })
        } else {
            json!({"assessment": {"status":"UNKNOWN","reason":"NO_ACCEPTED_SOURCE_ATTESTATION"}})
        };
        Ok(json!({
            "version": 1, "basis": "owner_attested_event_time_prefix", "evaluated_at": evaluated_at,
            "evidence": {
                "source": capture.source, "revision": capture.revision().ok_or(CommandError::Format)?.to_string(),
                "schema": capture.schema, "window": capture.window, "cursor": capture.next_cursor,
                "materialization": self.output.id, "result": self.output.check_subject().result_id, "receipt": receipt,
                "closure_commitment": self.attachment.as_ref().map(|value| value.commitment.as_str()),
            },
            "freshness": freshness,
        }))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredEvidence {
    reference: CaptureReference,
    holds: Holds,
}

impl StoredEvidence {
    fn check(
        &self,
        completion: &Completion,
        output: &NativeMaterialization,
        capture: &EmptyCapture,
    ) -> std::result::Result<(), Error> {
        self.reference.check_target(completion, output, capture)?;
        let pins = self.holds.pins();
        if !selected(&completion.fence.invocation)
            || capture != &pins.capture()?
            || pins.attestation != self.reference.attestation_digest
            || pins.policy != self.reference.policy_digest
            || [
                &self.holds.snapshot,
                &self.holds.attestation,
                &self.holds.policy,
            ]
            .into_iter()
            .any(|object| !(1..=LIMIT as u64).contains(&object.bytes))
        {
            return Err(NOT_BOUND);
        }
        Ok(())
    }

    fn assess(
        &self,
        root: &Path,
        output: &NativeMaterialization,
        deadline: Instant,
        durable: bool,
    ) -> std::result::Result<Operands, Error> {
        let completion = &self.reference.accepted;
        self.check(completion, output, &self.reference.capture)?;
        let checked = self.holds.reopen(
            root,
            &completion.fence.deployment.namespace,
            deadline,
            durable,
        )?;
        checked.policy.check_target(completion, output)?;
        if self.reference.capture != checked.capture
            || output.artifact.blob_digest() != blob_digest(&checked.rows)
            || output.artifact.byte_count() != checked.rows.len() as u64
        {
            return Err(NOT_BOUND);
        }
        Ok(checked)
    }
}

pub(super) struct Attachment {
    evidence: StoredEvidence,
    pub(super) bytes: Vec<u8>,
    pub(super) commitment: String,
}

impl Attachment {
    fn new(evidence: StoredEvidence) -> std::result::Result<Self, Error> {
        let bytes = encode(&evidence)?;
        let commitment = attachment_commitment(&evidence.reference.accepted, &bytes)?;
        Ok(Self {
            evidence,
            bytes,
            commitment,
        })
    }

    pub(super) fn check(
        &self,
        tx: &Connection,
        completion: &Completion,
        bundle: &ResultBundle,
        capture: &EmptyCapture,
    ) -> Result<()> {
        let output = batch_output(completion, bundle, capture)?;
        self.evidence
            .check(completion, &output, capture)
            .map_err(|_| Rejection::Conflict)?;
        let invocation =
            super::read_invocation(tx, &completion.fence.invocation)?.ok_or(Rejection::Stale)?;
        require(invocation.invocation.definition == self.evidence.holds.pins().definition())
    }
}

fn attachment_commitment(
    completion: &Completion,
    bytes: &[u8],
) -> std::result::Result<String, Error> {
    commitment(completion, Some(&blob_digest(bytes)))
}

fn batch_output(
    completion: &Completion,
    bundle: &ResultBundle,
    capture: &EmptyCapture,
) -> Result<NativeMaterialization> {
    require(
        bundle.workspace() == completion.fence.deployment.namespace
            && bundle.status() == completion.status
            && capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .as_ref()
                == Some(&completion.outcome)
            && materialization::local_outputs(bundle).is_some_and(|outputs| outputs.len() == 1),
    )?;
    let [output] = NativeMaterialization::from_accepted_bundle(&completion.commit, bundle)
        .try_into()
        .map_err(|_| Rejection::Invalid)?;
    Ok(output)
}

pub(super) fn read_attachment(
    conn: &Connection,
    commit: &str,
) -> Result<Option<(Vec<u8>, String)>> {
    let (present, bytes, digest): (bool, Option<Vec<u8>>, Option<String>) = conn.query_row(
        "SELECT freshness_v1_reference IS NOT NULL OR freshness_v1_commitment IS NOT NULL,
                CASE WHEN octet_length(freshness_v1_reference) BETWEEN 1 AND ?2 THEN freshness_v1_reference END,
                CASE WHEN octet_length(freshness_v1_commitment) = 71 THEN freshness_v1_commitment END
         FROM accepted WHERE commit_id = ?1",
        params![commit, LIMIT as i64],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (present, bytes, digest) {
        (false, None, None) => Ok(None),
        (true, Some(bytes), Some(digest)) if super::valid_digest(&digest) => {
            Ok(Some((bytes, digest)))
        }
        _ => Err(CommandError::Format),
    }
}

pub(super) fn refuse_restore(conn: &Connection) -> Result<()> {
    if present(conn)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    if conn.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))?
        != super::FORMAT_VERSION
    {
        return Ok(false);
    }
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM accepted WHERE freshness_v1_reference IS NOT NULL
              UNION ALL SELECT 1 FROM invocation WHERE run = ?1 AND task = ?2)",
        params![RUN, TASK],
        |row| row.get::<_, bool>(0),
    )?)
}
