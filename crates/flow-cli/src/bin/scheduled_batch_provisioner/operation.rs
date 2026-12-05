use super::{
    private_operator_config::{read_private_config, read_private_file},
    schedule_profile::Config,
};
use flow_core::schedule::{DailyCivilSchedule, ScheduleAdmission};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, EmptyCapture, InvocationId, OutcomeStatus, Receipt, TaskCommands,
        trigger_run_id, valid_digest,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::SqliteTaskStore,
    schedule_wake::{BatchOperands, CallerCommandFiles, RetainedBatchOccurrence},
};
use rustix::fs::{self, FlockOperation, Mode, OFlags};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const TRIGGER: &str = "daily";
const DAY: i64 = 86_400;
const KEY: &str = "schedule-tick-v1:86400";
const TASK: &str = "poll-orders";
const SOURCE: &str = "sample-orders-v1";
const ASSET: &str = "scheduled-order-landing";
const READER: &[u8] = b"fixture-admitted-order-source-reader-v1";
const COLUMNS: [[&str; 2]; 3] = [
    ["seq", "uint64"],
    ["order", "string"],
    ["quantity", "uint32"],
];
const LIMIT: u64 = 4096;

const CONFIG: Error = Error("INVALID_SCHEDULED_BATCH_CONFIG");
const HANDOFF: Error = Error("SCHEDULED_BATCH_HANDOFF_REFUSED");
const BINDING: Error = Error("SCHEDULED_BATCH_BINDING_MISMATCH");
const NATIVE: Error = Error("SCHEDULED_BATCH_NATIVE_REFUSED");
const OBSERVATION: Error = Error("SCHEDULED_BATCH_OBSERVATION_REFUSED");
const MEMBER: Error = Error("SCHEDULED_BATCH_MEMBER_REFUSED");
const RESOLVE_ONLY: Error = Error("SCHEDULED_BATCH_RESOLVE_ONLY");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u8,
    schedule_profile: PathBuf,
    evaluation_id: String,
    snapshot_digest: String,
    member_digest: String,
    member_length: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    sealed_through: u64,
    columns: [[String; 2]; 3],
    changes: [Change; 1],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Change {
    seq: u64,
    order: String,
    quantity: u32,
}

struct Prepared {
    predecessor: Checkpoint,
    capture: EmptyCapture,
    outputs: MaterializedOutputContract,
    bundle: ResultBundle,
    member: ArtifactRef,
    expected: InvocationId,
    outcome: String,
}

impl Prepared {
    fn new(binding: &Binding, schedule: &DailyCivilSchedule<'_>) -> Result<Self, Error> {
        let run = trigger_run_id(NAMESPACE, TRIGGER, KEY).ok_or(BINDING)?;
        let capture = EmptyCapture {
            source: SOURCE.into(),
            expected_revision: 0,
            next_cursor: blob_digest(
                format!("fixture-order-sequence-v1\0{SOURCE}\0{}", 1).as_bytes(),
            ),
            window: pin(&(
                "fixture-order-snapshot-range-v1",
                SOURCE,
                0,
                1,
                &binding.snapshot_digest,
            ))?,
            schema: pin(&("fixture-order-columns-v1", COLUMNS))?,
        };
        let slot = EmptyOutputSlot {
            asset: ASSET.into(),
            coordinate: format!("asset_coordinate:{}", blob_digest(ASSET.as_bytes())),
            binding: format!("asset_binding:{}", blob_digest(READER)),
        };
        let outputs = MaterializedOutputContract::new(vec![slot.clone()]).map_err(|_| BINDING)?;
        let member = ArtifactRef::local(NAMESPACE, &binding.member_digest, binding.member_length)
            .map_err(|_| BINDING)?;
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(member.clone()),
                }],
            },
        )
        .map_err(|_| BINDING)?;
        let expected = schedule.target().invocation(&run).ok_or(BINDING)?.id;
        let outcome = capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .ok_or(BINDING)?;
        Ok(Self {
            predecessor: Checkpoint::default(),
            capture,
            outputs,
            bundle,
            member,
            expected,
            outcome,
        })
    }

    fn operands(&self) -> BatchOperands<'_> {
        BatchOperands {
            predecessor: &self.predecessor,
            capture: &self.capture,
            outputs: &self.outputs,
            bundle: &self.bundle,
        }
    }

    fn verify_source(
        &self,
        directory: &Path,
        binding: &Binding,
        uid: u32,
    ) -> Result<Vec<u8>, Error> {
        let bytes = read_private_file(&directory.join("sample-orders.json"), uid, LIMIT)
            .map_err(|_| OBSERVATION)?;
        if blob_digest(&bytes) != binding.snapshot_digest {
            return Err(OBSERVATION);
        }
        let snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(|_| OBSERVATION)?;
        let [row] = &snapshot.changes;
        if snapshot.stream != SOURCE
            || snapshot.sealed_through != 1
            || snapshot.columns != COLUMNS
            || row.seq != 1
            || row.order.is_empty()
            || row.order.len() > 64
            || !row
                .order
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            || row.quantity == 0
        {
            return Err(OBSERVATION);
        }
        let rows = serde_json::to_vec(&snapshot.changes).map_err(|_| OBSERVATION)?;
        let actual = ArtifactRef::local(NAMESPACE, &blob_digest(&rows), rows.len() as u64);
        if actual.as_ref() != Ok(&self.member) {
            return Err(MEMBER);
        }
        Ok(rows)
    }

    /// Metadata only. Join the exact invocation's original acceptance,
    /// bundle and single source revision; never rely on an unscoped receipt.
    fn read_receipt(
        &self,
        store: &SqliteTaskStore,
        id: &InvocationId,
    ) -> Result<Option<Receipt>, Error> {
        if id != &self.expected {
            return Err(BINDING);
        }
        let task = store
            .read_catalog_invocation(id)
            .map_err(|_| NATIVE)?
            .ok_or(NATIVE)?;
        let Some(receipt) = task.accepted else {
            return Ok(None);
        };
        let completion = &receipt.completion;
        if task.recovery_hold.is_some()
            || completion.fence.deployment != *store.deployment()
            || completion.fence.invocation != self.expected
            || completion.fence.epoch != 1
            || completion.commit != format!("local:{}", completion.fence.attempt)
            || completion.status != OutcomeStatus::Succeeded
            || completion.outcome != self.outcome
            || store
                .lookup_bundle(&completion.commit)
                .map_err(|_| NATIVE)?
                .as_ref()
                != Some(&self.bundle)
        {
            return Err(BINDING);
        }
        let page = store.capture_batches(SOURCE, 1, 0, 1).map_err(|_| NATIVE)?;
        let [batch] = page.batches.as_slice() else {
            return Err(BINDING);
        };
        let materializations =
            NativeMaterialization::from_accepted_bundle(&completion.commit, &self.bundle);
        if batch.commit != completion.commit
            || batch.capture != self.capture
            || batch.materializations != materializations
        {
            return Err(BINDING);
        }
        Ok(Some(receipt))
    }
}

fn pin(value: &impl Serialize) -> Result<String, Error> {
    Ok(blob_digest(
        &serde_json::to_vec(value).map_err(|_| BINDING)?,
    ))
}

fn enrolled_owner() -> Result<u32, Error> {
    // This is a deployment build input, never a runtime env/config override.
    let owner = option_env!("RUSTFLOW_SCHEDULED_BATCH_OWNER_UID")
        .and_then(|uid| uid.parse::<u32>().ok())
        .filter(|uid| *uid != 0 && *uid != u32::MAX)
        .ok_or(Error("SCHEDULED_BATCH_UNPROVISIONED_BUILD"))?;
    if rustix::process::getuid().as_raw() != owner || rustix::process::geteuid().as_raw() != owner {
        return Err(Error("SCHEDULED_BATCH_WRONG_OWNER"));
    }
    Ok(owner)
}

pub(super) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let uid = enrolled_owner()?;
    let (accept, path) = match args {
        [action, path] if action == "accept" => (true, path),
        [action, path] if action == "resolve" => (false, path),
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let binding: Binding = read_private_config(Path::new(path), uid, LIMIT).map_err(|_| CONFIG)?;
    if binding.version != 1
        || !valid_digest(&binding.snapshot_digest)
        || !valid_digest(&binding.member_digest)
        || !(1..=LIMIT).contains(&binding.member_length)
    {
        return Err(CONFIG);
    }
    let config = Config::read(&binding.schedule_profile, uid).map_err(|_| CONFIG)?;
    config.validate_database(uid).map_err(|_| CONFIG)?;
    let deployment = config.deployment();
    let directory = config.native_db.parent().ok_or(CONFIG)?;
    if deployment.namespace != NAMESPACE
        || config
            .wake
            .as_ref()
            .is_some_and(|wake| !wake.is_valid() || wake.observed_utc != DAY)
        || !std::fs::symlink_metadata(directory).is_ok_and(|meta| meta.mode() & 0o777 == 0o700)
    {
        return Err(CONFIG);
    }
    let mut budget = 1_000_000usize;
    let mut charge = |n| {
        budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    let calendar = config.calendar(&mut charge)?;
    let schedule = config.schedule(&calendar, &mut charge)?;
    if schedule.trigger() != TRIGGER || schedule.target().task != TASK {
        return Err(CONFIG);
    }
    let prepared = Prepared::new(&binding, &schedule)?;
    let handoff_path = &config.commands_dir;
    trusted_parents(&handoff_path.join("wake.command"), uid).map_err(|_| CONFIG)?;
    let locked = fs::open(
        handoff_path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| CONFIG)?;
    fs::flock(
        &locked,
        if accept {
            FlockOperation::NonBlockingLockExclusive
        } else {
            FlockOperation::NonBlockingLockShared
        },
    )
    .map_err(|_| Error("SCHEDULED_BATCH_HANDOFF_BUSY"))?;
    let files = CallerCommandFiles::open(handoff_path).map_err(|_| CONFIG)?;
    let read = || -> Result<SqliteTaskStore, Error> {
        let store = SqliteTaskStore::open_read_only(&config.native_db).map_err(|_| NATIVE)?;
        if store.deployment() != &deployment {
            return Err(BINDING);
        }
        Ok(store)
    };
    let reader = read()?;
    let occurrence = files
        .retained_batch_occurrence(
            &reader,
            &schedule,
            &binding.evaluation_id,
            DAY,
            KEY,
            &mut charge,
        )
        .map_err(|_| HANDOFF)?;
    let operands = prepared.operands();
    let admitted = occurrence
        .resolve(&reader, &schedule, &operands)
        .map_err(|_| BINDING)?;
    let receipt = match (accept, admitted) {
        (false, None) => None,
        (false, Some(id)) => prepared.read_receipt(&reader, &id)?,
        (true, Some(_)) => return Err(RESOLVE_ONLY),
        (true, None) => {
            drop(reader);
            let rows = prepared.verify_source(directory, &binding, uid)?;
            let artifacts =
                LocalArtifacts::open(&directory.join("cas"), NAMESPACE).map_err(|_| MEMBER)?;
            let accepted = accept_once(
                &config.native_db,
                &occurrence,
                &schedule,
                &prepared,
                &artifacts,
                &rows,
                &mut charge,
            )?;
            // Reopen and compare the persisted outcome independently of the
            // acceptance acknowledgment, without a new claim or source read.
            let reader = read()?;
            let id = occurrence
                .resolve(&reader, &schedule, &operands)
                .map_err(|_| BINDING)?
                .ok_or(NATIVE)?;
            let retained = prepared.read_receipt(&reader, &id)?.ok_or(NATIVE)?;
            if retained != accepted {
                return Err(BINDING);
            }
            Some(retained)
        }
    };
    Ok(match receipt {
        None => json!({"status":"inconclusive","receipt":null}),
        Some(receipt) => json!({
            "status":"retained",
            "evaluation_id":binding.evaluation_id,
            "request_key":KEY,
            "receipt":receipt,
            "capture":{
                "source":SOURCE,
                "revision":1,
                "cursor":prepared.capture.next_cursor,
                "window":prepared.capture.window,
                "schema":prepared.capture.schema,
                "member":prepared.member.to_value()
            }
        }),
    })
}

fn accept_once(
    db: &Path,
    occurrence: &RetainedBatchOccurrence,
    schedule: &DailyCivilSchedule<'_>,
    prepared: &Prepared,
    artifacts: &LocalArtifacts,
    rows: &[u8],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Receipt, Error> {
    let deadline = || Instant::now() + Duration::from_secs(5);
    if artifacts
        .read_verified(&prepared.member, LIMIT, deadline())
        .map_err(|_| MEMBER)?
        != rows
    {
        return Err(MEMBER);
    }
    let mut store = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
    // Native admission independently checks the complete typed declaration,
    // exact retained selection, active deployment, and live predecessor.
    let admitted = occurrence
        .admit(&mut store, schedule, &prepared.operands(), charge)
        .map_err(|_| Error("SCHEDULED_BATCH_ADMISSION_UNCONFIRMED"))?;
    if admitted != ScheduleAdmission::Admitted(prepared.expected.clone()) {
        return Err(BINDING);
    }
    let worker = store
        .register_worker("private-scheduled-batch")
        .map_err(|_| NATIVE)?;
    let claim = store
        .claim(&prepared.expected, &worker, 35_000)
        .map_err(|_| NATIVE)?
        .ok_or(RESOLVE_ONLY)?;
    let expected = schedule
        .target()
        .invocation(&prepared.expected.run)
        .ok_or(BINDING)?;
    if claim.invocation != expected
        || claim.fence.deployment != *store.deployment()
        || claim.fence.invocation != prepared.expected
        || claim.fence.epoch != 1
        || claim.fence.worker_incarnation != worker
        || !claim.predecessors.is_empty()
    {
        return Err(BINDING);
    }
    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: OutcomeStatus::Succeeded,
        outcome: prepared.outcome.clone(),
    };
    store
        .complete_local_capture_batch(
            &completion,
            &prepared.bundle,
            &prepared.capture,
            artifacts,
            LIMIT,
            deadline(),
        )
        .map_err(|_| Error("SCHEDULED_BATCH_COMPLETION_UNCONFIRMED"))
}
