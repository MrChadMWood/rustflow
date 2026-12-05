//! The wheel fixture's fixed, owner-provisioned initial sample-orders poll.
//! Deliberately disjoint from Python execution and scalar acceptance.

use super::{
    BINDING, CONFIG, KEY, NAMESPACE, NATIVE, NOT_CLAIMABLE, private_db_directory,
    read_private_config, read_private_file, uid, with_retained_admission,
};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, EmptyCapture, Invocation, OutcomeStatus, Receipt, TaskCommands,
        trigger_run_id, valid_digest, valid_key,
    },
    native_trigger::CatalogTaskCut,
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const TRIGGER: &str = "daily";
const TASK: &str = "poll-orders";
const STREAM: &str = "sample-orders-v1";
const SOURCE_FILE: &str = "sample-orders.json";
const THROUGH: u64 = 1;
const LEASE_MS: u32 = 35_000;
const COLUMNS: [[&str; 2]; 3] = [
    ["seq", "uint64"],
    ["order", "string"],
    ["quantity", "uint32"],
];
const OBSERVATION: Error = Error("DAILY_EMPTY_FIXTURE_OBSERVATION_REFUSED");
const PREDECESSOR: Error = Error("DAILY_EMPTY_FIXTURE_PREDECESSOR_MISMATCH");
const NOT_CAPTURE: Error = Error("DAILY_EMPTY_FIXTURE_NOT_CAPTURE");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u8,
    schedule_profile: PathBuf,
    poll: PathBuf,
    evaluation_id: String,
    request_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Poll {
    version: u8,
    snapshot_digest: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    sealed_through: u64,
    columns: [[String; 2]; 3],
    // This initial poll admits only a sealed empty interval, never a batch
    // or an omitted result. Deserialization requires an explicit empty array.
    changes: [(); 0],
}

struct Prepared {
    poll: Poll,
    capture: EmptyCapture,
    cut: CatalogTaskCut,
    invocation: Invocation,
}

impl Prepared {
    fn read(path: &Path) -> Result<Self, Error> {
        let poll: Poll = read_private_config(path, uid(), 4096).map_err(|_| CONFIG)?;
        if poll.version != 1 || !valid_digest(&poll.snapshot_digest) {
            return Err(CONFIG);
        }
        let run = trigger_run_id(NAMESPACE, TRIGGER, KEY).ok_or(BINDING)?;
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: 0,
            next_cursor: blob_digest(
                format!("fixture-order-sequence-v1\0{STREAM}\0{THROUGH}").as_bytes(),
            ),
            window: blob_digest(
                &serde_json::to_vec(&(
                    "fixture-order-snapshot-range-v1",
                    STREAM,
                    0,
                    THROUGH,
                    &poll.snapshot_digest,
                ))
                .map_err(|_| BINDING)?,
            ),
            schema: blob_digest(
                &serde_json::to_vec(&("fixture-order-columns-v1", COLUMNS)).map_err(|_| BINDING)?,
            ),
        };
        // This domain binds the exact approved output (including predecessor
        // revision, window and schema) and snapshot to the deterministic run
        // and task. The schedule cut revision is derived from these pins.
        let cut = CatalogTaskCut {
            task: TASK.into(),
            definition: blob_digest(b"daily-wheel-empty-sample-orders-reader-v1"),
            inputs: blob_digest(
                &serde_json::to_vec(&(
                    "daily-wheel-empty-sample-orders-poll-v1",
                    &run,
                    TASK,
                    &poll.snapshot_digest,
                    capture.outcome_digest().ok_or(BINDING)?,
                ))
                .map_err(|_| BINDING)?,
            ),
            output_contract: capture.contract_digest().ok_or(BINDING)?,
        };
        let invocation = cut.invocation(&run).ok_or(BINDING)?;
        Ok(Self {
            poll,
            capture,
            cut,
            invocation,
        })
    }

    fn observe(&self, root: &Path) -> Result<&EmptyCapture, Error> {
        let bytes =
            read_private_file(&root.join(SOURCE_FILE), uid(), 4096).map_err(|_| OBSERVATION)?;
        if blob_digest(&bytes) != self.poll.snapshot_digest {
            return Err(OBSERVATION);
        }
        let Snapshot {
            stream,
            sealed_through,
            columns,
            changes: [],
        } = serde_json::from_slice(&bytes).map_err(|_| OBSERVATION)?;
        if stream != STREAM || sealed_through != THROUGH || columns != COLUMNS {
            return Err(OBSERVATION);
        }
        Ok(&self.capture)
    }

    fn resolve(&self, store: &SqliteTaskStore, receipt: Receipt) -> Result<Value, Error> {
        let completion = &receipt.completion;
        let fence = &completion.fence;
        if fence.invocation != self.invocation.id
            || &fence.deployment != store.deployment()
            || fence.epoch != 1
            || completion.commit != format!("local:{}", fence.attempt)
            || completion.status != OutcomeStatus::Succeeded
            || self.capture.outcome_digest().as_deref() != Some(completion.outcome.as_str())
        {
            return Err(NOT_CAPTURE);
        }
        let retained = store
            .read_completed_empty_capture(
                STREAM,
                InitialBoundary {
                    revision: self.capture.revision().ok_or(BINDING)?,
                    commit: &completion.commit,
                },
                &self.capture.window,
            )
            .map_err(|_| NATIVE)?;
        if retained.as_ref() != Some(&receipt) {
            return Err(NOT_CAPTURE);
        }
        Ok(json!({"status":"accepted_empty","receipt":receipt}))
    }

    fn launch(&self, db: &Path, root: &Path, read: &SqliteTaskStore) -> Result<Value, Error> {
        if read.checkpoint(STREAM).map_err(|_| NATIVE)? != Checkpoint::default() {
            return Err(PREDECESSOR);
        }
        let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
        if writer.deployment() != read.deployment() {
            return Err(BINDING);
        }
        let worker = writer
            .register_worker("daily-empty-wheel-fixture")
            .map_err(|_| NATIVE)?;
        let claim = writer
            .claim(&self.invocation.id, &worker, LEASE_MS)
            .map_err(|_| NATIVE)?
            .ok_or(NOT_CLAIMABLE)?;
        if claim.invocation != self.invocation
            || &claim.fence.deployment != read.deployment()
            || claim.fence.invocation != self.invocation.id
            || claim.fence.worker_incarnation != worker
            || claim.fence.epoch != 1
            || !claim.predecessors.is_empty()
        {
            return Err(NOT_CLAIMABLE);
        }
        // No source I/O in SQLite's transaction. A missing or substituted
        // snapshot leaves an unaccepted attempt; never finish it as scalar
        // success and never recover it by polling again under a new attempt.
        let capture = self.observe(root)?;
        let completion = Completion {
            commit: format!("local:{}", claim.fence.attempt),
            fence: claim.fence,
            status: OutcomeStatus::Succeeded,
            outcome: capture.outcome_digest().ok_or(BINDING)?,
        };
        let receipt = writer
            .complete_empty_capture(&completion, capture)
            .map_err(|_| NATIVE)?;
        if receipt.completion != completion {
            return Err(NATIVE);
        }
        self.resolve(read, receipt)
    }
}

/// Inert provisioner preflight; does not open the source or the native DB.
pub(super) fn cut(path: &Path) -> Result<Value, Error> {
    let cut = Prepared::read(path)?.cut;
    Ok(json!({
        "task":cut.task, "definition":cut.definition,
        "inputs":cut.inputs, "output_contract":cut.output_contract,
    }))
}

pub(super) fn execute(path: &Path, launch: bool) -> Result<Value, Error> {
    let binding: Binding = read_private_config(path, uid(), 4096).map_err(|_| CONFIG)?;
    if binding.version != 1 || !valid_key(&binding.evaluation_id) || binding.request_key != KEY {
        return Err(CONFIG);
    }
    let prepared = Prepared::read(&binding.poll)?;
    with_retained_admission(
        &binding.schedule_profile,
        Box::new(|db, read, schedule, admitted| {
            let admitted = admitted.ok_or(Error("DAILY_ROOT_FIXTURE_NO_ADMISSION"))?;
            let root = private_db_directory(db)?;
            // `with_retained_admission` checks the active deployment,
            // original occurrence command and native request admission.
            if read.deployment().namespace != NAMESPACE
                || schedule.trigger() != TRIGGER
                || schedule.target() != &prepared.cut
                || admitted.evaluation_id != binding.evaluation_id
                || admitted.request_key != binding.request_key
                || admitted.invocation != prepared.invocation.id
            {
                return Err(BINDING);
            }
            let evidence = read
                .read_catalog_invocation(&admitted.invocation)
                .map_err(|_| NATIVE)?
                .ok_or(NATIVE)?;
            if !launch {
                return match evidence.accepted {
                    Some(receipt) => prepared.resolve(read, receipt),
                    None => Ok(json!({"status":"inconclusive","invocation":admitted.invocation})),
                };
            }
            if evidence.accepted.is_some() || evidence.recovery_hold.is_some() {
                return Err(NOT_CLAIMABLE);
            }
            prepared.launch(db, root, read)
        }),
    )
}
