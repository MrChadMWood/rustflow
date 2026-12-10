//! The wheel fixture's fixed initial and post-batch sample-orders polls.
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
const SUCCESSOR_TRIGGER: &str = "daily-empty-after-batch";
const SUCCESSOR_KEY: &str = "schedule-tick-v1:172800";
const TASK: &str = "poll-orders";
const STREAM: &str = "sample-orders-v1";
const SOURCE_FILE: &str = "sample-orders.json";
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
    predecessor_commit: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    stream: String,
    sealed_through: u64,
    columns: [[String; 2]; 3],
    changes: Vec<Change>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    seq: u64,
    order: String,
    quantity: u64,
}

struct Prepared {
    poll: Poll,
    capture: EmptyCapture,
    cut: CatalogTaskCut,
    invocation: Invocation,
    trigger: &'static str,
    key: &'static str,
    after: u64,
}

fn cursor(seq: u64) -> String {
    blob_digest(format!("fixture-order-sequence-v1\0{STREAM}\0{seq}").as_bytes())
}

impl Prepared {
    fn read(path: &Path) -> Result<Self, Error> {
        let poll: Poll = read_private_config(path, uid(), 4096).map_err(|_| CONFIG)?;
        if !valid_digest(&poll.snapshot_digest) {
            return Err(CONFIG);
        }
        let (trigger, key, after, expected_revision) =
            match (poll.version, poll.predecessor_commit.as_deref()) {
                (1, None) => (TRIGGER, KEY, 0, 0),
                (2, Some(commit)) if valid_key(commit) => (SUCCESSOR_TRIGGER, SUCCESSOR_KEY, 1, 1),
                _ => return Err(CONFIG),
            };
        let run = trigger_run_id(NAMESPACE, trigger, key).ok_or(BINDING)?;
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision,
            next_cursor: cursor(after + 1),
            window: blob_digest(
                &serde_json::to_vec(&(
                    "fixture-order-snapshot-range-v1",
                    STREAM,
                    after,
                    after + 1,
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
        let outcome = capture.outcome_digest().ok_or(BINDING)?;
        let (definition, inputs) = if let Some(commit) = &poll.predecessor_commit {
            (
                b"daily-wheel-empty-after-scheduled-batch-v1".as_slice(),
                serde_json::to_vec(&(
                    "daily-wheel-empty-after-scheduled-batch-inputs-v1",
                    &run,
                    TASK,
                    commit,
                    cursor(after),
                    &poll.snapshot_digest,
                    &outcome,
                )),
            )
        } else {
            (
                b"daily-wheel-empty-sample-orders-reader-v1".as_slice(),
                serde_json::to_vec(&(
                    "daily-wheel-empty-sample-orders-poll-v1",
                    &run,
                    TASK,
                    &poll.snapshot_digest,
                    &outcome,
                )),
            )
        };
        let cut = CatalogTaskCut {
            task: TASK.into(),
            definition: blob_digest(definition),
            inputs: blob_digest(&inputs.map_err(|_| BINDING)?),
            output_contract: capture.contract_digest().ok_or(BINDING)?,
        };
        let invocation = cut.invocation(&run).ok_or(BINDING)?;
        Ok(Self {
            poll,
            capture,
            cut,
            invocation,
            trigger,
            key,
            after,
        })
    }

    fn predecessor(&self, store: &SqliteTaskStore) -> Result<Checkpoint, Error> {
        let Some(commit) = &self.poll.predecessor_commit else {
            return Ok(Checkpoint::default());
        };
        let run = trigger_run_id(NAMESPACE, TRIGGER, KEY).ok_or(BINDING)?;
        let receipt = store
            .lookup(commit)
            .map_err(|_| NATIVE)?
            .ok_or(PREDECESSOR)?;
        let fence = &receipt.completion.fence;
        if fence.deployment != *store.deployment()
            || fence.invocation.run != run
            || fence.invocation.task != TASK
            || fence.epoch != 1
            || receipt.completion.status != OutcomeStatus::Succeeded
            || store
                .lookup_trigger_run(TRIGGER, KEY)
                .map_err(|_| NATIVE)?
                .is_none_or(|admitted| admitted.id != run)
        {
            return Err(PREDECESSOR);
        }
        let page = store
            .capture_batches(STREAM, 1, 0, 1)
            .map_err(|_| PREDECESSOR)?;
        let [batch] = page.batches.as_slice() else {
            return Err(PREDECESSOR);
        };
        let [materialization] = batch.materializations.as_slice() else {
            return Err(PREDECESSOR);
        };
        let cursor = cursor(1);
        if batch.commit != *commit
            || batch.capture.next_cursor != cursor
            || batch.capture.schema != self.capture.schema
            || materialization.coordinate
                != format!(
                    "asset_coordinate:{}",
                    blob_digest(b"scheduled-order-landing")
                )
            || materialization.binding
                != format!(
                    "asset_binding:{}",
                    blob_digest(b"fixture-admitted-order-source-reader-v1")
                )
            || materialization.artifact.blob_digest()
                != blob_digest(br#"[{"seq":1,"order":"A-17","quantity":2}]"#)
        {
            return Err(PREDECESSOR);
        }
        Ok(Checkpoint {
            revision: 1,
            cursor: Some(cursor),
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
            changes,
        } = serde_json::from_slice(&bytes).map_err(|_| OBSERVATION)?;
        let expected_history = match (self.after, changes.as_slice()) {
            (0, []) => true,
            (1, [prior]) => prior.seq == 1 && prior.order == "A-17" && prior.quantity == 2,
            _ => false,
        };
        if stream != STREAM
            || sealed_through != self.after + 1
            || columns != COLUMNS
            || !expected_history
        {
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
        if read.checkpoint(STREAM).map_err(|_| NATIVE)? != self.predecessor(read)? {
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
    if binding.version != 1 || !valid_key(&binding.evaluation_id) {
        return Err(CONFIG);
    }
    let prepared = Prepared::read(&binding.poll)?;
    if binding.request_key != prepared.key {
        return Err(CONFIG);
    }
    with_retained_admission(
        &binding.schedule_profile,
        Box::new(|db, read, schedule, admitted| {
            let admitted = admitted.ok_or(Error("DAILY_ROOT_FIXTURE_NO_ADMISSION"))?;
            let root = private_db_directory(db)?;
            // `with_retained_admission` checks the active deployment,
            // original occurrence command and native request admission.
            if read.deployment().namespace != NAMESPACE
                || schedule.trigger() != prepared.trigger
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
                    Some(receipt) => {
                        prepared.predecessor(read)?;
                        prepared.resolve(read, receipt)
                    }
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
