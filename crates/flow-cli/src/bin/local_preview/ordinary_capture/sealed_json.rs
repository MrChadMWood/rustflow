//! One owner-issued file-backed JSON capture. Only the bounded native reader
//! runs under the claim; the Python file selects this reader without running.
use super::*;
use crate::private_operator_config::read_private_file;
use flow_model::{
    Limits, artifact_ref::ArtifactRef, json::MAX_STRUCTURAL_INTEGER_WIDTH, native_task::valid_key,
};
use flow_store::native_task::capture_order::{
    SealedJsonCaptureState, sealed_json_capture_invocation,
};
use serde_json::Value;
use std::path::{Component, PathBuf};

const MODE: &str = "sealed-json-rows-v1";
#[path = "sealed_json_schedule.rs"]
pub(in crate::runner) mod scheduled;
const SCHEMA: &str = "rustflow/sealed-json-rows-schema/v1";
const FILE_POLICY: &str = "owner-private-regular-no-follow-v1";
pub(super) const LIMIT: u64 = orders_snapshot::LIMIT;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    version: u8,
    mode: String,
    deployment: Deployment,
    source: String,
    expected_revision: i64,
    expected_cursor: Option<String>,
    next_cursor: String,
    window: String,
    schema: String,
    columns: Vec<(String, Column)>,
    coverage: Coverage,
    declaration_sha256: String,
    snapshot: PathBuf,
    snapshot_sha256: String,
    snapshot_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    scheduled_day: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Column {
    String,
    Integer,
    Boolean,
}

pub(super) struct Issued {
    plan: Plan,
    invocation: Invocation,
    predecessor: Checkpoint,
    capture: EmptyCapture,
    commit: String,
    batch: Option<CaptureBatch>,
}

impl Issued {
    pub(super) fn new(plan: Plan, deployment: &Deployment) -> Result<Self> {
        let id = sealed_json_capture_invocation(&plan.source, plan.expected_revision)
            .ok_or(Error::CaptureConfig)?;
        let schema = digest((SCHEMA, &plan.columns))?;
        if plan.version != 3
            || plan.mode != MODE
            || &plan.deployment != deployment
            || (plan.expected_revision == 0) != plan.expected_cursor.is_none()
            || plan
                .expected_cursor
                .as_deref()
                .is_some_and(|pin| !valid_digest(pin))
            || ![
                &plan.next_cursor,
                &plan.window,
                &plan.declaration_sha256,
                &plan.snapshot_sha256,
            ]
            .into_iter()
            .all(|pin| valid_digest(pin))
            || plan.schema != schema
            || plan.columns.is_empty()
            || !plan.columns.iter().all(|(name, _)| valid_key(name))
            || !plan.columns.windows(2).all(|pair| pair[0].0 < pair[1].0)
            || !(1..=LIMIT).contains(&plan.snapshot_bytes)
            || !plan.snapshot.is_absolute()
            || plan.snapshot.file_name().is_none()
            || !plan
                .snapshot
                .components()
                .all(|part| matches!(part, Component::RootDir | Component::Normal(_)))
        {
            return Err(Error::CaptureConfig);
        }
        let plan_pin = digest(("rustflow/issued-sealed-json-capture/v1", FILE_POLICY, &plan))?;
        let predecessor = Checkpoint {
            revision: plan.expected_revision,
            cursor: plan.expected_cursor.clone(),
        };
        let capture = EmptyCapture {
            source: plan.source.clone(),
            expected_revision: plan.expected_revision,
            next_cursor: plan.next_cursor.clone(),
            window: plan_pin.clone(),
            schema,
        };
        let batch = if plan.coverage == Coverage::Batch {
            let artifact = ArtifactRef::local(
                &deployment.namespace,
                &plan.snapshot_sha256,
                plan.snapshot_bytes,
            )
            .map_err(|_| Error::CaptureConfig)?;
            Some(
                CaptureBatch::new(&deployment.namespace, &plan.source, artifact)
                    .map_err(|_| Error::CaptureConfig)?,
            )
        } else {
            None
        };
        let output_contract = match &batch {
            Some(batch) => batch.outputs.digest(),
            None => capture.contract_digest().ok_or(Error::CaptureConfig)?,
        };
        let commit = format!("{}:accepted", id.run);
        let invocation = Invocation {
            id,
            definition: plan_pin,
            inputs: capture.outcome_digest().ok_or(Error::CaptureConfig)?,
            output_contract,
            loss_policy: LossPolicy::Hold,
        };
        Ok(Self {
            plan,
            invocation,
            predecessor,
            capture,
            commit,
            batch,
        })
    }

    fn state(&self, reader: &SqliteTaskStore) -> Result<SealedJsonCaptureState> {
        Ok(reader.read_sealed_json_capture(
            &self.invocation,
            &self.capture,
            self.batch.as_ref().map(|batch| &batch.bundle),
        )?)
    }

    pub(super) fn accepted_landing(
        &self,
        reader: &SqliteTaskStore,
        commit: &str,
        materialization: &str,
    ) -> Result<&EmptyCapture> {
        if self.plan.scheduled_day.is_some() || commit != self.commit {
            return Err(Error::CaptureConfig);
        }
        let SealedJsonCaptureState::Accepted(receipt, records) = self.state(reader)? else {
            return Err(Error::CaptureConfig);
        };
        if receipt.completion.commit != commit
            || !matches!(records.as_slice(), [record] if record.id == materialization)
        {
            return Err(Error::CaptureConfig);
        }
        Ok(&self.capture)
    }

    pub(super) fn inspect(&self, reader: &SqliteTaskStore) -> Result<u8> {
        if self.plan.scheduled_day.is_some() {
            return Err(Error::CaptureConfig);
        }
        let status = match self.state(reader)? {
            SealedJsonCaptureState::Accepted(receipt, records) => {
                return report_receipt(&self.capture, &receipt, &records);
            }
            SealedJsonCaptureState::Unissued => "unissued",
            SealedJsonCaptureState::Unsettled => "unsettled",
            SealedJsonCaptureState::Held => "held",
        };
        report_status(&self.capture, &self.invocation.id, status)
    }

    pub(super) fn poll(
        &self,
        reader: SqliteTaskStore,
        db: &Path,
        root: &Path,
        snapshot: &Path,
        uid: u32,
        declaration: Option<Declaration>,
    ) -> Result<u8> {
        if self.plan.scheduled_day.is_some() {
            return Err(Error::CaptureConfig);
        }
        self.check_request(snapshot, declaration.as_ref())?;
        match self.state(&reader)? {
            SealedJsonCaptureState::Accepted(receipt, records) => {
                return report_receipt(&self.capture, &receipt, &records);
            }
            SealedJsonCaptureState::Unissued => (),
            SealedJsonCaptureState::Unsettled | SealedJsonCaptureState::Held => {
                return Err(Error::CompletionUnknown);
            }
        }
        if declaration.is_none() {
            return Err(Error::CaptureConfig);
        }
        drop(reader);
        let mut writer = store::open_sqlite_worker(db, &self.plan.deployment)?;
        let receipt = execute_sqlite(
            &mut writer,
            Claim {
                invocation: &self.invocation,
                predecessor: &self.predecessor,
                capture: &self.capture,
                commit: &self.commit,
                outputs: self.batch.as_ref().map(|batch| &batch.outputs),
                worker: "ordinary-sealed-json-reader",
            },
            |deadline| self.prepare(root, uid, deadline),
        )?;
        let reader = store::open_sqlite_read_only(db)?;
        let SealedJsonCaptureState::Accepted(original, records) = self.state(&reader)? else {
            return Err(Error::CompletionUnknown);
        };
        if receipt != *original {
            return Err(Error::CompletionUnknown);
        }
        report_receipt(&self.capture, &original, &records)
    }

    fn check_request(&self, snapshot: &Path, declaration: Option<&Declaration>) -> Result<()> {
        if snapshot.as_os_str() != self.plan.snapshot.as_os_str()
            || !match declaration {
                None => true,
                Some(Declaration::SealedJson(bytes)) => {
                    blob_digest(bytes) == self.plan.declaration_sha256
                }
                Some(Declaration::Orders(_)) => false,
            }
        {
            return Err(Error::CaptureConfig);
        }
        Ok(())
    }

    fn prepare(
        &self,
        root: &Path,
        uid: u32,
        deadline: Instant,
    ) -> Result<Option<(LocalArtifacts, ResultBundle)>> {
        let path = &self.plan.snapshot;
        validate_file(path, uid).map_err(|_| Error::CaptureSnapshot)?;
        let bytes = read_private_file(path, uid, LIMIT).map_err(|_| Error::CaptureSnapshot)?;
        if bytes.len() as u64 != self.plan.snapshot_bytes
            || blob_digest(&bytes) != self.plan.snapshot_sha256
            || Instant::now() >= deadline
        {
            return Err(Error::CaptureSnapshot);
        }
        let rows = flow_model::json::parse(
            &bytes,
            Limits {
                bytes: LIMIT as usize,
                nodes: LIMIT as usize,
                depth: 3,
                integer_digits: MAX_STRUCTURAL_INTEGER_WIDTH,
            },
        )
        .map_err(|_| Error::CaptureSnapshot)?;
        let Some(rows) = rows.as_array() else {
            return Err(Error::CaptureSnapshot);
        };
        if rows.is_empty() != (self.plan.coverage == Coverage::Empty)
            || !rows.iter().all(|row| self.valid_row(row))
        {
            return Err(Error::CaptureSnapshot);
        }
        let Some(batch) = &self.batch else {
            return Ok(None);
        };
        let cas = LocalArtifacts::open(root, &self.plan.deployment.namespace)
            .map_err(|_| Error::Artifact)?;
        let artifact = cas
            .install(bytes.as_slice(), LIMIT, deadline)
            .map_err(|_| Error::Artifact)?;
        if artifact != batch.artifact {
            return Err(Error::Artifact);
        }
        Ok(Some((cas, batch.bundle.clone())))
    }

    fn valid_row(&self, row: &Value) -> bool {
        row.as_object().is_some_and(|fields| {
            fields.len() == self.plan.columns.len()
                && self.plan.columns.iter().all(|(name, kind)| {
                    fields.get(name).is_some_and(|value| match kind {
                        Column::String => value.is_string(),
                        Column::Integer => value.as_i64().is_some(),
                        Column::Boolean => value.is_boolean(),
                    })
                })
        })
    }
}

fn digest(value: impl Serialize) -> Result<String> {
    Ok(blob_digest(
        &serde_json::to_vec(&value).map_err(|_| Error::CaptureConfig)?,
    ))
}
