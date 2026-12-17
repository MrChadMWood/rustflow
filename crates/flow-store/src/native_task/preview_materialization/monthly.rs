//! Native submission and staging for one retained authored monthly output.

use super::*;
use flow_model::{
    asset::AssetDeclaration,
    identity::canonical,
    protected_admission::{StableKey, WriteSet},
    result_bundle::{AssetWriteScope, ScopedOutputSlot},
    source::CapturedSource,
};

pub(in crate::native_task) const RUN: &str = "local-monthly-materialization-v1";
pub(crate) const MAX_STAGED_INPUT_BYTES: u64 = 1024 * 1024;

pub(in crate::native_task) fn exists(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
        [RUN],
        |row| row.get(0),
    )?)
}

/// A runner receives owned, verified bytes, never a path back into the
/// producer's workspace. Inline values use the original Result encoding.
pub enum MonthlyInput {
    Inline(Value),
    File { bytes: Vec<u8>, result_id: String },
}

/// Built only by the authenticated workspace snapshot, through the same
/// receipt resolution used by monthly binding. No JSON decoder or setters.
pub struct StagedMonthlyMaterialization {
    invocation: Invocation,
    canonical: String,
    source: CapturedSource,
    implementation: Value,
    coordinate: AssetCoordinate,
    partition_key: Value,
    output: Value,
    slot: ScopedOutputSlot,
    inputs: BTreeMap<String, MonthlyInput>,
    writes: WriteSet,
}

impl StagedMonthlyMaterialization {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_verified(
        report: &Value,
        source: CapturedSource,
        implementation: Value,
        declaration: AssetDeclaration,
        coordinate: AssetCoordinate,
        partition_key: Value,
        output: Value,
        inputs: BTreeMap<String, MonthlyInput>,
        limits: Limits,
    ) -> std::result::Result<Self, flow_model::Error> {
        let invalid = flow_model::Error("MONTHLY_MATERIALIZATION_UNSUPPORTED");
        let field = |key| report[key].as_str().ok_or(invalid);
        let definition = field("definition_id")?;
        let id = invocation_id(
            field("workspace_id")?,
            field("workflow_id")?,
            field("task")?,
            field("window")?,
            limits,
        )?;
        let coordinate_id = coordinate.id(limits)?;
        let partition = coordinate.partition.as_ref().ok_or(invalid)?;
        // Write exclusion identifies the data slice, independently of the
        // chosen Definition or workflow. This is a new native output binding
        // to the authored slot; it is not an existing workspace registration.
        let binding = content_id(
            "asset_binding",
            &json!({
                "format": RUN, "definition": definition,
                "declaration": declaration, "coordinate": coordinate_id,
            }),
            limits,
        )?;
        let slot = ScopedOutputSlot {
            coordinate: coordinate_id,
            binding,
            scope: AssetWriteScope {
                asset: StableKey::new(&coordinate.asset_key_id)?,
                partition: Some(StableKey::new(&blob_digest(
                    &flow_model::identity::canonical(&json!(partition), limits)?,
                ))?),
            },
        };
        let contract = MaterializedOutputContract::new_scoped(vec![slot.clone()])?;
        let inline_inputs: BTreeMap<_, _> = inputs
            .iter()
            .filter_map(|(name, input)| match input {
                MonthlyInput::Inline(value) => Some((name, value)),
                MonthlyInput::File { .. } => None,
            })
            .collect();
        let canonical = flow_model::identity::canonical(
            &json!({
                "format": RUN,
                "origin": report,
                "source_digest": source.record()["payload"]["original_digest"],
                "implementation": implementation,
                "coordinate": coordinate,
                "partition_key": partition_key,
                "output": output,
                "required_outputs": contract.canonical_json(),
                "inline_inputs": inline_inputs,
            }),
            limits,
        )?;
        if canonical.len() > 24 * 1024 {
            return Err(flow_model::Error("RESOURCE_LIMIT"));
        }
        let canonical = String::from_utf8(canonical).map_err(|_| invalid)?;
        let invocation = Invocation {
            id,
            definition: definition
                .strip_prefix("definition:")
                .ok_or(invalid)?
                .into(),
            inputs: blob_digest(canonical.as_bytes()),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let writes = contract.writes(NAMESPACE)?;
        Ok(Self {
            invocation,
            canonical,
            source,
            implementation,
            coordinate,
            partition_key,
            output,
            slot,
            inputs,
            writes,
        })
    }

    pub fn invocation(&self) -> &Invocation {
        &self.invocation
    }

    pub fn source(&self) -> &CapturedSource {
        &self.source
    }

    pub fn implementation(&self) -> &Value {
        &self.implementation
    }

    pub fn partition_key(&self) -> &Value {
        &self.partition_key
    }

    pub fn inputs(&self) -> &BTreeMap<String, MonthlyInput> {
        &self.inputs
    }

    fn matches_retained(&self, tx: &Connection) -> Result<bool> {
        let id = &self.invocation.id;
        let Some(stored) = read_invocation(tx, id)? else {
            return Ok(false);
        };
        let pinned = tx.query_row(
            "SELECT NOT origin_required AND executable_origin IS NULL
                AND NOT named_only AND named_returns IS NULL
                AND NOT EXISTS (
                    SELECT 1 FROM invocation WHERE (run,revision,task) <> (?1,?2,?3)
                )
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, bool>(0),
        )?;
        if !pinned
            || stored.invocation != self.invocation
            || stored.placement.is_some()
            || stored.predecessors != "[]"
            || stored.retry.is_some()
            || stored.deadline_at_ms.is_some()
            || stored.all_done
            || !coverage::standalone_output_route(tx, id)?
            || coverage::read_contract(tx, id)?.as_deref() != Some(&self.canonical)
            || !write_scope::matches_declaration(tx, id, Some(&self.writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(true)
    }

    pub(in crate::native_task) fn check_first_claim(
        &self,
        tx: &Connection,
        id: &InvocationId,
    ) -> Result<()> {
        if &self.invocation.id != id || !self.matches_retained(tx)? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

fn invocation_id(
    workspace: &str,
    workflow: &str,
    task: &str,
    window: &str,
    limits: Limits,
) -> std::result::Result<InvocationId, flow_model::Error> {
    Ok(InvocationId {
        run: RUN.into(),
        revision: blob_digest(&canonical(
            &json!([RUN, workspace, workflow, task, window]),
            limits,
        )?),
        task: task.into(),
    })
}

/// Resolve the fixed coverage projection from the origin-bound plan. This
/// storage parser cannot construct a runner stage or authorize a claim.
pub(in crate::native_task) fn output_contract(
    tx: &Connection,
    id: &InvocationId,
    raw: &str,
) -> Result<MaterializedOutputContract> {
    let invocation = read_invocation(tx, id)?
        .ok_or(CommandError::Format)?
        .invocation;
    let plan: Value = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
    if plan["format"] != RUN || blob_digest(raw.as_bytes()) != invocation.inputs {
        return Err(CommandError::Format);
    }
    let contract = MaterializedOutputContract::parse(
        plan["required_outputs"]
            .as_str()
            .ok_or(CommandError::Format)?,
    )
    .map_err(|_| CommandError::Format)?;
    if !contract.is_sliced() {
        return Err(CommandError::Format);
    }
    Ok(contract)
}

/// A real fenced native attempt paired with the very same staged executable
/// and input bytes used to authorize the claim.
pub struct MonthlyMaterializationAttempt<'a> {
    admission: Admission,
    staged: &'a StagedMonthlyMaterialization,
}

impl MonthlyMaterializationAttempt<'_> {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    pub fn source(&self) -> &[u8] {
        self.staged.source.bytes()
    }

    pub fn implementation(&self) -> &Value {
        &self.staged.implementation
    }

    pub fn coordinate(&self) -> &AssetCoordinate {
        &self.staged.coordinate
    }

    pub fn partition_key(&self) -> &Value {
        &self.staged.partition_key
    }

    pub fn output(&self) -> &Value {
        &self.staged.output
    }

    pub fn inputs(&self) -> &BTreeMap<String, MonthlyInput> {
        &self.staged.inputs
    }

    pub(in crate::native_task) fn validate_completion(
        &self,
        tx: &Connection,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<()> {
        self.staged
            .check_first_claim(tx, &completion.fence.invocation)?;
        require(
            self.admission.fence == completion.fence
                && completion.commit == format!("local:{}", self.admission.fence.attempt)
                && completion.status == OutcomeStatus::Succeeded
                && completion.outcome == bundle.outcome_digest()
                && bundle.workspace() == self.admission.fence.deployment.namespace,
        )?;
        let [output] = bundle.materialized_outputs().ok_or(Rejection::Invalid)? else {
            return Err(Rejection::Invalid.into());
        };
        require(
            output.coordinate == self.staged.slot.coordinate
                && output.binding == self.staged.slot.binding,
        )
    }
}

impl SqliteTaskStore {
    /// Retain one exact immutable native plan in a dedicated local deployment.
    /// Re-submitting the same plan returns its original identity.
    pub fn submit_monthly_materialization(
        &mut self,
        expected: &Deployment,
        plan: &StagedMonthlyMaterialization,
    ) -> Result<()> {
        require(matches!(self.schema, NativeSchema::Configured))?;
        let submit = Self::prepare_bound_submission(
            &plan.invocation,
            None,
            &[],
            Some(&plan.writes),
            Some(&plan.canonical),
            Some(placement::CompletionPin::MonthlyMaterialization),
        )?;
        self.write(|tx, current| {
            executable_origin::require_deployment(current, expected)?;
            if plan.matches_retained(tx)? {
                return Ok(());
            }
            require_fresh(tx)?;
            let highwater: i64 =
                tx.query_row("SELECT highwater FROM write_generation", [], |row| {
                    row.get(0)
                })?;
            if highwater != 0 {
                return Err(Rejection::Conflict.into());
            }
            submit(tx, current)
        })
    }

    pub fn claim_monthly_materialization<'a>(
        &mut self,
        expected: &Deployment,
        staged: &'a StagedMonthlyMaterialization,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<MonthlyMaterializationAttempt<'a>>> {
        require(matches!(self.schema, NativeSchema::Configured))?;
        executable_origin::require_deployment(&self.deployment, expected)?;
        self.claim_inner(
            &staged.invocation.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::MonthlyMaterialization(staged),
        )
        .map(|admission| {
            admission.map(|admission| MonthlyMaterializationAttempt { admission, staged })
        })
    }

    pub fn complete_monthly_materialization(
        &mut self,
        attempt: &MonthlyMaterializationAttempt<'_>,
        bytes: &[u8],
        artifacts: &crate::native_artifacts::LocalArtifacts,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        require(
            bytes.len() as u64 <= MAX_ARTIFACT_BYTES
                && serde_json::from_slice::<Value>(bytes).is_ok(),
        )?;
        let fence = &attempt.admission.fence;
        executable_origin::require_deployment(&self.deployment, &fence.deployment)?;
        active_deadline(&self.conn, &self.deployment, fence, now(&self.conn)?)?;
        let reference = artifacts
            .install(bytes, MAX_ARTIFACT_BYTES, deadline)
            .map_err(CommandError::Artifact)?;
        let slot = &attempt.staged.slot;
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: slot.binding.clone(),
                    coordinate: slot.coordinate.clone(),
                    coverage: Coverage::Materialized(reference),
                }],
                checks: vec![],
            },
        )
        .map_err(CommandError::Artifact)?;
        materialization::verify_local_outputs(&bundle, artifacts, MAX_ARTIFACT_BYTES, deadline)?;
        let completion = Completion {
            fence: fence.clone(),
            commit: format!("local:{}", fence.attempt),
            outcome: bundle.outcome_digest(),
            status: OutcomeStatus::Succeeded,
        };
        self.complete_with(&completion, Some(&bundle), None, None, attempt, None, None)
    }

    pub fn hold_monthly_materialization(
        &mut self,
        attempt: &MonthlyMaterializationAttempt<'_>,
    ) -> Result<()> {
        let fence = &attempt.admission.fence;
        self.write(|tx, deployment| {
            attempt.staged.check_first_claim(tx, &fence.invocation)?;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            retire_lost_attempt(tx, &fence.invocation, fence.epoch, LossPolicy::Hold)?;
            Ok(())
        })
    }

    /// Historical read: require the original selector and binding pin before
    /// returning the stored receipt and bundle. No workspace or CAS reads.
    #[allow(clippy::too_many_arguments)]
    pub fn replay_monthly_materialization(
        &self,
        workspace: &str,
        workflow: &str,
        task: &str,
        window: &str,
        definition: &str,
        binding_pin: &str,
        limits: Limits,
    ) -> Result<Option<(Receipt, ResultBundle, AssetCoordinate)>> {
        require(
            matches!(self.schema, NativeSchema::Configured)
                && self.deployment.namespace == NAMESPACE,
        )?;
        let id = invocation_id(workspace, workflow, task, window, limits)
            .map_err(CommandError::Artifact)?;
        let tx = self.conn.unchecked_transaction()?;
        if !exists(&tx)? {
            return Ok(None);
        }
        let stored = read_invocation(&tx, &id)?.ok_or(Rejection::Conflict)?;
        let raw = coverage::read_contract(&tx, &id)?.ok_or(CommandError::Format)?;
        if blob_digest(raw.as_bytes()) != stored.invocation.inputs {
            return Err(CommandError::Format);
        }
        let mut plan: Value = serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
        let origin = &mut plan["origin"];
        require(
            origin["workspace_id"] == workspace
                && origin["workflow_id"] == workflow
                && origin["task"] == task
                && origin["window"] == window
                && origin["definition_id"] == definition
                && origin["binding_pin"] == binding_pin
                && origin["consumer_command_id"].is_null()
                && definition.strip_prefix("definition:") == Some(&stored.invocation.definition),
        )?;
        origin
            .as_object_mut()
            .ok_or(CommandError::Format)?
            .remove("binding_pin");
        require(
            blob_digest(&canonical(origin, limits).map_err(CommandError::Artifact)?) == binding_pin,
        )?;
        if stored.state != "accepted" {
            return Ok(None);
        }
        let commit: String = tx.query_row(
            "SELECT commit_id FROM accepted WHERE (run, revision, task, epoch) = (?1, ?2, ?3, 1)",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )?;
        let receipt = lookup(&tx, NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
        let bundle = self
            .read_bundle(&tx, &commit)?
            .ok_or(CommandError::Format)?;
        let fence = &receipt.completion.fence;
        require(
            fence.invocation == id
                && fence.epoch == 1
                && receipt.completion.commit == format!("local:{}", fence.attempt)
                && receipt.completion.outcome == bundle.outcome_digest(),
        )?;
        coverage::validate_completion(&tx, &receipt.completion, Some(&bundle), NAMESPACE)?;
        let coordinate: AssetCoordinate =
            serde_json::from_value(plan["coordinate"].take()).map_err(|_| CommandError::Format)?;
        require(bundle.materialized_outputs().is_some_and(|outputs| {
            matches!(outputs, [output] if coordinate.id(limits).ok().as_ref() == Some(&output.coordinate))
        }))?;
        tx.commit()?;
        Ok(Some((receipt, bundle, coordinate)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Snapshot, test_scratch::Scratch};
    use std::{fs, path::PathBuf};

    #[test]
    #[ignore = "uses the stock authored YAML monthly fixture"]
    fn authored_month_plan_is_consumed_by_one_native_claim() {
        let fixture = PathBuf::from(std::env::var_os("RF_MONTHLY_NATIVE_FIXTURE").unwrap());
        let request: Value =
            serde_json::from_slice(&fs::read(fixture.join("bind-monthly.json")).unwrap()).unwrap();
        let field = |key| request[key].as_str().unwrap();
        let profile = flow_model::profile::parse(
            include_bytes!("../../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        let workspace = Path::new(field("workspace"));
        let snapshot = Snapshot::open(workspace, &profile).unwrap();
        let selectors = (
            field("workspace_id"),
            field("workflow_id"),
            field("task"),
            field("window"),
            field("definition_id"),
        );
        let report = snapshot
            .bind_monthly_input_window(
                selectors.0,
                selectors.1,
                selectors.2,
                selectors.3,
                selectors.4,
                None,
            )
            .unwrap();
        let binding_pin = report["binding_pin"].as_str().unwrap();
        let prepare = |pin: &str| {
            snapshot.stage_monthly_materialization(
                selectors.0,
                selectors.1,
                selectors.2,
                selectors.3,
                selectors.4,
                pin,
            )
        };
        assert_eq!(report["execution_authorized"], false);
        assert!(matches!(
            prepare(&blob_digest(b"substituted pin")),
            Err(flow_model::Error("MONTHLY_MAPPING_INPUT_PIN_MISMATCH")),
        ));
        let staged = prepare(binding_pin).unwrap();
        let source_digest = blob_digest(staged.source.bytes());
        let invocation = staged.invocation().clone();
        let id = &invocation.id;
        assert_eq!(format!("definition:{}", invocation.definition), selectors.4);
        assert_eq!(invocation.inputs, blob_digest(staged.canonical.as_bytes()));
        let pin: Value = serde_json::from_str(&staged.canonical).unwrap();
        assert_eq!(pin["origin"], report);
        assert_eq!(pin["source_digest"], source_digest);

        let scratch = Scratch::new("monthly-native");
        let native = scratch.path().join("native.sqlite");
        let mut store = SqliteTaskStore::initialize(&native, NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        assert!(store.submit(&invocation).is_err());
        store
            .submit_monthly_materialization(&deployment, &staged)
            .unwrap();
        drop(store);

        let mut store = SqliteTaskStore::open(&native).unwrap();
        store
            .submit_monthly_materialization(&deployment, &staged)
            .unwrap();
        let worker = store.register_worker("monthly-native-worker").unwrap();
        assert!(store.ready(None, 4).unwrap().ready.is_empty());
        assert!(store.claim(id, &worker, 30_000).unwrap().is_none());
        let raw = Connection::open(&native).unwrap();
        let counts = || {
            raw.query_row(
                "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM attempt),
                    (SELECT count(*) FROM write_reservation), (SELECT count(*) FROM accepted)",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .unwrap()
        };
        let retained: String = raw
            .query_row("SELECT required_outputs FROM invocation", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(retained, staged.canonical);
        let mut crossed = pin.clone();
        crossed["origin"]["required_inputs"][0]["receipt"]["output_sequence"] = json!("1");
        let crossed = serde_json::to_string(&crossed).unwrap();
        raw.execute(
            "UPDATE invocation SET required_outputs = ?1, inputs = ?2",
            params![crossed, blob_digest(crossed.as_bytes())],
        )
        .unwrap();
        assert!(
            store
                .submit_monthly_materialization(&deployment, &staged)
                .is_err()
        );
        assert!(matches!(
            store.claim_monthly_materialization(&deployment, &staged, &worker, 30_000),
            Err(CommandError::Rejected(Rejection::Conflict)),
        ));
        assert_eq!(counts(), (1, 0, 0, 0));
        raw.execute(
            "UPDATE invocation SET required_outputs = ?1, inputs = ?2",
            params![retained, invocation.inputs],
        )
        .unwrap();

        let file = &report["required_inputs"][1]["receipt"]["artifact"];
        let digest = file["blob_digest"]
            .as_str()
            .unwrap()
            .strip_prefix("sha256:")
            .unwrap();
        let blob = workspace.join(format!("blob-{digest}"));
        let original = fs::read(&blob).unwrap();
        assert_eq!(original, b"9");
        fs::write(&blob, b"8").unwrap();
        let changed = prepare(binding_pin);
        let counts_before_claim = counts();
        // The exact stage already owns its verified bytes. Claim must not
        // reopen the producer artifact now that its path contains other bytes.
        let attempt = store.claim_monthly_materialization(&deployment, &staged, &worker, 30_000);
        fs::write(&blob, &original).unwrap();
        assert!(matches!(
            changed,
            Err(flow_model::Error("ARTIFACT_DIGEST_MISMATCH"))
        ));
        assert_eq!(counts_before_claim, (1, 0, 0, 0));

        let attempt = attempt.unwrap().unwrap();
        assert_eq!(&attempt.admission().invocation, &invocation);
        assert_eq!(attempt.admission().fence.epoch, 1);
        assert_eq!(blob_digest(attempt.source()), source_digest);
        assert_eq!(attempt.implementation()["definition"]["module"], "tasks");
        assert_eq!(
            attempt.implementation()["definition"]["qualname"],
            "day_total.__wrapped__"
        );
        assert_eq!(attempt.output()["codec"], "json");
        assert_eq!(attempt.partition_key(), &pin["partition_key"]);
        let partition = attempt.coordinate().partition.as_ref().unwrap();
        assert_eq!(
            partition.space_revision_id,
            report["target_partition"]["space_revision_id"]
        );
        assert_eq!(
            partition.values["day"],
            json!({"tag":"int","decimal":"1709269200"})
        );
        assert!(
            matches!(&attempt.inputs()["first"], MonthlyInput::Inline(value)
            if value == &json!({"tag":"int","decimal":"7"}))
        );
        assert!(
            matches!(&attempt.inputs()["second"], MonthlyInput::File { bytes, .. } if bytes == b"9")
        );
        assert_eq!(counts(), (1, 1, 1, 0));
        assert!(
            store
                .complete(&Completion {
                    commit: format!("local:{}", attempt.admission().fence.attempt),
                    fence: attempt.admission().fence.clone(),
                    status: OutcomeStatus::Failed,
                    outcome: local_preview::failed_outcome(),
                })
                .is_err()
        );
        assert!(
            store
                .claim_monthly_materialization(&deployment, &staged, &worker, 30_000)
                .unwrap()
                .is_none()
        );
        drop(store);
        let mut store = SqliteTaskStore::open(&native).unwrap();
        store
            .submit_monthly_materialization(&deployment, &staged)
            .unwrap();
        assert_eq!(store.cancel(id).unwrap(), Cancellation::HeldForRecovery);
        assert!(
            store
                .claim_monthly_materialization(&deployment, &staged, &worker, 30_000)
                .unwrap()
                .is_none()
        );
        assert_eq!(counts(), (1, 1, 1, 0));
    }
}
