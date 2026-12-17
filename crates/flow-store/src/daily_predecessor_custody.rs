//! Checked local enabling contract: fixture-controller authority over one
//! daily materialization condition, with real workflow and native evidence.
//! This does not attach a policy to a stock workflow.
use super::*;
use crate::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        daily_predecessor_fixture::{LostReservationReply, ProducerPoint, Reservation},
    },
};
use flow_core::{
    capture_order::UnsatisfiedAction,
    partition::predecessor::condition::{
        Cut, Daily, Day, Decision, Facts, Observation, Output, Point, Query, Requirement, Slot,
    },
};
use flow_model::{
    asset::{AssetPayload, AssetTarget},
    native_hold::{HoldReason, StoppedAndAssessed},
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, Recovery, Rejection, TaskCommands, valid_key,
    },
    partition::{PartitionSelection, time::InvocationTimePin},
    protected_admission::{StableKey, WriteScope, WriteSet},
    release::AssetCoordinate,
    result_bundle::{
        AssetWriteScope, Coverage, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle, ScopedOutputSlot,
    },
};

const DAY: i64 = 86_400;
const PRODUCER: &str = "up";
const CONSUMER: &str = "down";
const OUTPUT: &str = "result";

// Independent trusted controller configuration, not a request selector nor a
// field projected from the receipt being reviewed. Endpoints must be proven.
struct Policy<'a> {
    deployment: &'a Deployment,
    workflow: &'a str,
    original_run: &'a str,
    binding: &'a str,
    action: UnsatisfiedAction,
}

#[derive(Clone, Copy)]
struct Selection<'a> {
    workspace_cut: i64,
    run: &'a str,
}

#[derive(Clone)]
struct Retained<'a> {
    selection: Selection<'a>,
    revision: String,
    receipt: Option<Receipt>,
}

// The trusted controller nominates one exact native repair run. The grant
// is private and can only be built here following verified terminal failure.
struct Repair<'a> {
    failed: &'a Retained<'a>,
    replacement: &'a str,
}

struct Bound<'a> {
    invocation: Invocation,
    consumer: InvocationId,
    anchor: PartitionSelection,
    required: PartitionSelection,
    slot: ScopedOutputSlot,
    condition_pin: String,
    daily: Daily<'a>,
}

fn digest(value: &Value, p: &OperationalProfile) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(value, p)?))
}

fn string(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

fn number(value: &Value) -> Result<i64, Error> {
    string(value)?.parse().map_err(|_| Error("CORRUPT_STORE"))
}

fn invocation_id(initial: &WorkflowInitialView, task: &str) -> Result<InvocationId, Error> {
    Ok(InvocationId {
        run: string(&initial["records"]["run"]["record_id"])?.into(),
        revision: string(&initial["construction"]["definition"]["record_id"])?.into(),
        task: string(&initial["task_commands"][task])?.into(),
    })
}

fn with_bound<T>(
    reader: &Snapshot<'_>,
    policy: &Policy<'_>,
    selection: Selection<'_>,
    repair: Option<&Repair<'_>>,
    consume: impl FnOnce(Bound<'_>) -> Result<T, Error>,
) -> Result<T, Error> {
    let c = &reader.connection;
    let p = reader.profile;
    let cut = selection.workspace_cut;
    let operation = reader.read_operation()?;
    let result = (|| {
        reader.asset_reader_live()?;
        if reader.restored
            || !(1..=reader.cut).contains(&cut)
            || reader.header["workspace_id"] != policy.deployment.namespace
        {
            return Err(Error("DAILY_CUSTODY_WORKSPACE_CUT"));
        }
        let tx = c.unchecked_transaction().map_err(db_error)?;
        let summary = ContextInspection {
            cut,
            ..reader.context_inspection()
        }
        .summary_fields()?;
        let owner = OwnerStamp {
            incarnation: string(&summary["incarnation"])?.into(),
            generation: number(&summary["generation"])?,
        };
        let initial =
            workflows::initial(c, p, policy.workflow)?.ok_or(Error("DAILY_CUSTODY_WORKFLOW"))?;
        let born = number(&initial["committed_sequence"])?;
        if initial["incarnation"] != owner.incarnation
            || initial["command"]["workspace"] != policy.deployment.namespace
            || !(1..=cut).contains(&born)
            || !(1..=owner.generation).contains(&number(&initial["owner_generation"])?)
            || initial["command"]["arguments"]
                .get("task_partitions")
                .is_some()
        {
            return Err(Error("DAILY_CUSTODY_WORKFLOW"));
        }
        let consumer_id = invocation_id(&initial, CONSUMER)?;
        let producer_template = invocation_id(&initial, PRODUCER)?;
        if selection.run == consumer_id.run || !valid_key(selection.run) {
            return Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"));
        }
        let producer_id = InvocationId {
            run: selection.run.into(),
            ..producer_template.clone()
        };
        let anchor =
            PartitionSelection::parse(&initial["command"]["arguments"]["partition"], p.limits)?;
        let space = partition_domains::pinned_space(c, p, &owner, cut, anchor.space_revision_id())?;
        let time_id = anchor
            .time_axis_binding_id()
            .ok_or(Error("DAILY_CUSTODY_TIME"))?;
        let time_record = assets::registered_view(c, p, &owner, cut, time_id)?;
        let axis = time_record.time_axis()?;
        let mut charge = |n| read_operation::step(c, n);
        let calendar = axis.fields().compile(&space, p.limits, &mut charge)?;
        let time = InvocationTimePin::from_calendar(
            time_id,
            &space,
            axis.fields().axis(),
            &calendar,
            p.limits,
            &mut charge,
        )?;
        let daily = Daily::new(
            &space,
            &time,
            &calendar,
            10 * DAY..12 * DAY,
            p.limits,
            &mut charge,
        )?;
        let required = daily.required(&anchor, Day::Prior, &mut charge)?;
        // Close the registered binding at the same workspace cut, and join
        // both its exact output and its producer Definition, not asset names.
        assets::validate_registered_closure(c, p, &owner, cut, policy.binding)?;
        let asset = assets::registered_view(c, p, &owner, cut, policy.binding)?;
        let AssetPayload::Binding(binding) = flow_model::asset::parse_record(&asset, p.limits)?
        else {
            return Err(Error("DAILY_CUSTODY_OUTPUT"));
        };
        let AssetTarget::Produced {
            producer_binding_id,
            output,
        } = &binding.target
        else {
            return Err(Error("DAILY_CUSTODY_OUTPUT"));
        };
        let declaration = assets::registered_view(c, p, &owner, cut, producer_binding_id)?;
        let coordinate = binding
            .partition
            .as_ref()
            .ok_or(Error("DAILY_CUSTODY_OUTPUT"))?;
        if declaration["payload"]["definition_id"] != producer_id.revision
            || output.task_path != PRODUCER
            || output.output_name != OUTPUT
            || coordinate.space_revision_id != required.space_revision_id()
            || &coordinate.values != required.member(&space)?
        {
            return Err(Error("DAILY_CUSTODY_OUTPUT"));
        }
        let coordinate = AssetCoordinate {
            asset_key_id: binding.asset_key_id.clone(),
            scope: binding.scope.clone(),
            partition: binding.partition.clone(),
        }
        .id(p.limits)?;
        let slot = ScopedOutputSlot {
            binding: policy.binding.into(),
            coordinate: coordinate.clone(),
            scope: AssetWriteScope {
                asset: StableKey::new(&binding.asset_key_id)?,
                partition: Some(StableKey::new(&coordinate)?),
            },
        };
        let output_contract = contract(&slot)?.digest();
        let inputs = digest(
            &object!({
                "contract":"rustflow/test-daily-producer/v1",
                "deployment":policy.deployment, "workspace_incarnation":owner.incarnation,
                "workflow":policy.workflow, "workflow_sequence":born,
                "plan":initial["records"]["plan"]["record_id"], "producer_template":producer_template,
                "invocation":producer_id, "assignment":required, "slot":slot,
                "output_contract":output_contract, "repairs":repair.map(|grant| grant.failed.revision.as_str())
            }),
            p,
        )?;
        let definition = producer_id
            .revision
            .strip_prefix("definition:")
            .ok_or(Error("CORRUPT_STORE"))?
            .into();
        let condition_pin = digest(
            &object!({
                "contract":"rustflow/test-daily-prior-materialization/v1",
                "consumer_workflow":policy.workflow, "consumer":consumer_id,
                "consumer_plan":initial["records"]["plan"]["record_id"],
                "anchor":anchor, "required":required, "slot":slot,
                "original":policy.original_run, "on_unsatisfied":match policy.action {
                    UnsatisfiedAction::WaitForRepair => "WAIT_FOR_REPAIR",
                    UnsatisfiedAction::Skip => "SKIP",
                    UnsatisfiedAction::FailBeforeExecution => "FAIL_BEFORE_EXECUTION",
                }
            }),
            p,
        )?;
        let bound = Bound {
            invocation: Invocation {
                id: producer_id,
                definition,
                inputs,
                output_contract,
                loss_policy: LossPolicy::Hold,
            },
            consumer: consumer_id,
            anchor,
            required,
            slot,
            condition_pin,
            daily,
        };
        let value = consume(bound)?;
        reader.asset_reader_live()?;
        tx.commit().map_err(db_error)?;
        Ok(value)
    })();
    operation.finish(c, result)
}

fn contract(slot: &ScopedOutputSlot) -> Result<MaterializedOutputContract, Error> {
    MaterializedOutputContract::new_scoped(vec![slot.clone()])
}

fn revision(
    p: &OperationalProfile,
    bound: &Bound<'_>,
    selection: Selection<'_>,
    repair: Option<&Repair<'_>>,
    receipt: Option<&Receipt>,
) -> Result<String, Error> {
    digest(
        &object!({
            "contract":"rustflow/test-daily-evidence-point/v1",
            "workspace_cut":selection.workspace_cut, "producer_run":selection.run,
            "condition":bound.condition_pin, "declaration":bound.invocation,
            "settled_receipt":receipt,
            "repairs":repair.map(|grant| grant.failed.revision.as_str())
        }),
        p,
    )
}

fn verify_selection(
    policy: &Policy<'_>,
    selection: Selection<'_>,
    repair: Option<&Repair<'_>>,
) -> Result<(), Error> {
    let wanted = repair.map_or(policy.original_run, |grant| grant.replacement);
    if selection.run != wanted
        || repair.is_some_and(|grant| {
            selection.run == policy.original_run
                || selection.workspace_cut <= grant.failed.selection.workspace_cut
        })
    {
        return Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"));
    }
    Ok(())
}

fn capture<'a>(
    reader: &Snapshot<'_>,
    native: &SqliteTaskStore,
    policy: &Policy<'_>,
    selection: Selection<'a>,
    repair: Option<&Repair<'_>>,
) -> Result<Retained<'a>, Error> {
    if let Some(repair) = repair {
        verify_failed(reader, native, policy, repair.failed)?;
    }
    verify_selection(policy, selection, repair)?;
    with_bound(reader, policy, selection, repair, |bound| {
        let receipt = native
            .read_daily_predecessor_fixture(
                policy.deployment,
                &bound.invocation,
                &contract(&bound.slot)?,
                None,
            )
            .map_err(|_| Error("DAILY_CUSTODY_NATIVE_VIEW"))?
            .map(|(receipt, _)| receipt);
        let revision = revision(reader.profile, &bound, selection, repair, receipt.as_ref())?;
        Ok(Retained {
            selection,
            revision,
            receipt,
        })
    })
}

fn reopen(
    reader: &Snapshot<'_>,
    native: &SqliteTaskStore,
    policy: &Policy<'_>,
    retained: &Retained<'_>,
    repair: Option<&Repair<'_>>,
) -> Result<(Decision, Option<String>), Error> {
    if let Some(repair) = repair {
        verify_failed(reader, native, policy, repair.failed)?;
    }
    if native.deployment() != policy.deployment {
        return Err(Error("DAILY_CUSTODY_NATIVE_VIEW"));
    }
    verify_selection(policy, retained.selection, repair)?;
    with_bound(reader, policy, retained.selection, repair, |bound| {
        let pinned = retained.receipt.as_ref();
        if revision(reader.profile, &bound, retained.selection, repair, pinned)?
            != retained.revision
        {
            return Err(Error("DAILY_CUSTODY_POINT_MISMATCH"));
        }
        // An unresolved historical point never refreshes from the live store.
        // A settled point must still reopen its original full receipt/view.
        let settled = pinned
            .map(|receipt| {
                native
                    .read_daily_predecessor_fixture(
                        policy.deployment,
                        &bound.invocation,
                        &contract(&bound.slot)?,
                        Some(receipt),
                    )
                    .map_err(|_| Error("DAILY_CUSTODY_NATIVE_VIEW"))?
                    .ok_or(Error("DAILY_CUSTODY_NATIVE_VIEW"))
            })
            .transpose()?;
        let cut = Cut {
            deployment: policy.deployment,
            revision: &retained.revision,
        };
        let slot = Slot {
            binding: &bound.slot.binding,
            coordinate: &bound.slot.coordinate,
        };
        let report = bound.daily.explain(
            Query {
                anchor: &bound.anchor,
                day: Day::Prior,
                cut,
                invocation: &bound.invocation.id,
                requirement: Requirement::Materialization(slot),
                on_unsatisfied: policy.action,
            },
            Facts {
                point: Point {
                    cut,
                    partition: &bound.required,
                    invocation: &bound.invocation.id,
                },
                observation: settled.as_ref().map_or(
                    Observation::Unresolved,
                    |(receipt, output)| Observation::Accepted {
                        receipt,
                        output: output.as_ref().map_or(Output::Unknown, Output::Accepted),
                    },
                ),
            },
            &mut |n| read_operation::step(&reader.connection, n),
        )?;
        Ok((
            report.decision,
            settled.and_then(|(_, output)| output.map(|o| o.id)),
        ))
    })
}

fn verify_failed(
    reader: &Snapshot<'_>,
    native: &SqliteTaskStore,
    policy: &Policy<'_>,
    failed: &Retained<'_>,
) -> Result<(), Error> {
    if !matches!(
        reopen(reader, native, policy, failed, None)?,
        (Decision::Unsatisfied(_), None)
    ) || failed
        .receipt
        .as_ref()
        .is_none_or(|r| r.completion.status != OutcomeStatus::Failed)
    {
        return Err(Error("DAILY_CUSTODY_REPAIR_REQUIRES_FAILURE"));
    }
    Ok(())
}

fn authorize_repair<'a>(
    reader: &Snapshot<'_>,
    native: &SqliteTaskStore,
    policy: &Policy<'_>,
    failed: &'a Retained<'a>,
    reviewed_replacement: &'a str,
) -> Result<Repair<'a>, Error> {
    verify_failed(reader, native, policy, failed)?;
    if !valid_key(reviewed_replacement) || reviewed_replacement == policy.original_run {
        return Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"));
    }
    Ok(Repair {
        failed,
        replacement: reviewed_replacement,
    })
}

fn prepare_reservation(
    reader: &Snapshot<'_>,
    native: &SqliteTaskStore,
    policy: &Policy<'_>,
    point: &Retained<'_>,
    repair: &Repair<'_>,
    writes: &WriteSet,
) -> Result<Option<Reservation>, Error> {
    let (decision, materialization) = reopen(reader, native, policy, point, Some(repair))?;
    if decision != Decision::Satisfied {
        return Ok(None);
    }
    let materialization = materialization.ok_or(Error("DAILY_CUSTODY_NATIVE_VIEW"))?;
    let [WriteScope::Resource(resource)] = writes.scopes() else {
        return Err(Error("DAILY_CUSTODY_CONSUMER_SCOPE"));
    };
    let producer = |bound: &Bound<'_>, point: &Retained<'_>| {
        Ok(ProducerPoint {
            invocation: bound.invocation.clone(),
            outputs: contract(&bound.slot)?,
            receipt: point
                .receipt
                .clone()
                .ok_or(Error("DAILY_CUSTODY_NATIVE_VIEW"))?,
        })
    };
    let failed = with_bound(reader, policy, repair.failed.selection, None, |bound| {
        producer(&bound, repair.failed)
    })?;
    with_bound(reader, policy, point.selection, Some(repair), |bound| {
        let repaired = producer(&bound, point)?;
        let inputs = digest(
            &object!({
                "contract":"rustflow/test-daily-consumer-reservation/v1",
                "deployment":policy.deployment, "condition":bound.condition_pin,
                "original":repair.failed.revision, "repair":point.revision,
                "materialization":materialization, "resource":resource.as_str(),
            }),
            reader.profile,
        )?;
        Ok(Some(Reservation {
            deployment: policy.deployment.clone(),
            consumer: Invocation {
                id: bound.consumer,
                definition: bound.invocation.definition,
                inputs,
                output_contract: identity::blob_digest(b"test-daily-consumer"),
                loss_policy: LossPolicy::Hold,
            },
            writes: writes.clone(),
            failed,
            repair: repaired,
            materialization,
        }))
    })
}

/// One fixture-launcher resume of the original request, retained *before*
/// submission. It contains no attempt ID and is not a departure credential.
struct LauncherRetry<'a>(Option<(&'a Reservation, &'a str)>);

impl LauncherRetry<'_> {
    fn check(original: (&Reservation, &str), reopened: (&Reservation, &str)) -> Result<(), Error> {
        if original != reopened {
            return Err(Error("DAILY_CUSTODY_RETRY_MISMATCH"));
        }
        Ok(())
    }

    fn reopen(
        &mut self,
        reader: &SqliteTaskStore,
        binding: &Reservation,
        worker: &str,
    ) -> Result<LostReservationReply, Error> {
        let original = self.0.take().ok_or(Error("DAILY_CUSTODY_RETRY_SPENT"))?;
        Self::check(original, (binding, worker))?;
        reader
            .inspect_daily_reservation_after_loss(binding)
            .map_err(|_| Error("DAILY_CUSTODY_RETRY_VIEW"))
    }
}

fn intend(store: &mut Store<'_>, base: &Value, n: usize, assignment: &Value) -> String {
    let mut command = base.clone();
    let id = event("command", n);
    command["command_id"] = object!(id);
    command["arguments"]["partition"] = assignment.clone();
    store
        .begin_workflow(
            &command,
            &event("run", n),
            &object!({
                "up":event("command", n + 1), "down":event("command", n + 2)
            }),
        )
        .unwrap();
    id
}

fn complete(
    writer: &mut SqliteTaskStore,
    worker: &str,
    bound: &Bound<'_>,
    commit: &str,
    materialization: Option<(&LocalArtifacts, &flow_model::artifact_ref::ArtifactRef)>,
) -> Receipt {
    writer
        .submit_materialized_outputs(&bound.invocation, &contract(&bound.slot).unwrap())
        .unwrap();
    let attempt = writer
        .claim(&bound.invocation.id, worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(attempt.invocation, bound.invocation);
    let bundle = ResultBundle::new(
        &writer.deployment().namespace,
        match materialization {
            Some((_, artifact)) => ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    binding: bound.slot.binding.clone(),
                    coordinate: bound.slot.coordinate.clone(),
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
            },
            None => ProposedOutcome::Failed,
        },
    )
    .unwrap();
    let completion = Completion {
        fence: attempt.fence,
        commit: commit.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    match materialization {
        Some((cas, _)) => {
            writer.complete_local_materializations(&completion, &bundle, cas, 16, deadline())
        }
        None => writer.complete(&completion),
    }
    .unwrap()
}

fn deadline() -> Instant {
    Instant::now() + std::time::Duration::from_secs(5)
}

#[test]
fn daily_predecessor_custody_reopens_one_authorized_repair_not_same_coordinate_success() {
    use Decision::{Satisfied, Unsatisfied, Wait};
    use UnsatisfiedAction::{FailBeforeExecution, Skip, WaitForRepair};
    // Composed custody fixture, not a wall-clock oracle: candidate limits with
    // only the reader/owner lifetimes raised (see `crate::test_profiles`).
    let p = crate::test_profiles::fixture_profile(include_bytes!(
        "../../../profiles/candidates/prepared-python-linux.json"
    ));
    let native_scratch = Scratch::new("daily-predecessor-custody");
    let path = native_scratch.path().join("native.sqlite");
    let (_scratch, _, _) = routing_controls_fixture::with_construction(&p, |store, base, root| {
        let owner = store.stamp();
        let workspace = base["workspace"].as_str().unwrap();
        let mut writer = SqliteTaskStore::initialize(&path, workspace).unwrap();
        let worker = writer.register_worker("worker").unwrap();
        let deployment = writer.deployment().clone();
        let native = SqliteTaskStore::open_read_only(&path).unwrap();
        let member = |n: i64| object!({"day":{"tag":"int","decimal":(n * DAY).to_string()}});
        let space = asset_record(
            store,
            &owner,
            100,
            "partition_space",
            object!({"axes":["day"],"members":[member(10),member(11)]}),
        );
        let mut tzif = b"TZif\0".to_vec();
        tzif.extend_from_slice(&[0; 15]);
        for count in [0u32, 0, 0, 0, 1, 2] {
            tzif.extend_from_slice(&count.to_be_bytes());
        }
        tzif.extend_from_slice(&[0; 6]);
        tzif.extend_from_slice(b"X\0");
        let time = asset_record(
            store,
            &owner,
            101,
            "partition_time_axis",
            object!({
                "space_revision_id":space,"axis":"day","tzif_hex":identity::hex(&tzif),
                "start_utc":(9*DAY).to_string(),"end_utc":(13*DAY).to_string()
            }),
        );
        let selection = |index| object!({"space_revision_id":space,"member_index":index,"time_axis_binding_id":time});
        let workflow = intend(store, base, 110, &selection(1));
        let original = "day-10-original";
        let rogue = "day-10-unbound";
        let (definition, environment) = {
            let reader = Snapshot::open(root, &p).unwrap();
            let op = reader.read_operation().unwrap();
            let initial = workflows::initial(&reader.connection, &p, &workflow)
                .unwrap()
                .unwrap();
            let result = (
                initial["construction"]["definition"]["record_id"].clone(),
                initial["construction"]["bindings"]["environment_id"].clone(),
            );
            op.finish(&reader.connection, Ok(())).unwrap();
            result
        };
        let scope = object!({"name":["daily"],"account_scope":"local","resource_scope":"daily"});
        let output = object!({"task_path":PRODUCER,"output_name":OUTPUT});
        let key = asset_record(
            store,
            &owner,
            140,
            "asset_key",
            object!({"namespace":"fixture","path":["landing"]}),
        );
        let asset = asset_record(
            store,
            &owner,
            141,
            "asset_definition",
            object!({
                "asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},
                "partition_space_id":space,"inputs":[],"producer_names":["daily"],"check_contract_ids":[],
                "automation_policy_id":null,"publication_scope":["daily"]
            }),
        );
        let binding = asset_record(
            store,
            &owner,
            142,
            "producer_binding",
            object!({
                "producer_name":"daily","definition_id":definition,"environment_id":environment,
                "scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":asset,"output":output}],
                "subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["up"],
                "execution_footprint":[output],"effect_scope_ids":[],"unscoped_effects":true
            }),
        );
        let binding = asset_record(
            store,
            &owner,
            143,
            "asset_binding",
            object!({
                "asset_key_id":key,"asset_definition_id":asset,"scope":scope,
                "partition":{"space_revision_id":space,"values":member(10)},
                "target":{"kind":"PRODUCED","producer_binding_id":binding,"output":output}
            }),
        );
        let fresh = || Snapshot::open(root, &p).unwrap();
        let policy = |action| Policy {
            deployment: &deployment,
            workflow: &workflow,
            original_run: original,
            binding: &binding,
            action,
        };
        let configured = policy(WaitForRepair);
        let initial = Selection {
            workspace_cut: fresh().cut,
            run: original,
        };
        let unresolved = capture(&fresh(), &native, &configured, initial, None).unwrap();
        assert_eq!(
            reopen(&fresh(), &native, &configured, &unresolved, None),
            Ok((Wait, None))
        );
        assert!(matches!(
            authorize_repair(&fresh(), &native, &configured, &unresolved, rogue),
            Err(Error("DAILY_CUSTODY_REPAIR_REQUIRES_FAILURE"))
        ));
        let (failed_receipt, consumer_id) =
            with_bound(&fresh(), &configured, initial, None, |bound| {
                let receipt = complete(&mut writer, &worker, &bound, "original-failure", None);
                Ok((receipt, bound.consumer))
            })
            .unwrap();
        let held = capture(&fresh(), &native, &configured, initial, None).unwrap();
        assert_eq!(
            reopen(&fresh(), &native, &configured, &held, None),
            Ok((Wait, None))
        );
        assert!(matches!(
            authorize_repair(&fresh(), &native, &configured, &held, rogue),
            Err(Error("DAILY_CUSTODY_REPAIR_REQUIRES_FAILURE"))
        ));
        // The fixture owner separately assesses a stopped producer. A receipt
        // under the unreleased native scope did not establish settled failure.
        let hold = native
            .inspect_hold(&failed_receipt.completion.fence.invocation)
            .unwrap()
            .unwrap();
        let reviewed_reason = HoldReason::AcceptedFailure {
            commit: failed_receipt.completion.commit.clone(),
        };
        writer
            .release_stopped_and_assessed(
                &StoppedAndAssessed {
                    deployment: deployment.clone(),
                    hold,
                    actor: StableKey::new("fixture-controller").unwrap(),
                    reason: StableKey::new("stopped-and-assessed").unwrap(),
                    evidence: identity::blob_digest(b"fixture producer stopped without effects"),
                },
                |request| request.hold.summary.reason == reviewed_reason,
            )
            .unwrap();
        let actions = [WaitForRepair, Skip, FailBeforeExecution];
        let failed = actions
            .map(|action| capture(&fresh(), &native, &policy(action), initial, None).unwrap());
        for (action, retained) in actions.into_iter().zip(&failed) {
            assert_eq!(retained.receipt.as_ref(), Some(&failed_receipt));
            assert_eq!(
                reopen(&fresh(), &native, &policy(action), retained, None),
                Ok((Unsatisfied(action), None))
            );
        }
        assert_eq!(
            reopen(&fresh(), &native, &policy(Skip), &failed[0], None),
            Err(Error("DAILY_CUSTODY_POINT_MISMATCH"))
        );
        let cas = LocalArtifacts::initialize(native_scratch.path(), workspace).unwrap();
        let bytes = cas.install(&b"same"[..], 4, deadline()).unwrap();
        let rogue_selection = Selection {
            run: rogue,
            ..initial
        };
        let rogue_receipt = with_bound(&fresh(), &configured, rogue_selection, None, |bound| {
            Ok(complete(
                &mut writer,
                &worker,
                &bound,
                "unbound-success",
                Some((&cas, &bytes)),
            ))
        })
        .unwrap();
        assert_eq!(rogue_receipt.completion.status, OutcomeStatus::Succeeded);
        assert!(matches!(
            capture(&fresh(), &native, &configured, rogue_selection, None),
            Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"))
        ));
        let preexisting =
            authorize_repair(&fresh(), &native, &configured, &failed[0], rogue).unwrap();
        let replacement = "day-10-authorized-repair";
        let grant =
            authorize_repair(&fresh(), &native, &configured, &failed[0], replacement).unwrap();
        asset_record(
            store,
            &owner,
            144,
            "asset_key",
            object!({"namespace":"fixture","path":["unrelated-after-failure"]}),
        );
        let repaired_selection = Selection {
            workspace_cut: fresh().cut,
            run: replacement,
        };
        assert!(repaired_selection.workspace_cut > initial.workspace_cut);
        assert!(matches!(
            capture(
                &fresh(),
                &native,
                &configured,
                Selection {
                    run: rogue,
                    ..repaired_selection
                },
                Some(&preexisting)
            ),
            Err(Error("DAILY_CUSTODY_NATIVE_VIEW"))
        ));
        let pending_repair = capture(
            &fresh(),
            &native,
            &configured,
            repaired_selection,
            Some(&grant),
        )
        .unwrap();
        let repaired_receipt = with_bound(
            &fresh(),
            &configured,
            repaired_selection,
            Some(&grant),
            |bound| {
                Ok(complete(
                    &mut writer,
                    &worker,
                    &bound,
                    "authorized-success",
                    Some((&cas, &bytes)),
                ))
            },
        )
        .unwrap();
        let repaired = capture(
            &fresh(),
            &native,
            &configured,
            repaired_selection,
            Some(&grant),
        )
        .unwrap();
        assert_eq!(repaired.receipt.as_ref(), Some(&repaired_receipt));
        let output = native
            .materializations("authorized-success")
            .unwrap()
            .pop()
            .unwrap();
        let rogue_output = native
            .materializations("unbound-success")
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!(rogue_output.artifact, output.artifact);
        assert_eq!(rogue_output.coordinate, output.coordinate);
        assert_eq!(rogue_output.binding, output.binding);
        assert_ne!(rogue_output.id, output.id);
        let crossed = Retained {
            receipt: Some(rogue_receipt.clone()),
            ..repaired.clone()
        };
        assert_eq!(
            reopen(&fresh(), &native, &configured, &crossed, Some(&grant)),
            Err(Error("DAILY_CUSTODY_POINT_MISMATCH"))
        );
        let crossed_cut = Retained {
            selection: Selection {
                workspace_cut: initial.workspace_cut,
                ..repaired.selection
            },
            ..repaired.clone()
        };
        assert_eq!(
            reopen(&fresh(), &native, &configured, &crossed_cut, Some(&grant)),
            Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"))
        );
        drop(native);
        drop(writer);
        drop(cas);
        std::fs::remove_dir_all(native_scratch.path().join(workspace)).unwrap();
        assert!(LocalArtifacts::open(native_scratch.path(), workspace).is_err());
        let native = SqliteTaskStore::open_read_only(&path).unwrap();
        let reopened = fresh();
        assert_eq!(
            reopen(&reopened, &native, &configured, &repaired, Some(&grant)),
            Ok((Satisfied, Some(output.id.clone())))
        );
        assert_eq!(
            reopen(&fresh(), &native, &configured, &repaired, None),
            Err(Error("DAILY_CUSTODY_UNBOUND_PRODUCER"))
        );
        assert_eq!(
            reopen(
                &fresh(),
                &native,
                &configured,
                &pending_repair,
                Some(&grant)
            ),
            Ok((Wait, None))
        );
        assert_eq!(
            reopen(&fresh(), &native, &configured, &unresolved, None),
            Ok((Wait, None))
        );
        assert_eq!(
            reopen(&fresh(), &native, &configured, &held, None),
            Ok((Wait, None))
        );
        assert_eq!(
            reopen(&fresh(), &native, &configured, &failed[0], None),
            Ok((Unsatisfied(WaitForRepair), None))
        );
        assert!(
            native
                .read_catalog_invocation(&consumer_id)
                .unwrap()
                .is_none()
        );
        assert_eq!(reopened.connection.total_changes(), 0);

        let writes = WriteSet::new(
            StableKey::new(workspace).unwrap(),
            &[WriteScope::Resource(
                StableKey::new("downstream-sink").unwrap(),
            )],
        )
        .unwrap();
        assert!(
            prepare_reservation(
                &reopened,
                &native,
                &configured,
                &pending_repair,
                &grant,
                &writes
            )
            .unwrap()
            .is_none()
        );
        assert!(matches!(
            prepare_reservation(&reopened, &native, &configured, &crossed, &grant, &writes),
            Err(Error("DAILY_CUSTODY_POINT_MISMATCH"))
        ));
        let mut reservation =
            prepare_reservation(&reopened, &native, &configured, &repaired, &grant, &writes)
                .unwrap()
                .unwrap();
        assert_eq!(reservation.consumer.id, consumer_id);
        let mut writer = SqliteTaskStore::open(&path).unwrap();
        let db = Connection::open(&path).unwrap();
        let highwater = || -> i64 {
            db.query_row("SELECT highwater FROM write_generation", [], |r| r.get(0))
                .unwrap()
        };
        let before = highwater();
        let consumer_state = || -> (i64, i64, i64) {
            db.query_row(
                "SELECT
                    (SELECT count(*) FROM invocation WHERE (run,revision,task) = (?1,?2,?3)),
                    (SELECT count(*) FROM attempt WHERE (run,revision,task) = (?1,?2,?3)),
                    (SELECT count(*) FROM write_reservation WHERE (run,revision,task) = (?1,?2,?3))",
                params![consumer_id.run, consumer_id.revision, consumer_id.task],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
        };
        let no_reservation = || {
            assert_eq!(consumer_state(), (0, 0, 0));
            assert_eq!(highwater(), before);
        };
        assert!(
            writer
                .claim(&consumer_id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        // Corrupt only the handoff's receipt witness. The other producer's
        // real success proves the same coordinate and bytes but not authority.
        reservation.repair.receipt = rogue_receipt;
        assert!(matches!(
            writer.reserve_daily_predecessor_fixture(&reservation, &worker),
            Err(crate::native_task::CommandError::Rejected(
                flow_model::native_task::Rejection::Conflict
            ))
        ));
        no_reservation();
        reservation.repair.receipt = repaired_receipt.clone();

        // The genuine receipt still reopens, but the deliberately damaged
        // accepted outcome view can no longer prove this materialization,
        // including with an exact handoff prepared before the change.
        let bundle: Vec<u8> = db
            .query_row(
                "SELECT bundle FROM accepted WHERE commit_id=?1",
                ["authorized-success"],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            db.execute(
                "UPDATE accepted SET bundle=NULL, bundled=0 WHERE commit_id=?1",
                ["authorized-success"],
            )
            .unwrap(),
            1
        );
        assert_eq!(
            native.lookup("authorized-success").unwrap(),
            Some(repaired_receipt.clone())
        );
        assert!(matches!(
            writer.reserve_daily_predecessor_fixture(&reservation, &worker),
            Err(crate::native_task::CommandError::Format)
        ));
        no_reservation();
        assert_eq!(
            reopen(&reopened, &native, &configured, &failed[0], None),
            Ok((Unsatisfied(WaitForRepair), None))
        );
        assert_eq!(
            reopen(&fresh(), &native, &configured, &repaired, Some(&grant)),
            Err(Error("DAILY_CUSTODY_NATIVE_VIEW"))
        );
        assert!(matches!(
            capture(
                &fresh(),
                &native,
                &configured,
                repaired_selection,
                Some(&grant)
            ),
            Err(Error("DAILY_CUSTODY_NATIVE_VIEW"))
        ));
        assert!(
            native
                .read_catalog_invocation(&consumer_id)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            db.execute(
                "UPDATE accepted SET bundle=?1, bundled=1 WHERE commit_id=?2",
                params![bundle, repaired_receipt.completion.commit],
            )
            .unwrap(),
            1
        );

        // Refusal from the ordinary overlap check is an Ok(None) internally.
        // It must roll back private staging rather than leave a ready task.
        let blocker = Invocation {
            id: InvocationId {
                run: "scope-blocker".into(),
                ..consumer_id.clone()
            },
            ..reservation.consumer.clone()
        };
        writer.submit_scoped(&blocker, &writes).unwrap();
        let scope_attempt = writer.claim(&blocker.id, &worker, 60_000).unwrap().unwrap();
        let blocked_highwater = highwater();
        assert_eq!(blocked_highwater, before + 1);
        assert!(matches!(
            writer.reserve_daily_predecessor_fixture(&reservation, &worker),
            Err(crate::native_task::CommandError::Rejected(
                flow_model::native_task::Rejection::Conflict
            ))
        ));
        assert_eq!(consumer_state(), (0, 0, 0));
        assert_eq!(highwater(), blocked_highwater);
        assert_eq!(
            native
                .inspect_daily_reservation_after_loss(&reservation)
                .unwrap(),
            LostReservationReply::NotObserved
        );
        assert!(
            writer
                .claim(&consumer_id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        writer
            .complete(&Completion {
                fence: scope_attempt.fence,
                commit: "scope-blocker-completed".into(),
                status: OutcomeStatus::Succeeded,
                outcome: identity::blob_digest(b"scope-blocker-completed"),
            })
            .unwrap();

        let mut launcher = LauncherRetry(Some((&reservation, &worker)));
        let mut peer = SqliteTaskStore::open(&path).unwrap();
        let barrier = std::sync::Barrier::new(2);
        let admission = std::thread::scope(|scope| {
            let peer = scope.spawn(|| {
                barrier.wait();
                peer.reserve_daily_predecessor_fixture(&reservation, &worker)
                    .unwrap()
            });
            barrier.wait();
            let admission = writer
                .reserve_daily_predecessor_fixture(&reservation, &worker)
                .unwrap();
            match (admission, peer.join().unwrap()) {
                (Some(one), None) | (None, Some(one)) => one,
                _ => panic!("exactly one consumer reservation must win"),
            }
        });
        assert_eq!(admission.invocation, reservation.consumer);
        assert_eq!(admission.fence.invocation, consumer_id);
        assert_eq!(admission.fence.epoch, 1);
        assert!(admission.predecessors.is_empty()); // not a generic same-run edge
        assert_eq!(consumer_state(), (1, 1, 1));
        assert_eq!(highwater(), blocked_highwater + 1);
        // Commit precedes the reply. The test oracle alone sees the complete
        // value; the launcher gets a truncated frame and has no attempt ID.
        let reply = serde_json::to_vec(&admission).unwrap();
        assert!(serde_json::from_slice::<Admission>(&reply[..1]).is_err());
        assert_eq!(
            native
                .inspect_daily_reservation_after_loss(&reservation)
                .unwrap(),
            LostReservationReply::Unconfirmed
        );
        assert!(
            writer
                .claim(&consumer_id, &worker, 60_000)
                .unwrap()
                .is_none()
        );

        let changed_scope = WriteSet::new(
            StableKey::new(workspace).unwrap(),
            &[WriteScope::Resource(
                StableKey::new("different-sink").unwrap(),
            )],
        )
        .unwrap();
        let changed = prepare_reservation(
            &fresh(),
            &native,
            &configured,
            &repaired,
            &grant,
            &changed_scope,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            LauncherRetry::check((&reservation, &worker), (&changed, &worker)),
            Err(Error("DAILY_CUSTODY_RETRY_MISMATCH"))
        );
        assert_eq!(
            LauncherRetry::check((&reservation, &worker), (&reservation, "other-worker")),
            Err(Error("DAILY_CUSTODY_RETRY_MISMATCH"))
        );
        assert!(matches!(
            native.inspect_daily_reservation_after_loss(&changed),
            Err(crate::native_task::CommandError::Rejected(
                Rejection::Conflict
            ))
        ));

        // Advance the lease clock for this one attempt, then let the native
        // recovery writer establish the hold. Reply truncation does not itself
        // prove non-start, stop, or even that a lease has expired.
        assert_eq!(
            db.execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&admission.fence.attempt]
            )
            .unwrap(),
            1
        );
        assert_eq!(
            writer.recover_expired(&consumer_id).unwrap(),
            Recovery::Held
        );
        drop(writer);
        drop(native);
        let native = SqliteTaskStore::open_read_only(&path).unwrap();
        let exact = prepare_reservation(&fresh(), &native, &configured, &repaired, &grant, &writes)
            .unwrap()
            .unwrap();
        let before_retry = native.inspect_hold(&consumer_id).unwrap().unwrap();
        assert_eq!(before_retry.summary.attempt, admission.fence.attempt);
        assert_eq!(before_retry.summary.epoch, admission.fence.epoch);
        assert_eq!(before_retry.summary.generation, blocked_highwater + 1);
        assert_eq!(before_retry.writes, writes);
        assert_eq!(
            launcher.reopen(&native, &exact, &worker),
            Ok(LostReservationReply::HeldWithoutReplayAuthority)
        );
        assert_eq!(
            launcher.reopen(&native, &exact, &worker),
            Err(Error("DAILY_CUSTODY_RETRY_SPENT"))
        );
        let mut writer = SqliteTaskStore::open(&path).unwrap();
        assert!(
            writer
                .reserve_daily_predecessor_fixture(&exact, &worker)
                .unwrap()
                .is_none()
        );
        assert!(
            writer
                .claim(&consumer_id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            writer.renew(&admission.fence, 60_000),
            Err(crate::native_task::CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            native.inspect_hold(&consumer_id).unwrap(),
            Some(before_retry)
        );
        assert!(
            native
                .read_catalog_invocation(&consumer_id)
                .unwrap()
                .unwrap()
                .accepted
                .is_none()
        );
        assert_eq!(consumer_state(), (1, 1, 1));
        assert_eq!(highwater(), blocked_highwater + 1);
        for (action, retained) in actions.into_iter().zip(&failed) {
            assert_eq!(
                reopen(&reopened, &native, &policy(action), retained, None),
                Ok((Unsatisfied(action), None))
            );
        }
    });
}
