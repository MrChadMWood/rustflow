//! The fixture controller retains the selected producer and cut membership.
//! Native reads resolve the original receipts and their exact output evidence.
use super::*;
use crate::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use flow_core::{
    capture_order::UnsatisfiedAction,
    partition::predecessor::condition::{
        Cut, Daily, Day, Decision, Facts, Observation, Output, Point, Query, Reason, Requirement,
        Slot,
    },
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt,
        TaskCommands,
    },
    partition::time::{InvocationTimePin, ValidatedTimeAxis},
    protected_admission::StableKey,
    result_bundle::{
        AssetWriteScope, Coverage, MaterializedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle, ReturnValue, ScopedOutputSlot,
    },
};
use std::time::Duration;

const DAY: i64 = 86400;

struct Producer {
    partition: PartitionSelection,
    invocation: Invocation,
    slot: ScopedOutputSlot,
}

impl Producer {
    fn new(partition: PartitionSelection, run: &str, task: &str, materializes: bool) -> Self {
        // Bind the complete TIME/space/member selection, not the run label.
        let inputs = blob_digest(&serde_json::to_vec(&partition).unwrap());
        let slot = ScopedOutputSlot {
            binding: format!(
                "asset_binding:{}",
                blob_digest(format!("landing\0{inputs}").as_bytes())
            ),
            coordinate: format!("asset_coordinate:{inputs}"),
            scope: AssetWriteScope {
                asset: StableKey::new("landing").unwrap(),
                partition: Some(StableKey::new(&inputs).unwrap()),
            },
        };
        let invocation = Invocation {
            id: InvocationId {
                run: run.into(),
                revision: "rev".into(),
                task: task.into(),
            },
            definition: blob_digest(b"daily-workflow"),
            inputs,
            output_contract: if materializes {
                contract(&slot).digest()
            } else {
                blob_digest(b"ordinary-inline")
            },
            loss_policy: LossPolicy::Hold,
        };
        Self {
            partition,
            invocation,
            slot,
        }
    }

    fn slot(&self) -> Slot<'_> {
        Slot {
            binding: &self.slot.binding,
            coordinate: &self.slot.coordinate,
        }
    }

    fn id(&self) -> &InvocationId {
        &self.invocation.id
    }

    fn submit(&self, writer: &mut SqliteTaskStore, materializes: bool) {
        if materializes {
            writer.submit_materialized_outputs(&self.invocation, &contract(&self.slot))
        } else {
            writer.submit(&self.invocation)
        }
        .unwrap();
    }

    fn accept(
        &self,
        writer: &mut SqliteTaskStore,
        worker: &str,
        artifact: Option<(&LocalArtifacts, &ArtifactRef)>,
    ) -> Receipt {
        self.submit(writer, artifact.is_some());
        let admission = writer.claim(self.id(), worker, 60_000).unwrap().unwrap();
        assert_eq!(admission.invocation, self.invocation);
        let outputs = artifact.map(|(_, reference)| OutputEvidence {
            binding: self.slot.binding.clone(),
            coordinate: self.slot.coordinate.clone(),
            coverage: Coverage::Materialized(reference.clone()),
        });
        let bundle = ResultBundle::new(
            &writer.deployment().namespace,
            ProposedOutcome::Succeeded {
                returned: artifact.is_none().then_some(ReturnValue::Null),
                checks: vec![],
                outputs: outputs.into_iter().collect(),
            },
        )
        .unwrap();
        let completion = Completion {
            fence: admission.fence,
            commit: self.id().run.clone(),
            status: bundle.status(),
            outcome: bundle.outcome_digest(),
        };
        match artifact {
            Some((cas, _)) => {
                writer.complete_local_materializations(&completion, &bundle, cas, 16, deadline())
            }
            None => writer.complete_bundle(&completion, &bundle),
        }
        .unwrap()
    }
}

fn contract(slot: &ScopedOutputSlot) -> MaterializedOutputContract {
    MaterializedOutputContract::new_scoped(vec![slot.clone()]).unwrap()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

enum Captured {
    Unresolved,
    Missing,
    Accepted(String),
}

struct Retained<'a> {
    point: Point<'a>,
    producer: &'a Producer,
    captured: Captured,
}

impl<'a> Retained<'a> {
    fn capture(
        reader: &SqliteTaskStore,
        cut: Cut<'a>,
        producer: &'a Producer,
        closed: bool,
    ) -> Self {
        assert_eq!(reader.deployment(), cut.deployment);
        let captured = match reader.read_catalog_invocation(producer.id()).unwrap() {
            Some(point) if point.recovery_hold.is_none() => match point.accepted {
                Some(receipt) => Captured::Accepted(receipt.completion.commit),
                None => Captured::Unresolved,
            },
            None if closed => Captured::Missing,
            _ => Captured::Unresolved,
        };
        Self {
            point: Point {
                cut,
                partition: &producer.partition,
                invocation: producer.id(),
            },
            producer,
            captured,
        }
    }

    fn load(&self, reader: &SqliteTaskStore) -> Loaded<'a> {
        assert_eq!(reader.deployment(), self.point.cut.deployment);
        // Only resolve the commit retained by this view, never latest-by-task.
        let (receipt, materialization) = if let Captured::Accepted(commit) = &self.captured {
            let receipt = reader.lookup(commit).unwrap().unwrap();
            let mut outputs = reader.materializations(commit).unwrap();
            assert!(outputs.len() <= 1);
            if receipt.completion.status == OutcomeStatus::Succeeded {
                let bundle = reader.lookup_bundle(commit).unwrap().unwrap();
                assert!(if outputs.is_empty() {
                    bundle.is_inline_ordinary()
                } else {
                    contract(&self.producer.slot).matches(&bundle)
                });
            }
            (Some(receipt), outputs.pop())
        } else {
            (None, None)
        };
        Loaded {
            point: self.point,
            slot: self.producer.slot(),
            receipt,
            materialization,
            missing: matches!(self.captured, Captured::Missing),
        }
    }
}

struct Loaded<'a> {
    point: Point<'a>,
    slot: Slot<'a>,
    receipt: Option<Receipt>,
    materialization: Option<NativeMaterialization>,
    missing: bool,
}

impl Loaded<'_> {
    fn facts(&self) -> Facts<'_> {
        let observation = if let Some(receipt) = &self.receipt {
            let output = if let Some(materialization) = &self.materialization {
                Output::Accepted(materialization)
            } else if receipt.completion.status == OutcomeStatus::Succeeded {
                Output::Absent(self.slot)
            } else {
                Output::Unknown
            };
            Observation::Accepted { receipt, output }
        } else if self.missing {
            Observation::Missing
        } else {
            Observation::Unresolved
        };
        Facts {
            point: self.point,
            observation,
        }
    }

    fn query<'a>(
        &'a self,
        anchor: &'a PartitionSelection,
        day: Day,
        requirement: Requirement<'a>,
        on_unsatisfied: UnsatisfiedAction,
    ) -> Query<'a> {
        Query {
            anchor,
            day,
            cut: self.point.cut,
            invocation: self.point.invocation,
            requirement,
            on_unsatisfied,
        }
    }
}

fn assess<'a>(
    daily: &Daily<'_>,
    query: Query<'a>,
    facts: Facts<'a>,
) -> Result<(Decision, Reason<'a>), Error> {
    daily
        .explain(query, facts, &mut |_| Ok(()))
        .map(|r| (r.decision, r.reason))
}

#[test]
fn daily_condition_reopens_exact_failed_and_repaired_native_predecessor() {
    use Decision::{Satisfied, Unsatisfied, Wait};
    use Requirement::{Materialization, TaskSuccess};
    use UnsatisfiedAction::{FailBeforeExecution, Skip, WaitForRepair};
    let p = profile();
    let fixture = fixture(&p);
    let snapshot = Snapshot::open(&fixture.path, &p).unwrap();
    let summary = snapshot.summary().unwrap();
    let workspace = summary["workspace_id"].as_str().unwrap();
    let space_record = snapshot.asset_record(&fixture.space).unwrap();
    let time_record = snapshot.asset_record(&fixture.binding).unwrap();
    let space = PinnedSpace::from_record(&space_record["record"], p.limits).unwrap();
    let axis = ValidatedTimeAxis::from_record(&time_record["record"], p.limits).unwrap();
    let mut meter = |_| Ok(());
    let calendar = axis.fields().compile(&space, p.limits, &mut meter).unwrap();
    let time = InvocationTimePin::from_calendar(
        &fixture.binding,
        &space,
        "day",
        &calendar,
        p.limits,
        &mut meter,
    )
    .unwrap();
    let daily = Daily::new(
        &space,
        &time,
        &calendar,
        10 * DAY..13 * DAY,
        p.limits,
        &mut meter,
    )
    .unwrap();
    let producer = |day: i64, tenant: &str, run, task, materializes| {
        let utc = (day * DAY).to_string();
        let i = space
            .space()
            .members
            .iter()
            .position(|m| {
                m["day"]["decimal"].as_str() == Some(utc.as_str()) && m["tenant"]["value"] == tenant
            })
            .unwrap();
        Producer::new(
            PartitionSelection::for_member(&space, i, Some(&time)).unwrap(),
            run,
            task,
            materializes,
        )
    };
    let first = producer(10, "a", "day-10-a", "extract", false);
    let prior = producer(11, "a", "day-11-a", "extract", false);
    let current = producer(12, "a", "day-12-a", "extract", false);
    let repair = producer(11, "a", "repair-11-a", "extract", true);
    let sibling = producer(11, "b", "day-11-b", "extract", true);
    let unrelated = producer(12, "b", "day-12-b", "unrelated", false);
    let dependent = producer(12, "a", "dependent-12-a", "load", false);
    let today = &current.partition;
    assert_eq!(
        daily.required(today, Day::Prior, &mut meter),
        Ok(prior.partition.clone())
    );
    assert_eq!(
        daily.required(&first.partition, Day::Prior, &mut meter),
        Err(Error("DAILY_CONDITION_SEED_REQUIRED"))
    );

    let scratch = Scratch::new("daily-condition-native");
    let path = scratch.path().join("native.sqlite");
    let cas = LocalArtifacts::initialize(scratch.path(), workspace).unwrap();
    let mut writer = SqliteTaskStore::initialize(&path, workspace).unwrap();
    let deployment: Deployment = writer.deployment().clone();
    let worker = writer.register_worker("worker").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let cut = |revision| Cut {
        revision,
        deployment: &deployment,
    };
    let first_receipt = first.accept(&mut writer, &worker, None);
    let first_cut = Retained::capture(&reader, cut("day-10"), &first, false);
    // A point miss is unresolved unless the controller explicitly closes it.
    let unknown = Retained::capture(&reader, cut("partial"), &prior, false);
    let missing = Retained::capture(&reader, cut("closed-miss"), &prior, true);
    prior.submit(&mut writer, false);
    let pending = Retained::capture(&reader, cut("pending"), &prior, true);
    let admission = writer.claim(prior.id(), &worker, 60_000).unwrap().unwrap();
    let running = Retained::capture(&reader, cut("running"), &prior, true);
    let failed_receipt = writer
        .complete(&Completion {
            fence: admission.fence,
            commit: "day-11-a-failed".into(),
            status: OutcomeStatus::Failed,
            outcome: ResultBundle::new(workspace, ProposedOutcome::Failed)
                .unwrap()
                .outcome_digest(),
        })
        .unwrap();
    let failed = Retained::capture(&reader, cut("failed"), &prior, false);
    let current_receipt = current.accept(&mut writer, &worker, None);
    let current_cut = Retained::capture(&reader, cut("current"), &current, false);

    let old = failed.load(&reader);
    let old_query = old.query(
        today,
        Day::Prior,
        Materialization(prior.slot()),
        WaitForRepair,
    );
    let expected_wait = Ok((Unsatisfied(WaitForRepair), Reason::Failed(&failed_receipt)));
    assert_eq!(assess(&daily, old_query, old.facts()), expected_wait);
    // Passive decisions never submit the dependent; unrelated native work
    // remains ready and completes while the predecessor is unsatisfied.
    assert!(
        reader
            .read_catalog_invocation(dependent.id())
            .unwrap()
            .is_none()
    );
    unrelated.submit(&mut writer, false);
    assert!(
        reader
            .ready(None, 64)
            .unwrap()
            .ready
            .contains(unrelated.id())
    );
    unrelated.accept(&mut writer, &worker, None);

    let bytes = cas.install(&b"same"[..], 4, deadline()).unwrap();
    sibling.accept(&mut writer, &worker, Some((&cas, &bytes)));
    let foreign = Retained::capture(&reader, cut("sibling"), &sibling, false);
    repair.submit(&mut writer, true);
    let planned = Retained::capture(&reader, cut("repair-planned"), &repair, false);
    let repaired_receipt = repair.accept(&mut writer, &worker, Some((&cas, &bytes)));
    let repaired = Retained::capture(&reader, cut("repaired"), &repair, false);
    drop(reader);
    drop(writer);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();

    for policy in [WaitForRepair, Skip, FailBeforeExecution] {
        for (cut, decision, reason) in [
            (&unknown, Wait, Reason::Unresolved),
            (&missing, Unsatisfied(policy), Reason::Missing),
            (&pending, Wait, Reason::Unresolved),
            (&running, Wait, Reason::Unresolved),
            (
                &failed,
                Unsatisfied(policy),
                Reason::Failed(&failed_receipt),
            ),
            (&planned, Wait, Reason::Unresolved),
        ] {
            let view = cut.load(&reader);
            let query = view.query(today, Day::Prior, TaskSuccess, policy);
            assert_eq!(assess(&daily, query, view.facts()), Ok((decision, reason)));
        }
    }
    for (anchor, day, cut, receipt) in [
        (&prior.partition, Day::Prior, &first_cut, &first_receipt),
        (today, Day::Current, &current_cut, &current_receipt),
    ] {
        let view = cut.load(&reader);
        let task = view.query(anchor, day, TaskSuccess, Skip);
        let output = Query {
            requirement: Materialization(view.slot),
            ..task
        };
        assert_eq!(
            assess(&daily, task, view.facts()),
            Ok((Satisfied, Reason::TaskSucceeded(receipt)))
        );
        assert_eq!(
            assess(&daily, output, view.facts()),
            Ok((Unsatisfied(Skip), Reason::NoMaterialization(receipt)))
        );
        let incomplete = Facts {
            observation: Observation::Accepted {
                receipt,
                output: Output::Unknown,
            },
            ..view.facts()
        };
        assert_eq!(
            assess(&daily, output, incomplete),
            Ok((Wait, Reason::OutputUnknown(receipt)))
        );
        let other_slot = Query {
            requirement: Materialization(sibling.slot()),
            ..output
        };
        assert_eq!(
            assess(&daily, other_slot, view.facts()),
            Err(Error("DAILY_CONDITION_OUTPUT_MISMATCH"))
        );
    }

    let failed = failed.load(&reader);
    assert_eq!(assess(&daily, old_query, failed.facts()), expected_wait);
    let foreign = foreign.load(&reader);
    assert_eq!(
        assess(&daily, old_query, foreign.facts()),
        Err(Error("DAILY_CONDITION_POINT_MISMATCH"))
    );
    let wrong_receipt = Facts {
        point: failed.point,
        ..foreign.facts()
    };
    assert_eq!(
        assess(&daily, old_query, wrong_receipt),
        Err(Error("DAILY_CONDITION_RECEIPT_MISMATCH"))
    );

    let repaired = repaired.load(&reader);
    let output = repaired.materialization.as_ref().unwrap();
    let sibling_output = foreign.materialization.as_ref().unwrap();
    assert_eq!(output.artifact, bytes);
    assert_eq!(output.artifact, sibling_output.artifact);
    assert_ne!(output.id, sibling_output.id);
    let query = repaired.query(
        today,
        Day::Prior,
        Materialization(repair.slot()),
        WaitForRepair,
    );
    assert_eq!(
        assess(&daily, query, repaired.facts()),
        Ok((Satisfied, Reason::Materialized(&repaired_receipt, output)))
    );
    let task = Query {
        requirement: TaskSuccess,
        ..query
    };
    assert_eq!(
        assess(&daily, task, repaired.facts()),
        Ok((Satisfied, Reason::TaskSucceeded(&repaired_receipt)))
    );
    let wrong_cut = Query {
        cut: old_query.cut,
        ..query
    };
    assert_eq!(
        assess(&daily, wrong_cut, repaired.facts()),
        Err(Error("DAILY_CONDITION_POINT_MISMATCH"))
    );
    let wrong_output = Facts {
        observation: Observation::Accepted {
            receipt: &repaired_receipt,
            output: Output::Accepted(sibling_output),
        },
        ..repaired.facts()
    };
    assert_eq!(
        assess(&daily, query, wrong_output),
        Err(Error("DAILY_CONDITION_OUTPUT_MISMATCH"))
    );
    assert!(
        reader
            .read_catalog_invocation(dependent.id())
            .unwrap()
            .is_none()
    );
}
