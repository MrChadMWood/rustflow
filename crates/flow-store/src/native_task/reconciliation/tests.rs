use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    identity::blob_digest,
    native_consumption::{
        DestinationEvidence, ProtectedConsumptionCommands, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent,
    },
    native_hold::{HeldResolutionAction, HeldResolutionRequest, StoppedAndAssessed},
    native_non_start::NonStartEligibilityRequest,
    native_repeat::{DeliberateRepeatRequest, RepeatRisk},
    native_selection::CaptureSelectionRequest,
    native_task::EmptyCapture,
    protected_admission::{ProtectedAdmission, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn invocation(task: &str, pin: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"input"),
        output_contract: pin,
        loss_policy: LossPolicy::Hold,
    }
}

struct Fixture {
    scratch: Scratch,
    store: SqliteTaskStore,
    admission: Admission,
    confirmation: ConsumptionConfirmation,
    artifact: std::path::PathBuf,
    ids: Vec<String>,
    policy: String,
    schema: String,
    worker: String,
    writes: WriteSet,
}

fn fixture() -> Fixture {
    fixture_route(false)
}

fn fixture_route(gated: bool) -> Fixture {
    let scratch = Scratch::new("reconcile-consume");
    let cas = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("source"), WS).unwrap();
    let deadline = || std::time::Instant::now() + Duration::from_secs(10);
    let reference = cas.install(&b"input"[..], 5, deadline()).unwrap();
    let artifact = scratch
        .path()
        .join(WS)
        .join(reference.local_blob_name().unwrap());
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "orders".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(reference),
            }],
        },
    )
    .unwrap();
    let schema = blob_digest(b"schema");
    let capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: schema.clone(),
    };
    let batch = invocation("capture", contract.digest());
    store
        .submit_capture_batch(&batch, &contract, &capture.source, 0)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let permit = store.claim(&batch.id, &worker, 60_000).unwrap().unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                commit: "captured".into(),
                fence: permit.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &cas,
            5,
            deadline(),
        )
        .unwrap();
    let ids: Vec<_> = store
        .materializations("captured")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let policy = blob_digest(b"policy");
    let readers = [(schema.clone(), blob_digest(b"reader"))].into();
    let request = selection_request(&ids, &policy, &readers);
    let plan = store.plan_protected_inputs(&request).unwrap();
    let confirmation = ConsumptionConfirmation::for_selection(
        &plan,
        &DestinationEvidence {
            scope: plan.scope(),
            operation: "load",
            selection_digest: plan.digest(),
            receipt_digest: &blob_digest(b"durable destination no-op"),
            applied: &ids,
            changed_rows: 0,
        },
    )
    .unwrap();
    let mut load = invocation("load", confirmation.contract_digest());
    load.inputs = plan.digest().into();
    let writes = WriteSet::new(
        key(WS),
        &[
            WriteScope::Resource(key("warehouse")),
            WriteScope::Asset {
                asset: key("target"),
                partition: Some(key("east")),
            },
        ],
    )
    .unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, "load").unwrap();
    let admission = if gated {
        let protected = store
            .submit_gated_consumption(&load, &request, "load", &writes)
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&load.id, &worker, 60_000, &protected, &intent)
            .unwrap()
            .unwrap();
        Admission {
            invocation: load,
            fence,
            lease_until_ms: 0,
            predecessors: vec![],
        }
    } else {
        let protected = store
            .submit_protected_consumption(&load, &request, "load", &writes)
            .unwrap();
        store
            .claim_consumption(&load.id, &worker, 60_000, &protected, &intent)
            .unwrap()
            .unwrap()
    };
    Fixture {
        scratch,
        store,
        admission,
        confirmation,
        artifact,
        ids,
        policy,
        schema,
        worker,
        writes,
    }
}

fn prepare_non_start_replacement(f: &mut Fixture) -> NonStartEligibilityRequest {
    let original = &f.admission.fence.invocation;
    f.store.cancel(original).unwrap();
    let hold = f.store.inspect_hold(original).unwrap().unwrap();
    let authority = f.store.deployment().clone();
    f.store
        .seal_dispatch_without_authorization(&flow_model::native_dispatch_gate::SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("sealer"),
            reason: key("unstarted"),
        })
        .unwrap();
    let mut replacement = f.admission.invocation.clone();
    replacement.id.run = "replacement".into();
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let request = selection_request(&f.ids, &f.policy, &readers);
    f.store
        .submit_gated_consumption(&replacement, &request, "load", &f.writes)
        .unwrap();
    NonStartEligibilityRequest {
        authority,
        original: original.clone(),
        attempt: key(&hold.summary.attempt),
        hold_generation: hold.summary.generation,
        replacement: replacement.id,
        actor: key("operator"),
        reason: key("exact-replacement"),
    }
}

fn select_replacement(f: &mut Fixture) -> NonStartEligibilityRequest {
    let decision = prepare_non_start_replacement(f);
    assert!(f.store.record_non_start_eligibility(&decision).unwrap());
    decision
}

#[test]
fn non_start_replacement_wrong_pins_leave_exact_claim_available() {
    let mut f = fixture_route(true);
    let decision = select_replacement(&mut f);
    let hold = f.store.inspect_hold(&decision.original).unwrap().unwrap();
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let request = selection_request(&f.ids, &f.policy, &readers);
    let plan = f.store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, "load").unwrap();
    let other_intent = ProtectedConsumptionIntent::for_selection(&plan, "other-load").unwrap();
    let subset = WriteSet::new(key(WS), &f.writes.scopes()[..1]).unwrap();
    let mut scopes = f.writes.scopes().to_vec();
    scopes.push(WriteScope::Resource(key("extra")));
    let superset = WriteSet::new(key(WS), &scopes).unwrap();
    let foreign = WriteSet::new(
        key("workspace:r128:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        f.writes.scopes(),
    )
    .unwrap();

    for (intent, writes) in [
        (&other_intent, &f.writes),
        (&intent, &subset),
        (&intent, &superset),
        (&intent, &foreign),
    ] {
        assert!(matches!(
            f.store
                .reserve_non_start_replacement_exact(&decision, &f.worker, 60_000, intent, writes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            f.store.inspect_hold(&decision.original).unwrap().as_ref(),
            Some(&hold)
        );
    }

    let fence = f
        .store
        .reserve_non_start_replacement_exact(&decision, &f.worker, 60_000, &intent, &f.writes)
        .unwrap()
        .unwrap();
    assert_eq!(fence.invocation, decision.replacement);
    assert_eq!(fence.epoch, 1);
    assert!(f.store.inspect_hold(&decision.original).unwrap().is_none());
    assert!(
        f.store
            .reserve_non_start_replacement_exact(&decision, &f.worker, 60_000, &intent, &f.writes)
            .unwrap()
            .is_none()
    );
}

#[test]
fn non_start_replacement_claim_rolls_back_and_only_one_claim_wins() {
    let mut f = fixture_route(true);
    let decision = select_replacement(&mut f);
    let seal = f
        .store
        .lookup_dispatch_gate_seal(&decision.original)
        .unwrap()
        .unwrap();
    let mut wrong = decision.clone();
    wrong.reason = key("wrong");
    assert!(
        f.store
            .reserve_non_start_replacement(&wrong, &f.worker, 60_000)
            .is_err()
    );
    assert!(
        f.store
            .claim(&decision.replacement, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let request = selection_request(&f.ids, &f.policy, &readers);
    let plan = f.store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, "load").unwrap();
    let mut invocation = f.admission.invocation.clone();
    invocation.id = decision.replacement.clone();
    let admission = f
        .store
        .submit_gated_consumption(&invocation, &request, "load", &f.writes)
        .unwrap();
    assert!(
        f.store
            .reserve_gated_consumption(
                &decision.replacement,
                &f.worker,
                60_000,
                &admission,
                &intent
            )
            .unwrap()
            .is_none()
    );

    f.store.conn.execute_batch("CREATE TEMP TRIGGER fail_transfer BEFORE UPDATE OF released ON write_reservation BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(
        f.store
            .reserve_non_start_replacement_exact(&decision, &f.worker, 60_000, &intent, &f.writes)
            .is_err()
    );
    assert_eq!(
        f.store.inspect_hold(&decision.original).unwrap(),
        Some(seal.original.clone())
    );
    assert_eq!(
        f.store
            .lookup_non_start_eligibility(&decision.original)
            .unwrap(),
        Some(decision.clone())
    );
    f.store
        .conn
        .execute_batch("DROP TRIGGER fail_transfer;")
        .unwrap();

    let barrier = std::sync::Barrier::new(2);
    let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
    let fence = std::thread::scope(|scope| {
        let (barrier, decision, worker) = (&barrier, &decision, &f.worker);
        let rival = scope.spawn(move || {
            barrier.wait();
            peer.reserve_non_start_replacement(decision, worker, 60_000)
                .unwrap()
        });
        barrier.wait();
        let claimed = f
            .store
            .reserve_non_start_replacement_exact(decision, worker, 60_000, &intent, &f.writes)
            .unwrap();
        match (claimed, rival.join().unwrap()) {
            (Some(fence), None) | (None, Some(fence)) => fence,
            other => panic!("expected exactly one claim, received {other:?}"),
        }
    });
    assert_eq!(fence.invocation, decision.replacement);
    assert_ne!(fence.attempt, decision.attempt.as_str());
    assert!(f.store.inspect_hold(&decision.original).unwrap().is_none());
    assert_eq!(
        f.store
            .lookup_dispatch_gate_seal(&decision.original)
            .unwrap(),
        Some(seal)
    );
    assert!(
        f.store
            .lookup_hold_release(&decision.original)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.store.cancel(&decision.original).unwrap(),
        flow_model::native_task::Cancellation::ExclusionReleased
    );
    assert_eq!(
        f.store.recover_expired(&decision.original).unwrap(),
        Recovery::ExclusionReleased
    );
    let release = StoppedAndAssessed {
        deployment: decision.authority.clone(),
        hold: f
            .store
            .lookup_dispatch_gate_seal(&decision.original)
            .unwrap()
            .unwrap()
            .original,
        actor: key("operator"),
        reason: key("assessed"),
        evidence: blob_digest(b"evidence"),
    };
    assert!(
        f.store
            .release_stopped_and_assessed(&release, |_| panic!("not an assessed hold"))
            .is_err()
    );

    let completion = Completion {
        commit: "replacement-commit".into(),
        fence: fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: f.confirmation.outcome_digest(),
    };
    let evidence = DestinationEvidence {
        scope: plan.scope(),
        operation: "load",
        selection_digest: plan.digest(),
        receipt_digest: &blob_digest(b"durable destination no-op"),
        applied: &f.ids,
        changed_rows: 0,
    };
    assert!(
        f.store
            .complete_consumption(&completion, &request, &evidence, |_| Ok(()))
            .is_err()
    );
    assert!(f.store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!f.store.authorize_gated_dispatch(&fence).unwrap());
    f.store
        .complete_consumption(&completion, &request, &evidence, |_| Ok(()))
        .unwrap();
    assert_eq!(
        f.store
            .consumed_input(plan.scope(), &f.ids[0])
            .unwrap()
            .as_deref(),
        Some("replacement-commit")
    );
    assert!(
        f.store
            .reserve_non_start_replacement(&decision, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );

    f.store.deactivate().unwrap();
    let mut restored = SqliteTaskStore::restore_inactive(
        &f.scratch.path().join("source"),
        &f.scratch.path().join("restored"),
    )
    .unwrap();
    assert_eq!(
        restored
            .lookup_non_start_eligibility(&decision.original)
            .unwrap(),
        Some(decision.clone())
    );
    assert!(
        restored
            .lookup_hold_release(&decision.original)
            .unwrap()
            .is_none()
    );
    assert!(
        restored
            .reserve_non_start_replacement(&decision, &f.worker, 60_000)
            .is_err()
    );
    assert_ne!(restored.activate_restored().unwrap(), decision.authority);

    let mut active = SqliteTaskStore::open(&f.scratch.path().join("restored")).unwrap();
    assert_eq!(
        active
            .lookup_non_start_eligibility(&decision.original)
            .unwrap(),
        Some(decision.clone())
    );
    let worker = active.register_worker("restored-worker").unwrap();
    assert!(matches!(
        active.reserve_non_start_replacement(&decision, &worker, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    f.store
        .conn
        .execute(
            "DELETE FROM consumed_input WHERE commit_id = 'replacement-commit'",
            [],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(
            &f.scratch.path().join("source"),
            &f.scratch.path().join("missing-progress")
        ),
        Err(CommandError::Format)
    ));
}

#[test]
fn non_start_replacement_rechecks_pending_inputs_and_cannot_be_chained() {
    let mut f = fixture_route(true);
    let decision = select_replacement(&mut f);
    let scope = f.confirmation.scope().digest();
    f.store
        .conn
        .execute(
            "INSERT INTO consumed_input VALUES (?1, ?2, 'captured')",
            params![scope, f.ids[0]],
        )
        .unwrap();
    assert!(
        f.store
            .reserve_non_start_replacement(&decision, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
    f.store
        .conn
        .execute("DELETE FROM consumed_input", [])
        .unwrap();

    // Add a second reservation to the overlap set via a fault fixture. The
    // command may bypass only the original generation selected by the seal.
    let blocker = invocation("blocker", blob_digest(b"other-contract"));
    let other_writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("other"))]).unwrap();
    f.store.submit_scoped(&blocker, &other_writes).unwrap();
    let blocker = f
        .store
        .claim(&blocker.id, &f.worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    f.store
        .conn
        .execute(
            "UPDATE declared_write SET name = 'warehouse' WHERE task = 'blocker'",
            [],
        )
        .unwrap();
    assert!(
        f.store
            .reserve_non_start_replacement(&decision, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
    f.store
        .conn
        .execute(
            "UPDATE declared_write SET name = 'other' WHERE task = 'blocker'",
            [],
        )
        .unwrap();
    f.store
        .complete(&Completion {
            commit: "blocker-commit".into(),
            fence: blocker,
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"other"),
        })
        .unwrap();

    let fence = f
        .store
        .reserve_non_start_replacement(&decision, &f.worker, 60_000)
        .unwrap()
        .unwrap();
    f.store.cancel(&decision.replacement).unwrap();
    let hold = f
        .store
        .inspect_hold(&decision.replacement)
        .unwrap()
        .unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    f.store
        .seal_dispatch_without_authorization(&flow_model::native_dispatch_gate::SealDispatchGate {
            authority: decision.authority.clone(),
            hold: hold.clone(),
            actor: key("operator"),
            reason: key("also-unstarted"),
        })
        .unwrap();
    let mut chain = f.admission.invocation.clone();
    chain.id.run = "chained".into();
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let request = selection_request(&f.ids, &f.policy, &readers);
    f.store
        .submit_gated_consumption(&chain, &request, "load", &f.writes)
        .unwrap();
    assert!(
        f.store
            .record_non_start_eligibility(
                &flow_model::native_non_start::NonStartEligibilityRequest {
                    original: decision.replacement.clone(),
                    replacement: chain.id,
                    attempt: key(&fence.attempt),
                    hold_generation: hold.summary.generation,
                    ..decision.clone()
                }
            )
            .is_err()
    );
    f.store.deactivate().unwrap();
    let path = f.scratch.path().join("source");
    SqliteTaskStore::restore_inactive(&path, &f.scratch.path().join("valid")).unwrap();
    f.store
        .conn
        .execute(
            "UPDATE protected_key SET attempt = ?1 WHERE attempt = ?2",
            params![fence.attempt, decision.attempt.as_str()],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &f.scratch.path().join("wrong-owner")),
        Err(CommandError::Format)
    ));
    f.store
        .conn
        .execute(
            "UPDATE protected_key SET attempt = ?2 WHERE attempt = ?1",
            params![fence.attempt, decision.attempt.as_str()],
        )
        .unwrap();
    f.store
        .conn
        .execute("DELETE FROM non_start_use", [])
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &f.scratch.path().join("invalid")),
        Err(CommandError::Format)
    ));
}

fn selection_request<'a>(
    ids: &'a [String],
    policy: &'a str,
    readers: &'a std::collections::BTreeMap<String, String>,
) -> CaptureSelectionRequest<'a> {
    CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "target-v1",
        generation: std::num::NonZeroU64::MIN,
        policy,
        source: "orders",
        cut: 1,
        after: 0,
        limit: 1,
        readers,
        exact_inputs: Some(ids),
    }
}

impl Fixture {
    fn request(&self, store: &SqliteTaskStore) -> ReconcileConsumption {
        ReconcileConsumption {
            authority: store.deployment().clone(),
            held: store
                .inspect_held_consumption(&self.admission.invocation.id)
                .unwrap()
                .unwrap(),
            actor: key("operator"),
            reason: key("destination-confirmed"),
            commit: key("reconciled"),
            confirmation: self.confirmation.clone(),
        }
    }

    fn repeat_request(&self, replacement: InvocationId) -> DeliberateRepeatRequest {
        DeliberateRepeatRequest {
            authority: self.store.deployment().clone(),
            original: self
                .store
                .inspect_hold(&self.admission.invocation.id)
                .unwrap()
                .unwrap(),
            replacement,
            actor: key("repeat-operator"),
            reason: key("repair-after-possible-dispatch"),
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        }
    }

    fn repeat_invocation(&self, run: &str) -> Invocation {
        let mut invocation = self.admission.invocation.clone();
        invocation.id.run = run.into();
        invocation
    }

    fn submit_repeat(
        &mut self,
        invocation: &Invocation,
        gated: bool,
    ) -> (ProtectedAdmission, ProtectedConsumptionIntent) {
        let readers = [(self.schema.clone(), blob_digest(b"reader"))].into();
        let selection = selection_request(&self.ids, &self.policy, &readers);
        let plan = self.store.plan_capture_inputs(&selection).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, "load").unwrap();
        let admission = if gated {
            self.store
                .submit_gated_consumption(invocation, &selection, "load", &self.writes)
        } else {
            self.store
                .submit_protected_consumption(invocation, &selection, "load", &self.writes)
        }
        .unwrap();
        (admission, intent)
    }
}

fn deliberate_repeat_fixture() -> (Fixture, DeliberateRepeatRequest) {
    let mut f = fixture_route(true);
    assert!(
        f.store
            .authorize_gated_dispatch(&f.admission.fence)
            .unwrap()
    );
    f.store.cancel(&f.admission.invocation.id).unwrap();
    let replacement = f.repeat_invocation("repeat-replacement");
    f.submit_repeat(&replacement, true);
    let request = f.repeat_request(replacement.id);
    (f, request)
}

fn repeat_use_count(store: &SqliteTaskStore) -> i64 {
    store
        .conn
        .query_row("SELECT count(*) FROM deliberate_repeat_use", [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn gated_discovery_filters_both_replacement_decisions_in_a_bounded_page() {
    for non_start in [true, false] {
        let mut f = fixture_route(true);
        let original = f.admission.invocation.id.clone();
        let mut non_start_decision = None;
        if non_start {
            non_start_decision = Some(prepare_non_start_replacement(&mut f));
        } else {
            assert!(
                f.store
                    .authorize_gated_dispatch(&f.admission.fence)
                    .unwrap()
            );
            f.store.cancel(&original).unwrap();
        }

        let replacement = f.repeat_invocation("a-planned-replacement");
        let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
        let selection = selection_request(&f.ids, &f.policy, &readers);
        f.store
            .submit_planned_gated_consumption(
                replacement.id.clone(),
                replacement.definition,
                &[],
                &selection,
                "load",
                &f.writes,
            )
            .unwrap();
        assert_eq!(
            f.store.ready_planned_gated(None, 1).unwrap().ready,
            std::slice::from_ref(&replacement.id)
        );

        if let Some(mut decision) = non_start_decision {
            decision.replacement = replacement.id.clone();
            assert!(f.store.record_non_start_eligibility(&decision).unwrap());
        } else {
            let decision = f.repeat_request(replacement.id.clone());
            assert!(f.store.record_deliberate_repeat(&decision).unwrap());
        }
        let page = f.store.ready_planned_gated(None, 1).unwrap();
        assert!(page.ready.is_empty());
        assert_eq!(page.scanned, 1);
        assert_eq!(page.next, Some(replacement.id));
        let end = f.store.ready_planned_gated(page.next.as_ref(), 1).unwrap();
        assert_eq!((end.scanned, end.next), (0, None));
        assert!(f.store.ready_planned_gated(None, 0).is_err());
        assert!(
            f.store
                .ready_planned_gated(None, MAX_DISCOVERY_PAGE + 1)
                .is_err()
        );
        f.store.deactivate().unwrap();
        assert!(matches!(
            f.store.ready_planned_gated(None, 1),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    }
}

fn held_resolution(store: &SqliteTaskStore, id: &InvocationId) -> HeldResolutionRequest {
    HeldResolutionRequest {
        authority: store.deployment().clone(),
        hold: store.inspect_hold(id).unwrap().unwrap(),
        action: HeldResolutionAction::Abandon,
        actor: key("resolution-operator"),
        reason: key("do-not-replace"),
    }
}

fn retained_keys(store: &SqliteTaskStore, attempt: &str) -> Vec<(String, String)> {
    store
        .conn
        .prepare("SELECT kind, key FROM protected_key WHERE attempt = ?1 ORDER BY kind, key")
        .unwrap()
        .query_map([attempt], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn held_resolution_insert_rolls_back_and_ordered_history_survives_inactive_restore() {
    let mut f = fixture();
    let id = &f.admission.invocation.id;
    let failed = Completion {
        commit: "held-failure".into(),
        fence: f.admission.fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"accepted failure"),
    };
    f.store.complete(&failed).unwrap();
    let abandon = held_resolution(&f.store, id);
    assert_eq!(
        abandon.hold.summary.reason,
        HoldReason::AcceptedFailure {
            commit: failed.commit.clone()
        }
    );
    let keep = HeldResolutionRequest {
        action: HeldResolutionAction::KeepHeld,
        reason: key("await-evidence"),
        ..abandon.clone()
    };
    let source = f.scratch.path().join("source");
    let peer = SqliteTaskStore::open_read_only(&source).unwrap();
    let keys = retained_keys(&peer, &failed.fence.attempt);
    assert!(!keys.is_empty());
    let receipt = peer.lookup(&failed.commit).unwrap().unwrap();

    let mut wrong = keep.clone();
    wrong.hold.writes = WriteSet::new(key(WS), &f.writes.scopes()[..1]).unwrap();
    assert!(matches!(
        f.store.record_held_resolution(&wrong),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let kept_at = f.store.record_held_resolution(&keep).unwrap();
    assert!(kept_at > keep.hold.summary.generation);
    f.store.conn.execute_batch("CREATE TEMP TRIGGER fail_held_resolution AFTER INSERT ON held_resolution BEGIN SELECT RAISE(ABORT, 'held resolution fixture'); END;").unwrap();
    assert!(matches!(
        f.store.record_held_resolution(&abandon),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(
        peer.lookup_held_resolutions(id).unwrap(),
        [(keep.clone(), kept_at)]
    );
    assert_eq!(peer.inspect_hold(id).unwrap().as_ref(), Some(&keep.hold));
    assert_eq!(retained_keys(&peer, &failed.fence.attempt), keys);
    assert_eq!(
        peer.lookup(&failed.commit).unwrap().as_ref(),
        Some(&receipt)
    );
    f.store
        .conn
        .execute_batch("DROP TRIGGER fail_held_resolution")
        .unwrap();

    let abandoned_at = f.store.record_held_resolution(&abandon).unwrap();
    // Nothing else allocated between the keep and abandon commands: the
    // failed insertion must also roll back the audit generation allocation.
    assert_eq!(abandoned_at, kept_at + 1);
    assert_eq!(f.store.record_held_resolution(&keep).unwrap(), kept_at);
    assert_eq!(
        f.store.record_held_resolution(&abandon).unwrap(),
        abandoned_at
    );
    assert!(matches!(
        f.store.record_held_resolution(&HeldResolutionRequest {
            reason: key("changed-reason"),
            ..abandon.clone()
        }),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let history = [(keep, kept_at), (abandon.clone(), abandoned_at)];
    assert_eq!(peer.lookup_held_resolutions(id).unwrap(), history);
    assert_eq!(peer.lookup_hold_release(id).unwrap(), None);
    assert_eq!(peer.lookup_consumption_reconciliation(id).unwrap(), None);
    assert_eq!(
        peer.pending_outcomes(10).unwrap(),
        ["captured", "held-failure"]
    );

    f.store.deactivate().unwrap();
    let dest = f.scratch.path().join("restored");
    let mut restored = SqliteTaskStore::restore_inactive(&source, &dest).unwrap();
    assert_eq!(restored.lookup_held_resolutions(id).unwrap(), history);
    assert_eq!(
        restored.inspect_hold(id).unwrap().as_ref(),
        Some(&abandon.hold)
    );
    assert!(matches!(
        restored.record_held_resolution(&abandon),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_ne!(restored.activate_restored().unwrap(), abandon.authority);
    let mut active = SqliteTaskStore::open(&dest).unwrap();
    assert!(matches!(
        active.record_held_resolution(&abandon),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(active.lookup_held_resolutions(id).unwrap(), history);
    assert_eq!(active.inspect_hold(id).unwrap(), Some(abandon.hold));
    assert_eq!(retained_keys(&active, &failed.fence.attempt), keys);
    assert_eq!(active.lookup(&failed.commit).unwrap(), Some(receipt));
}

enum HeldReplacement {
    NonStart(NonStartEligibilityRequest),
    Repeat(DeliberateRepeatRequest),
}

impl HeldReplacement {
    fn fixture(non_start: bool) -> (Fixture, Self) {
        if non_start {
            let mut f = fixture_route(true);
            let request = prepare_non_start_replacement(&mut f);
            (f, Self::NonStart(request))
        } else {
            let (f, request) = deliberate_repeat_fixture();
            (f, Self::Repeat(request))
        }
    }

    fn record(&self, store: &mut SqliteTaskStore) -> Result<bool> {
        match self {
            Self::NonStart(request) => store.record_non_start_eligibility(request),
            Self::Repeat(request) => store.record_deliberate_repeat(request),
        }
    }

    fn replacement_id(&self) -> &InvocationId {
        match self {
            Self::NonStart(request) => &request.replacement,
            Self::Repeat(request) => &request.replacement,
        }
    }

    fn reserve(&self, store: &mut SqliteTaskStore, f: &Fixture) -> Result<Option<Fence>> {
        let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
        let request = selection_request(&f.ids, &f.policy, &readers);
        let plan = store.plan_capture_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, "load").unwrap();
        match self {
            Self::NonStart(request) => store.reserve_non_start_replacement_exact(
                request, &f.worker, 60_000, &intent, &f.writes,
            ),
            Self::Repeat(request) => store
                .reserve_deliberate_repeat_exact(request, &f.worker, 60_000, &intent, &f.writes),
        }
    }

    fn assert_retained(&self, store: &SqliteTaskStore, id: &InvocationId, retained: bool) {
        match self {
            Self::NonStart(request) => assert_eq!(
                store.lookup_non_start_eligibility(id).unwrap().as_ref(),
                retained.then_some(request)
            ),
            Self::Repeat(request) => assert_eq!(
                store.lookup_deliberate_repeat(id).unwrap().as_ref(),
                retained.then_some(request)
            ),
        }
    }
}

#[test]
fn held_resolution_abandon_vetoes_both_new_and_pre_recorded_replacements() {
    for non_start in [true, false] {
        for pre_recorded in [true, false] {
            let (mut f, replacement) = HeldReplacement::fixture(non_start);
            let id = &f.admission.invocation.id;
            let abandon = held_resolution(&f.store, id);
            let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
            let keys = retained_keys(&peer, &abandon.hold.summary.attempt);
            assert!(!keys.is_empty());
            if pre_recorded {
                assert!(replacement.record(&mut peer).unwrap());
            }
            let generation = f.store.record_held_resolution(&abandon).unwrap();
            if pre_recorded {
                assert!(matches!(
                    replacement.reserve(&mut peer, &f),
                    Ok(None) | Err(CommandError::Rejected(_))
                ));
            } else {
                assert!(matches!(
                    replacement.record(&mut peer),
                    Ok(false) | Err(CommandError::Rejected(_))
                ));
            }
            replacement.assert_retained(&peer, id, pre_recorded);
            let candidate = read_invocation(&peer.conn, replacement.replacement_id())
                .unwrap()
                .unwrap();
            assert_eq!((candidate.epoch, candidate.state.as_str()), (0, "ready"));
            assert_eq!(peer.inspect_hold(id).unwrap().as_ref(), Some(&abandon.hold));
            assert_eq!(retained_keys(&peer, &abandon.hold.summary.attempt), keys);
            assert_eq!(peer.lookup_hold_release(id).unwrap(), None);
            assert_eq!(
                peer.lookup_held_resolutions(id).unwrap(),
                [(abandon, generation)]
            );

            let scoped = invocation("overlapping-writer", blob_digest(b"scoped"));
            peer.submit_scoped(&scoped, &f.writes).unwrap();
            assert!(peer.claim(&scoped.id, &f.worker, 60_000).unwrap().is_none());
        }
    }
}

#[test]
fn held_resolution_keep_held_allows_both_transfers_and_fresh_abandon_then_is_stale() {
    for non_start in [true, false] {
        let (mut f, replacement) = HeldReplacement::fixture(non_start);
        let id = &f.admission.invocation.id;
        let abandon = held_resolution(&f.store, id);
        let keep = HeldResolutionRequest {
            action: HeldResolutionAction::KeepHeld,
            ..abandon.clone()
        };
        let generation = f.store.record_held_resolution(&keep).unwrap();
        let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
        assert!(replacement.record(&mut peer).unwrap());
        let fence = replacement.reserve(&mut peer, &f).unwrap().unwrap();
        assert_eq!(&fence.invocation, replacement.replacement_id());
        assert_eq!(f.store.inspect_hold(id).unwrap(), None);
        assert!(matches!(
            f.store.record_held_resolution(&abandon),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(f.store.record_held_resolution(&keep).unwrap(), generation);
        assert_eq!(
            peer.lookup_held_resolutions(id).unwrap(),
            [(keep, generation)]
        );
    }
}

#[test]
fn held_resolution_abandon_and_reconciliation_preserve_independent_history() {
    for abandon_first in [true, false] {
        let (mut f, _) = deliberate_repeat_fixture();
        let id = &f.admission.invocation.id;
        let abandon = held_resolution(&f.store, id);
        let reconcile = f.request(&f.store);
        let source = f.scratch.path().join("source");
        let mut peer = SqliteTaskStore::open(&source).unwrap();
        let mut history = vec![];
        let accepted = f
            .store
            .reconcile_consumption(&reconcile, |_| {
                if abandon_first {
                    // Commit after reconciliation's read validation, before its
                    // write transaction rechecks the original hold.
                    let generation = peer.record_held_resolution(&abandon).unwrap();
                    history.push((abandon.clone(), generation));
                }
                true
            })
            .unwrap();
        if abandon_first {
            assert_eq!(peer.record_held_resolution(&abandon).unwrap(), history[0].1);
        } else {
            assert!(matches!(
                peer.record_held_resolution(&abandon),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
        }
        assert_eq!(peer.lookup_held_resolutions(id).unwrap(), history);
        assert_eq!(peer.inspect_hold(id).unwrap(), None);
        assert_eq!(
            peer.lookup(reconcile.commit.as_str()).unwrap(),
            Some(accepted.receipt)
        );
        assert_eq!(
            peer.consumed_input(f.confirmation.scope(), &f.ids[0])
                .unwrap()
                .as_deref(),
            Some(reconcile.commit.as_str())
        );

        f.store.deactivate().unwrap();
        let restored =
            SqliteTaskStore::restore_inactive(&source, &f.scratch.path().join("reconciled"))
                .unwrap();
        assert_eq!(restored.lookup_held_resolutions(id).unwrap(), history);
        assert_eq!(restored.inspect_hold(id).unwrap(), None);
    }
}

#[test]
fn deliberate_repeat_reservation_rolls_back_and_only_one_claim_wins() {
    let (mut f, repeat) = deliberate_repeat_fixture();
    let original = &repeat.original.summary;
    let replacement = f.repeat_invocation(&repeat.replacement.run);
    let (admission, intent) = f.submit_repeat(&replacement, true);
    assert!(f.store.record_deliberate_repeat(&repeat).unwrap());
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let selection = selection_request(&f.ids, &f.policy, &readers);
    let plan = f.store.plan_capture_inputs(&selection).unwrap();
    let other_intent = ProtectedConsumptionIntent::for_selection(&plan, "other-load").unwrap();

    // The passive record must not open either unprotected reservation path.
    assert!(
        f.store
            .claim(&repeat.replacement, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        f.store
            .reserve_gated_consumption(&repeat.replacement, &f.worker, 60_000, &admission, &intent)
            .unwrap()
            .is_none()
    );
    let mut changed = repeat.clone();
    changed.reason = key("other-reason");
    let subset = WriteSet::new(key(WS), &f.writes.scopes()[..1]).unwrap();
    assert!(
        f.store
            .reserve_deliberate_repeat_exact(&changed, &f.worker, 60_000, &intent, &f.writes)
            .is_err()
    );
    for (intent, writes) in [(&intent, &subset), (&other_intent, &f.writes)] {
        assert!(
            f.store
                .reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, intent, writes)
                .is_err()
        );
    }

    let source = f.scratch.path().join("source");
    let reader = SqliteTaskStore::open_read_only(&source).unwrap();
    f.store.conn.execute_batch("CREATE TEMP TRIGGER fail_repeat_transfer AFTER UPDATE OF released ON write_reservation BEGIN SELECT RAISE(ABORT, 'repeat transfer fixture'); END;").unwrap();
    assert!(matches!(
        f.store
            .reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, &intent, &f.writes),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(repeat_use_count(&reader), 0);
    assert_eq!(
        reader.inspect_hold(&original.invocation).unwrap().as_ref(),
        Some(&repeat.original)
    );
    assert_eq!(
        reader
            .lookup_deliberate_repeat(&original.invocation)
            .unwrap()
            .as_ref(),
        Some(&repeat)
    );
    f.store
        .conn
        .execute_batch("DROP TRIGGER fail_repeat_transfer")
        .unwrap();

    let barrier = std::sync::Barrier::new(2);
    let mut peer = SqliteTaskStore::open(&source).unwrap();
    let fence = std::thread::scope(|scope| {
        let (barrier, repeat, worker, intent, writes) =
            (&barrier, &repeat, &f.worker, &intent, &f.writes);
        let rival = scope.spawn(move || {
            barrier.wait();
            peer.reserve_deliberate_repeat_exact(repeat, worker, 60_000, intent, writes)
                .unwrap()
        });
        barrier.wait();
        let ours = f
            .store
            .reserve_deliberate_repeat_exact(repeat, worker, 60_000, intent, writes)
            .unwrap();
        match (ours, rival.join().unwrap()) {
            (Some(fence), None) | (None, Some(fence)) => fence,
            other => panic!("expected exactly one reservation, received {other:?}"),
        }
    });
    assert_eq!(fence.invocation, repeat.replacement);
    assert_eq!(fence.epoch, 1);
    assert_ne!(fence.attempt, original.attempt);
    assert_eq!(repeat_use_count(&reader), 1);
    assert_eq!(reader.inspect_hold(&original.invocation).unwrap(), None);
    assert_eq!(
        reader.lookup_hold_release(&original.invocation).unwrap(),
        None
    );

    let scoped = invocation("overlapping-writer", blob_digest(b"scoped"));
    f.store.submit_scoped(&scoped, &f.writes).unwrap();
    assert!(
        f.store
            .claim(&scoped.id, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );

    let completion = Completion {
        commit: "repeat-result".into(),
        fence: fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: f.confirmation.outcome_digest(),
    };
    let evidence = DestinationEvidence {
        scope: f.confirmation.scope(),
        operation: "load",
        selection_digest: plan.digest(),
        receipt_digest: &blob_digest(b"durable destination no-op"),
        applied: &f.ids,
        changed_rows: 0,
    };
    assert!(
        f.store
            .complete_consumption(&completion, &selection, &evidence, |_| Ok(()))
            .is_err()
    );
    assert_eq!(reader.lookup(&completion.commit).unwrap(), None);
    assert!(f.store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!f.store.authorize_gated_dispatch(&fence).unwrap());
    f.store
        .complete_consumption(&completion, &selection, &evidence, |_| Ok(()))
        .unwrap();
    assert_eq!(
        reader
            .consumed_input(f.confirmation.scope(), &f.ids[0])
            .unwrap()
            .as_deref(),
        Some(completion.commit.as_str())
    );
    assert!(
        f.store
            .reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, &intent, &f.writes)
            .unwrap()
            .is_none()
    );
}

#[test]
fn deliberate_repeat_is_passive_and_preserves_exclusion() {
    let (mut f, request) = deliberate_repeat_fixture();
    let id = &request.original.summary.invocation;
    let held = f.store.inspect_held_consumption(id).unwrap().unwrap();
    let replacement = f.repeat_invocation(&request.replacement.run);
    let (admission, intent) = f.submit_repeat(&replacement, true);
    assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
    assert!(f.store.record_deliberate_repeat(&request).unwrap());
    assert_eq!(
        f.store.lookup_deliberate_repeat(id).unwrap().as_ref(),
        Some(&request)
    );
    assert!(!f.store.record_deliberate_repeat(&request).unwrap());
    assert_eq!(f.store.inspect_held_consumption(id).unwrap(), Some(held));
    assert_eq!(f.store.lookup_hold_release(id).unwrap(), None);
    assert_eq!(f.store.lookup_non_start_eligibility(id).unwrap(), None);
    assert_eq!(f.store.lookup_consumption_reconciliation(id).unwrap(), None);
    assert_eq!(f.store.pending_outcomes(10).unwrap(), ["captured"]);
    assert_eq!(
        f.store
            .consumed_input(f.confirmation.scope(), &f.ids[0])
            .unwrap(),
        None
    );
    assert!(
        f.store
            .claim(&replacement.id, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        f.store
            .reserve_gated_consumption(&replacement.id, &f.worker, 60_000, &admission, &intent)
            .unwrap()
            .is_none()
    );
    let scoped = invocation("other-writer", blob_digest(b"scoped"));
    f.store.submit_scoped(&scoped, &f.writes).unwrap();
    assert!(
        f.store
            .claim(&scoped.id, &f.worker, 60_000)
            .unwrap()
            .is_none()
    );
}

#[test]
fn deliberate_repeat_concurrent_exact_recording_and_conflicting_replays() {
    let (mut f, request) = deliberate_repeat_fixture();
    let barrier = std::sync::Barrier::new(2);
    let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
    std::thread::scope(|scope| {
        let (request, barrier) = (&request, &barrier);
        let rival = scope.spawn(move || {
            barrier.wait();
            peer.record_deliberate_repeat(request).unwrap()
        });
        barrier.wait();
        assert_ne!(
            f.store.record_deliberate_repeat(request).unwrap(),
            rival.join().unwrap()
        );
    });

    let competing = f.repeat_invocation("competing-replacement");
    f.submit_repeat(&competing, true);
    for changed in [
        DeliberateRepeatRequest {
            actor: key("different-actor"),
            ..request.clone()
        },
        DeliberateRepeatRequest {
            reason: key("different-reason"),
            ..request.clone()
        },
        DeliberateRepeatRequest {
            replacement: competing.id,
            ..request.clone()
        },
    ] {
        assert!(matches!(
            f.store.record_deliberate_repeat(&changed),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(
        f.store
            .lookup_deliberate_repeat(&request.original.summary.invocation)
            .unwrap(),
        Some(request)
    );
}

#[test]
fn deliberate_repeat_rechecks_hold_pins_route_lifecycle_and_keys() {
    let (mut f, request) = deliberate_repeat_fixture();
    let id = &request.original.summary.invocation;
    let mut stale = request.clone();
    stale.original.summary.generation += 1;
    assert!(f.store.record_deliberate_repeat(&stale).is_err());
    stale.original = request.original.clone();
    stale.original.writes = WriteSet::new(key(WS), &f.writes.scopes()[..1]).unwrap();
    assert!(f.store.record_deliberate_repeat(&stale).is_err());

    let mut altered_definition = f.repeat_invocation("altered-definition");
    altered_definition.definition = blob_digest(b"not the original definition");
    f.submit_repeat(&altered_definition, true);
    let ungated = f.repeat_invocation("ungated-replacement");
    f.submit_repeat(&ungated, false);
    let cancelled = f.repeat_invocation("cancelled-replacement");
    f.submit_repeat(&cancelled, true);
    f.store.cancel(&cancelled.id).unwrap();
    for replacement in [altered_definition.id, ungated.id, cancelled.id] {
        assert!(
            f.store
                .record_deliberate_repeat(&DeliberateRepeatRequest {
                    replacement,
                    ..request.clone()
                })
                .is_err()
        );
        assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
    }

    // An incomplete retained binding must fail even when both submitted
    // invocations still have the exact same pins and the hold is untouched.
    let attempt = &request.original.summary.attempt;
    let removed: String = f
        .store
        .conn
        .query_row(
            "DELETE FROM protected_key WHERE kind = 'application' AND attempt = ?1 RETURNING key",
            [attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert!(f.store.record_deliberate_repeat(&request).is_err());
    assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
    f.store
        .conn
        .execute(
            "INSERT INTO protected_key VALUES ('application', ?1, ?2)",
            params![removed, attempt],
        )
        .unwrap();
    assert!(f.store.record_deliberate_repeat(&request).unwrap());
    assert_eq!(f.store.inspect_hold(id).unwrap(), Some(request.original));
}

#[test]
fn deliberate_repeat_requires_retained_dispatch_authorization() {
    let mut f = fixture_route(true);
    f.store.cancel(&f.admission.invocation.id).unwrap();
    let replacement = f.repeat_invocation("unstarted-replacement");
    f.submit_repeat(&replacement, true);
    let request = f.repeat_request(replacement.id);
    let id = &request.original.summary.invocation;
    assert!(f.store.record_deliberate_repeat(&request).is_err());
    assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
    f.store
        .seal_dispatch_without_authorization(&flow_model::native_dispatch_gate::SealDispatchGate {
            authority: request.authority.clone(),
            hold: request.original.clone(),
            actor: key("operator"),
            reason: key("unstarted"),
        })
        .unwrap();
    assert!(f.store.record_deliberate_repeat(&request).is_err());
    assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
}

#[test]
fn deliberate_repeat_retains_the_accepted_failure() {
    let mut f = fixture_route(true);
    assert!(
        f.store
            .authorize_gated_dispatch(&f.admission.fence)
            .unwrap()
    );
    let failed = Completion {
        commit: "failed-after-authorization".into(),
        fence: f.admission.fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"known failed after possible dispatch"),
    };
    f.store.complete(&failed).unwrap();
    let replacement = f.repeat_invocation("failure-replacement");
    let (_, intent) = f.submit_repeat(&replacement, true);
    let request = f.repeat_request(replacement.id);
    let id = &request.original.summary.invocation;
    assert_eq!(
        request.original.summary.reason,
        HoldReason::AcceptedFailure {
            commit: failed.commit.clone()
        }
    );
    assert!(f.store.record_deliberate_repeat(&request).unwrap());
    assert_eq!(
        f.store.lookup_deliberate_repeat(id).unwrap().as_ref(),
        Some(&request)
    );
    assert_eq!(
        f.store.inspect_hold(id).unwrap().as_ref(),
        Some(&request.original)
    );
    let receipt = f.store.lookup(&failed.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, failed);
    let fence = f
        .store
        .reserve_deliberate_repeat_exact(&request, &f.worker, 60_000, &intent, &f.writes)
        .unwrap()
        .unwrap();
    assert_eq!(fence.invocation, request.replacement);
    assert_eq!(f.store.inspect_hold(id).unwrap(), None);
    assert_eq!(f.store.lookup(&failed.commit).unwrap(), Some(receipt));
    assert_eq!(f.store.lookup_consumption_reconciliation(id).unwrap(), None);
    assert_eq!(f.store.lookup_hold_release(id).unwrap(), None);

    assert!(f.store.authorize_gated_dispatch(&fence).unwrap());
    let repeat_failure = Completion {
        commit: "replacement-failed".into(),
        fence,
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"replacement failed"),
    };
    f.store.complete(&repeat_failure).unwrap();
    assert!(
        f.store
            .reserve_deliberate_repeat_exact(&request, &f.worker, 60_000, &intent, &f.writes)
            .unwrap()
            .is_none()
    );
    let next = f.repeat_invocation("second-repeat");
    f.submit_repeat(&next, true);
    let chain = DeliberateRepeatRequest {
        original: f.store.inspect_hold(&request.replacement).unwrap().unwrap(),
        replacement: next.id,
        ..request.clone()
    };
    assert!(f.store.record_deliberate_repeat(&chain).is_err());
    assert_eq!(
        f.store
            .lookup_deliberate_repeat(&request.replacement)
            .unwrap(),
        None
    );
}

#[test]
fn deliberate_repeat_reservation_and_reconciliation_are_mutually_exclusive() {
    for repeat_wins in [false, true] {
        let (mut f, repeat) = deliberate_repeat_fixture();
        let id = &repeat.original.summary.invocation;
        let replacement = f.repeat_invocation(&repeat.replacement.run);
        let (_, intent) = f.submit_repeat(&replacement, true);
        assert!(f.store.record_deliberate_repeat(&repeat).unwrap());
        let reconcile = f.request(&f.store);
        let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
        let mut verified = false;
        let result = f.store.reconcile_consumption(&reconcile, |_| {
            verified = true;
            // Run a competing writer between the read-snapshot validation and
            // the reconciliation write transaction, without timing assumptions.
            if repeat_wins {
                assert!(
                    peer.reserve_deliberate_repeat_exact(
                        &repeat, &f.worker, 60_000, &intent, &f.writes
                    )
                    .unwrap()
                    .is_some()
                );
            }
            true
        });
        assert!(verified);
        if repeat_wins {
            assert!(matches!(result, Err(CommandError::Rejected(_))));
            assert_eq!(repeat_use_count(&peer), 1);
            assert_eq!(peer.lookup(reconcile.commit.as_str()).unwrap(), None);
            assert_eq!(peer.lookup_consumption_reconciliation(id).unwrap(), None);
            assert_eq!(
                peer.consumed_input(f.confirmation.scope(), &f.ids[0])
                    .unwrap(),
                None
            );
        } else {
            let accepted = result.unwrap();
            assert!(matches!(
                peer.reserve_deliberate_repeat_exact(
                    &repeat, &f.worker, 60_000, &intent, &f.writes
                ),
                Ok(None) | Err(CommandError::Rejected(_))
            ));
            assert_eq!(repeat_use_count(&peer), 0);
            assert_eq!(
                peer.lookup(reconcile.commit.as_str()).unwrap(),
                Some(accepted.receipt)
            );
        }
        assert_eq!(peer.inspect_hold(id).unwrap(), None);
        assert_eq!(
            peer.lookup_deliberate_repeat(id).unwrap().as_ref(),
            Some(&repeat)
        );
    }
}

#[test]
fn deliberate_repeat_use_restores_with_original_keys_and_cannot_be_chained() {
    let (mut f, repeat) = deliberate_repeat_fixture();
    let original = &repeat.original.summary;
    let replacement = f.repeat_invocation(&repeat.replacement.run);
    let (_, intent) = f.submit_repeat(&replacement, true);
    let keys = |store: &SqliteTaskStore, attempt: &str| {
        store
            .conn
            .prepare("SELECT kind, key FROM protected_key WHERE attempt = ?1 ORDER BY kind, key")
            .unwrap()
            .query_map([attempt], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let original_keys = keys(&f.store, &original.attempt);
    assert!(!original_keys.is_empty());
    assert!(f.store.record_deliberate_repeat(&repeat).unwrap());
    let fence = f
        .store
        .reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, &intent, &f.writes)
        .unwrap()
        .unwrap();
    f.store.cancel(&repeat.replacement).unwrap();
    let held = f.store.inspect_hold(&repeat.replacement).unwrap().unwrap();
    assert_eq!(held.summary.attempt, fence.attempt);
    assert!(held.summary.generation > original.generation);
    assert_eq!(held.writes, repeat.original.writes);
    assert_eq!(keys(&f.store, &original.attempt), original_keys);
    assert!(keys(&f.store, &fence.attempt).is_empty());
    assert!(
        f.store
            .reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, &intent, &f.writes)
            .unwrap()
            .is_none()
    );

    // Even proving this replacement never started does not permit chaining
    // through the separate non-start reservation route.
    assert!(
        f.store
            .seal_dispatch_without_authorization(
                &flow_model::native_dispatch_gate::SealDispatchGate {
                    authority: repeat.authority.clone(),
                    hold: held.clone(),
                    actor: key("operator"),
                    reason: key("replacement-never-started"),
                }
            )
            .unwrap()
    );
    let next = f.repeat_invocation("non-start-chain");
    f.submit_repeat(&next, true);
    assert!(
        f.store
            .record_non_start_eligibility(
                &flow_model::native_non_start::NonStartEligibilityRequest {
                    authority: repeat.authority.clone(),
                    original: repeat.replacement.clone(),
                    attempt: key(&fence.attempt),
                    hold_generation: held.summary.generation,
                    replacement: next.id,
                    actor: key("operator"),
                    reason: key("chained-replacement"),
                }
            )
            .is_err()
    );

    f.store.deactivate().unwrap();
    let source = f.scratch.path().join("source");
    let dest = f.scratch.path().join("repeat-use-restored");
    let mut restored = SqliteTaskStore::restore_inactive(&source, &dest).unwrap();
    assert_eq!(
        restored
            .lookup_deliberate_repeat(&original.invocation)
            .unwrap()
            .as_ref(),
        Some(&repeat)
    );
    assert_eq!(restored.inspect_hold(&original.invocation).unwrap(), None);
    assert_eq!(
        restored.inspect_hold(&repeat.replacement).unwrap(),
        Some(held)
    );
    assert_eq!(keys(&restored, &original.attempt), original_keys);
    assert_eq!(repeat_use_count(&restored), 1);
    assert!(matches!(
        restored.reserve_deliberate_repeat_exact(&repeat, &f.worker, 60_000, &intent, &f.writes),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_ne!(restored.activate_restored().unwrap(), repeat.authority);
    let mut active = SqliteTaskStore::open(&dest).unwrap();
    let worker = active.register_worker("restored-worker").unwrap();
    assert!(matches!(
        active.reserve_deliberate_repeat_exact(&repeat, &worker, 60_000, &intent, &f.writes),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(repeat_use_count(&active), 1);

    f.store
        .conn
        .execute("DELETE FROM deliberate_repeat_use", [])
        .unwrap();
    let corrupt = f.scratch.path().join("missing-repeat-use");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &corrupt),
        Err(CommandError::Format)
    ));
    assert!(!corrupt.exists());
}

#[test]
fn deliberate_repeat_and_reconciliation_arbitrate_after_verification() {
    let (mut f, repeat) = deliberate_repeat_fixture();
    let id = &repeat.original.summary.invocation;
    let reconcile = f.request(&f.store);
    let mut peer = SqliteTaskStore::open(&f.scratch.path().join("source")).unwrap();
    // Commit the audit between reconciliation's read and write phases. It
    // records intent to repeat but does not prevent accepting the original.
    let accepted = f
        .store
        .reconcile_consumption(&reconcile, |_| {
            assert!(peer.record_deliberate_repeat(&repeat).unwrap());
            true
        })
        .unwrap();
    assert_eq!(f.store.inspect_hold(id).unwrap(), None);
    assert_eq!(
        f.store.lookup("reconciled").unwrap(),
        Some(accepted.receipt)
    );
    assert_eq!(
        f.store
            .consumed_input(f.confirmation.scope(), &f.ids[0])
            .unwrap()
            .as_deref(),
        Some("reconciled")
    );
    assert_eq!(
        f.store.lookup_deliberate_repeat(id).unwrap(),
        Some(repeat.clone())
    );
    assert!(!f.store.record_deliberate_repeat(&repeat).unwrap());
    f.store.deactivate().unwrap();
    let restored = SqliteTaskStore::restore_inactive(
        &f.scratch.path().join("source"),
        &f.scratch.path().join("reconciled-restore"),
    )
    .unwrap();
    assert_eq!(
        restored.lookup_deliberate_repeat(id).unwrap(),
        Some(repeat.clone())
    );
    assert_eq!(restored.inspect_hold(id).unwrap(), None);

    let (mut f, repeat) = deliberate_repeat_fixture();
    let id = &repeat.original.summary.invocation;
    let reconcile = f.request(&f.store);
    let accepted = f.store.reconcile_consumption(&reconcile, |_| true).unwrap();
    assert!(matches!(
        f.store.record_deliberate_repeat(&repeat),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(f.store.lookup_deliberate_repeat(id).unwrap(), None);
    assert_eq!(
        f.store
            .reconcile_consumption(&reconcile, |_| panic!("exact replay"))
            .unwrap(),
        accepted
    );
}

#[test]
fn deliberate_repeat_insert_rolls_back_and_restores_as_history_only() {
    let (mut f, request) = deliberate_repeat_fixture();
    let id = &request.original.summary.invocation;
    let source = f.scratch.path().join("source");
    let peer = SqliteTaskStore::open_read_only(&source).unwrap();
    let held = peer.inspect_held_consumption(id).unwrap();
    f.store.conn.execute_batch("CREATE TEMP TRIGGER fail_repeat AFTER INSERT ON deliberate_repeat BEGIN SELECT RAISE(ABORT, 'repeat fixture'); END;").unwrap();
    assert!(matches!(
        f.store.record_deliberate_repeat(&request),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(peer.lookup_deliberate_repeat(id).unwrap(), None);
    assert_eq!(peer.inspect_held_consumption(id).unwrap(), held);
    f.store
        .conn
        .execute_batch("DROP TRIGGER fail_repeat")
        .unwrap();
    assert!(f.store.record_deliberate_repeat(&request).unwrap());
    assert_eq!(
        peer.lookup_deliberate_repeat(id).unwrap().as_ref(),
        Some(&request)
    );
    f.store.deactivate().unwrap();
    assert!(matches!(
        f.store.record_deliberate_repeat(&request),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let dest = f.scratch.path().join("restored");
    let mut restored = SqliteTaskStore::restore_inactive(&source, &dest).unwrap();
    assert_eq!(
        restored.lookup_deliberate_repeat(id).unwrap().as_ref(),
        Some(&request)
    );
    assert_eq!(restored.inspect_held_consumption(id).unwrap(), held);
    assert!(restored.record_deliberate_repeat(&request).is_err());
    assert_ne!(restored.activate_restored().unwrap(), request.authority);
    let mut active = SqliteTaskStore::open(&dest).unwrap();
    assert!(matches!(
        active.record_deliberate_repeat(&request),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut reassigned = request.clone();
    reassigned.authority = active.deployment().clone();
    assert!(active.record_deliberate_repeat(&reassigned).is_err());
    assert_eq!(
        active.lookup_deliberate_repeat(id).unwrap().as_ref(),
        Some(&request)
    );
    assert_eq!(active.inspect_held_consumption(id).unwrap(), held);

    f.store
        .conn
        .execute(
            "UPDATE deliberate_repeat SET reason = 'changed-after-recording'",
            [],
        )
        .unwrap();
    assert!(matches!(
        peer.lookup_deliberate_repeat(id),
        Err(CommandError::Format)
    ));
    let corrupt = f.scratch.path().join("corrupt");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &corrupt),
        Err(CommandError::Format)
    ));
    assert!(!corrupt.exists());
}

fn assess(request: &ReconcileConsumption) -> StoppedAndAssessed {
    StoppedAndAssessed {
        deployment: request.authority.clone(),
        hold: request.held.hold.clone(),
        actor: request.actor.clone(),
        reason: key("assessed-stop"),
        evidence: blob_digest(b"assessment"),
    }
}

#[test]
fn restored_cancel_hold_accepts_once_with_original_fence_and_no_repeat() {
    let mut f = fixture();
    let id = &f.admission.invocation.id;
    let inactive = f.scratch.path().join("inactive");
    f.store.deactivate().unwrap();
    let mut old =
        SqliteTaskStore::restore_inactive(&f.scratch.path().join("source"), &inactive).unwrap();
    let deployment = old.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&inactive).unwrap();
    live.cancel(id).unwrap();
    let request = f.request(&live);
    assert_eq!(
        request.held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(request.authority, deployment);
    assert_ne!(request.authority, f.admission.fence.deployment);
    std::fs::remove_file(&f.artifact).unwrap();

    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let selection = selection_request(&f.ids, &f.policy, &readers);
    let pending = live.plan_protected_inputs(&selection).unwrap();
    let evidence = DestinationEvidence {
        scope: pending.scope(),
        operation: "load",
        selection_digest: pending.digest(),
        receipt_digest: &blob_digest(b"durable destination no-op"),
        applied: &f.ids,
        changed_rows: 0,
    };
    let proposed = Completion {
        fence: f.admission.fence.clone(),
        commit: "reconciled".into(),
        outcome: f.confirmation.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    assert!(matches!(
        live.confirm_consumption(&proposed, &selection, &evidence, |_| Ok(())),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let mut peer = SqliteTaskStore::open(&inactive).unwrap();
    let worker = peer.register_worker("later-worker").unwrap();
    let scoped = invocation("other-writer", blob_digest(b"scoped"));
    let writes = &request.held.hold.writes;
    peer.submit_scoped(&scoped, writes).unwrap();
    assert!(peer.claim(&scoped.id, &worker, 60_000).unwrap().is_none());
    let before: i64 = peer
        .conn
        .query_row("SELECT highwater FROM write_generation", [], |r| r.get(0))
        .unwrap();
    let mut wrong = request.clone();
    wrong.held.hold.writes = WriteSet::new(key(WS), &writes.scopes()[..1]).unwrap();
    assert!(matches!(
        live.reconcile_consumption(&wrong, |_| panic!("stale scope set")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        live.reconcile_consumption(&request, |_| false),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    live.conn.execute_batch("CREATE TEMP TRIGGER fail_audit AFTER INSERT ON consumption_reconciliation BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(matches!(
        live.reconcile_consumption(&request, |_| true),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(
        peer.inspect_held_consumption(id).unwrap(),
        Some(request.held.clone())
    );
    assert!(peer.lookup("reconciled").unwrap().is_none());
    assert!(
        peer.lookup_consumption_reconciliation(id)
            .unwrap()
            .is_none()
    );
    assert_eq!(peer.pending_outcomes(10).unwrap(), ["captured"]);
    let capture = peer
        .lookup("captured")
        .unwrap()
        .unwrap()
        .completion
        .fence
        .invocation;
    assert!(
        peer.lookup_consumption_reconciliation(&capture)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        peer.consumed_input(f.confirmation.scope(), &f.ids[0])
            .unwrap(),
        None
    );
    live.conn.execute_batch("DROP TRIGGER fail_audit").unwrap();

    let accepted = live
        .reconcile_consumption(&request, |_| {
            // This peer write succeeds only if no native write transaction spans verification.
            assert!(peer.acknowledge_outcome("captured").unwrap());
            true
        })
        .unwrap();
    assert_eq!(accepted.resolution_generation, before + 1);
    assert_eq!(accepted.receipt.completion, proposed);
    let record = ConsumptionReconciliationRecord::from_retained(request.clone(), accepted.clone());
    assert_eq!(
        peer.lookup_consumption_reconciliation(id).unwrap().as_ref(),
        Some(&record)
    );
    assert_eq!(
        peer.lookup("reconciled").unwrap(),
        Some(accepted.receipt.clone())
    );
    assert_eq!(peer.pending_outcomes(10).unwrap(), ["reconciled"]);
    assert_eq!(
        peer.consumed_input(f.confirmation.scope(), &f.ids[0])
            .unwrap()
            .as_deref(),
        Some("reconciled")
    );
    assert!(peer.inspect_hold(id).unwrap().is_none());
    assert!(peer.lookup_hold_release(id).unwrap().is_none());
    assert!(matches!(
        peer.release_stopped_and_assessed(&assess(&request), |_| panic!("already reconciled")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        peer.reconcile_consumption(&request, |_| panic!("exact replay"))
            .unwrap(),
        accepted
    );
    let mut changed = request.clone();
    changed.actor = key("another-actor");
    assert!(matches!(
        peer.reconcile_consumption(&changed, |_| panic!("conflicting replay")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        peer.confirm_consumption(&proposed, &selection, &evidence, |_| panic!(
            "worker replay"
        )),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(peer.claim(&scoped.id, &worker, 60_000).unwrap().is_some());
    let replaced = CaptureSelectionRequest {
        target_incarnation: "replacement",
        ..selection
    };
    let plan = peer.plan_protected_inputs(&replaced).unwrap();
    let repeat = ProtectedConsumptionIntent::for_selection(&plan, "another-operation").unwrap();
    let mut repeat_task = invocation("repeat", repeat.contract_digest());
    repeat_task.inputs = plan.digest().into();
    let other_writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("unrelated"))]).unwrap();
    let repeat_admission = peer
        .submit_protected_consumption(&repeat_task, &replaced, "another-operation", &other_writes)
        .unwrap();
    assert!(
        peer.claim_consumption(&repeat_task.id, &worker, 60_000, &repeat_admission, &repeat)
            .unwrap()
            .is_none()
    );

    live.deactivate().unwrap();
    assert!(matches!(
        peer.reconcile_consumption(&request, |_| panic!("inactive replay")),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let second = f.scratch.path().join("next-restore");
    let mut restored = SqliteTaskStore::restore_inactive(&inactive, &second).unwrap();
    let observer = SqliteTaskStore::open_read_only(&second).unwrap();
    assert_eq!(
        observer
            .lookup_consumption_reconciliation(id)
            .unwrap()
            .as_ref(),
        Some(&record)
    );
    restored.activate_restored().unwrap();
    assert!(matches!(
        observer.lookup_consumption_reconciliation(id),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut next = SqliteTaskStore::open(&second).unwrap();
    assert_eq!(
        next.lookup_consumption_reconciliation(id).unwrap(),
        Some(record)
    );
    assert_eq!(next.lookup("reconciled").unwrap(), Some(accepted.receipt));
    assert!(matches!(
        next.reconcile_consumption(&request, |_| panic!("stale authority")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut reassigned = request;
    reassigned.authority = next.deployment().clone();
    assert!(matches!(
        next.reconcile_consumption(&reassigned, |_| panic!("not exact replay")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Recompute the integrity digest with the old operator incarnation to
    // exercise the authority generation window rather than just digest mismatch.
    reassigned.authority = f.admission.fence.deployment.clone();
    next.conn
        .execute(
            "UPDATE consumption_reconciliation SET authority = ?1, audit_digest = ?2",
            params![
                reassigned.authority.incarnation,
                reassigned.audit_digest(accepted.resolution_generation)
            ],
        )
        .unwrap();
    next.deactivate().unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&second, &f.scratch.path().join("wrong-floor")),
        Err(CommandError::Format)
    ));
}

#[test]
fn assessed_release_wins_while_verification_is_outside_sql() {
    let mut f = fixture();
    let id = &f.admission.invocation.id;
    f.store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&f.admission.fence.attempt],
        )
        .unwrap();
    assert_eq!(f.store.recover_expired(id).unwrap(), Recovery::Held);
    let request = f.request(&f.store);
    let path = f.scratch.path().join("source");
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let assessment = assess(&request);
    assert!(matches!(
        f.store.reconcile_consumption(&request, |_| {
            peer.release_stopped_and_assessed(&assessment, |_| true)
                .unwrap();
            true
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        f.store
            .reconcile_consumption(&request, |_| panic!("released hold")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(peer.lookup("reconciled").unwrap().is_none());
    assert!(peer.lookup_hold_release(id).unwrap().is_some());
    assert!(
        peer.lookup_consumption_reconciliation(id)
            .unwrap()
            .is_none()
    );
}

#[test]
fn concurrent_exact_replay_and_restore_rejects_corrupt_audit() {
    let mut f = fixture();
    f.store.cancel(&f.admission.invocation.id).unwrap();
    let request = f.request(&f.store);
    let source = f.scratch.path().join("source");
    let mut peer = SqliteTaskStore::open(&source).unwrap();
    let mut concurrent = None;
    let result = f
        .store
        .reconcile_consumption(&request, |same| {
            concurrent = Some(peer.reconcile_consumption(same, |_| true).unwrap());
            false
        })
        .unwrap();
    assert_eq!(concurrent, Some(result.clone()));
    f.store.deactivate().unwrap();

    let rejects = |name| {
        let dest = f.scratch.path().join(name);
        assert!(
            matches!(
                SqliteTaskStore::restore_inactive(&source, &dest),
                Err(CommandError::Format)
            ),
            "{name}"
        );
        assert!(!dest.exists());
    };
    f.store
        .conn
        .execute(
            "UPDATE consumption_reconciliation SET audit_digest = ?1",
            [blob_digest(b"wrong")],
        )
        .unwrap();
    rejects("wrong-digest");
    let id = &f.admission.invocation.id;
    assert!(matches!(
        peer.lookup_consumption_reconciliation(id),
        Err(CommandError::Format)
    ));
    f.store
        .conn
        .execute(
            "UPDATE consumption_reconciliation SET audit_digest = ?1",
            [request.audit_digest(result.resolution_generation)],
        )
        .unwrap();

    f.store
        .conn
        .execute(
            "UPDATE consumption_reconciliation SET commit_id = 'captured'",
            [],
        )
        .unwrap();
    rejects("wrong-accepted-ref");
    f.store
        .conn
        .execute(
            "UPDATE consumption_reconciliation SET commit_id = 'reconciled'",
            [],
        )
        .unwrap();

    f.store
        .conn
        .execute("UPDATE write_generation SET highwater = highwater - 1", [])
        .unwrap();
    rejects("missing-generation");
    f.store
        .conn
        .execute("UPDATE write_generation SET highwater = highwater + 2", [])
        .unwrap();
    f.store
        .conn
        .execute(
            "INSERT INTO hold_release VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                request.held.hold.summary.generation,
                result.resolution_generation + 1,
                request.authority.incarnation,
                request.actor.as_str(),
                request.reason.as_str(),
                blob_digest(b"assessment"),
                blob_digest(b"unused"),
            ],
        )
        .unwrap();
    rejects("double-resolution");
    f.store
        .conn
        .execute("DELETE FROM consumption_reconciliation", [])
        .unwrap();
    assert!(matches!(
        peer.lookup_consumption_reconciliation(id),
        Err(CommandError::Format)
    ));
}

#[test]
fn accepted_failure_cannot_be_reconciled() {
    let mut f = fixture();
    let id = &f.admission.invocation.id;
    f.store
        .complete(&Completion {
            commit: "failed".into(),
            fence: f.admission.fence.clone(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failure"),
        })
        .unwrap();
    let hold = f.store.inspect_hold(id).unwrap().unwrap();
    assert!(f.store.inspect_held_consumption(id).unwrap().is_none());
    let readers = [(f.schema.clone(), blob_digest(b"reader"))].into();
    let selection = f
        .store
        .plan_protected_inputs(&selection_request(&f.ids, &f.policy, &readers))
        .unwrap();
    let mut request = ReconcileConsumption {
        authority: f.store.deployment().clone(),
        held: HeldConsumption {
            hold,
            intent: ProtectedConsumptionIntent::for_selection(&selection, "load").unwrap(),
        },
        actor: key("operator"),
        reason: key("destination-confirmed"),
        commit: key("reconciled"),
        confirmation: f.confirmation,
    };
    assert!(matches!(
        f.store
            .reconcile_consumption(&request, |_| panic!("accepted failure")),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    request.held.hold.summary.reason = HoldReason::PriorDispatchUnresolved;
    assert!(matches!(
        f.store
            .reconcile_consumption(&request, |_| panic!("not a held attempt")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        f.store.lookup("failed").unwrap().unwrap().completion.status,
        OutcomeStatus::Failed
    );
}
