use super::*;
use crate::native_task::{CatalogExactCheckSelection, LocalTextCheck, PreviewTextCheckState};
use crate::schedule_wake::{DailyWakeStore, PreparedWake};
use flow_core::schedule::DailyCivilSpec;
use flow_model::{
    check::{CONTRACT_KIND, CheckContract, Predicate, Verdict},
    native_consumption::ConsumptionScope,
    native_selection::CaptureSelectionRequest,
    native_task::{Fence, Recovery},
    protected_admission::StableKey,
    result_bundle::{NativeMaterialization, ProposedCheck},
};
use serde_json::json;
use std::os::unix::fs::PermissionsExt;
use std::{collections::BTreeMap, num::NonZeroU64};

fn schedule<'a>(
    trigger: &'a str,
    day: i64,
    calendar: &'a PinnedCalendar,
    cut: &CatalogTaskCut,
) -> DailyCivilSchedule<'a> {
    DailyCivilSchedule::new(
        trigger,
        DailyCivilSpec {
            first_day: day,
            last_day: day,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        calendar,
        cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn wake(
    store: &mut SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    observed_utc: i64,
) -> (PreparedWake, OccurrenceCommand) {
    let original_cursor = TriggerCursor::default();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&original_cursor, observed_utc, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected due tick")
    };
    let wake = prepare_wake(
        store.deployment(),
        schedule,
        WakeInput {
            original_cursor: &original_cursor,
            observed_utc,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake.wake(store, schedule, 0, 1, &mut |_| Ok(())).unwrap()
    else {
        panic!("expected one occurrence")
    };
    (wake, command)
}

#[test]
fn stock_capture_cancel_validates_exact_history_and_rolls_back_refusal() {
    let scratch = Scratch::new("typed-cancel-proof");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("store"), NS).unwrap();
    let authority = store.deployment().clone();
    let capture = capture(SAMPLE);
    let bundle = bundle(ROWS);
    let batch = BatchOperands {
        predecessor: &Checkpoint::default(),
        capture: &capture,
        outputs: &MaterializedOutputContract::new(vec![slot()]).unwrap(),
        bundle: &bundle,
    };
    let calendar = calendar();
    let cut = batch.cut(&authority, TRIGGER, KEY, TASK).unwrap();
    let daily = schedule(TRIGGER, 1, &calendar, &cut);
    let crossed_cut = batch.cut(&authority, "different", KEY, TASK).unwrap();
    store.publish_catalog_task_cut(&crossed_cut).unwrap();
    store
        .provision_daily_batch_capture_schedule(&daily, KEY, &batch, &mut |_| Ok(()))
        .unwrap();
    let (_, command) = wake(&mut store, &daily, 86_400);
    let member = command.occurrence();
    let mut crossed = member.clone();
    crossed.request.payload.push(0);
    let cancel = |store: &mut SqliteTaskStore, member: &PendingScheduleOccurrence| {
        store.cancel_scheduled_batch_capture(
            &authority,
            &daily,
            member,
            &batch,
            "maintenance",
            &mut |_| Ok(()),
        )
    };
    assert!(is_conflict(cancel(&mut store, &crossed)));
    assert!(is_conflict(validate_schedule_history(&store.conn, NS)));
    let binding = read_binding(&store.conn, TRIGGER, KEY).unwrap().unwrap();
    assert!(binding.pending && binding.run_id.is_none());
    assert!(
        disposition::read_skip(&store.conn, TRIGGER, KEY)
            .unwrap()
            .is_none()
    );
    cancel(&mut store, member).unwrap();
    cancel(&mut store, member).unwrap();
    assert_eq!(store.checkpoint(SOURCE).unwrap(), Checkpoint::default());
    assert!(store.pending_outcomes(4).unwrap().is_empty());
    validate_schedule_history(&store.conn, NS).unwrap();
    for (sql, value) in [
        (
            "UPDATE daily_schedule_registration SET target_digest = ?1 WHERE trigger_key = ?2",
            crossed_cut.digest().unwrap(),
        ),
        (
            "UPDATE trigger_request_intent SET skip_reason = ?1 WHERE trigger_key = ?2",
            "malformed\nreason".to_owned(),
        ),
        (
            "UPDATE trigger_evaluation SET cursor = CAST(?1 AS BLOB) WHERE trigger_key = ?2",
            "malformed-page".to_owned(),
        ),
    ] {
        let tx = store.conn.transaction().unwrap();
        assert_eq!(tx.execute(sql, params![value, TRIGGER]).unwrap(), 1);
        assert!(validate_schedule_history(&tx, NS).is_err());
        tx.rollback().unwrap();
    }
    validate_schedule_history(&store.conn, NS).unwrap();
}

#[test]
fn stock_capture_cancel_arbitrates_admission_and_refuses_existing_hold() {
    use std::sync::Barrier;

    for race in [true, false] {
        let scratch = Scratch::new("typed-cancel-admission");
        let path = scratch.path().join("store");
        let mut store = SqliteTaskStore::initialize(&path, NS).unwrap();
        let authority = store.deployment().clone();
        let capture = capture(SAMPLE);
        let bundle = bundle(ROWS);
        let batch = BatchOperands {
            predecessor: &Checkpoint::default(),
            capture: &capture,
            outputs: &MaterializedOutputContract::new(vec![slot()]).unwrap(),
            bundle: &bundle,
        };
        let calendar = calendar();
        let cut = batch.cut(&authority, TRIGGER, KEY, TASK).unwrap();
        let daily = schedule(TRIGGER, 1, &calendar, &cut);
        store
            .provision_daily_batch_capture_schedule(&daily, KEY, &batch, &mut |_| Ok(()))
            .unwrap();
        let (_, command) = wake(&mut store, &daily, 86_400);
        let member = command.occurrence();
        let cancel = |store: &mut SqliteTaskStore| {
            store.cancel_scheduled_batch_capture(
                &authority,
                &daily,
                member,
                &batch,
                "maintenance",
                &mut |_| Ok(()),
            )
        };
        let admit = |store: &mut SqliteTaskStore| {
            store.admit_scheduled_batch_capture(&authority, &daily, member, &batch, &mut |_| Ok(()))
        };
        let admission = if race {
            let ready = Barrier::new(2);
            let (cancelled, admission) = std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let mut writer = SqliteTaskStore::open(&path).unwrap();
                    ready.wait();
                    cancel(&mut writer)
                });
                ready.wait();
                let admission = admit(&mut store).unwrap();
                (worker.join().unwrap(), admission)
            });
            if cancelled.is_ok() {
                assert_eq!(admission, ScheduleAdmission::Skipped);
                assert!(store.lookup_trigger_run(TRIGGER, KEY).unwrap().is_none());
                assert_eq!(store.checkpoint(SOURCE).unwrap(), Checkpoint::default());
                continue;
            }
            assert!(is_conflict(cancelled));
            admission
        } else {
            admit(&mut store).unwrap()
        };
        let ScheduleAdmission::Admitted(id) = admission else {
            panic!("expected the retained admission to win")
        };
        assert!(is_conflict(cancel(&mut store)));
        let worker = store.register_worker("reader").unwrap();
        let grant = store.claim(&id, &worker, 60_000).unwrap().unwrap();
        store
            .conn
            .execute(
                "UPDATE attempt SET deadline = 1 WHERE id = ?1",
                [&grant.fence.attempt],
            )
            .unwrap();
        assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
        assert!(is_conflict(cancel(&mut store)));
        assert!(
            disposition::read_skip(&store.conn, TRIGGER, KEY)
                .unwrap()
                .is_none()
        );
        assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
        assert_eq!(store.checkpoint(SOURCE).unwrap(), Checkpoint::default());
    }
}

fn accept_stock_batch(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    day: i64,
    commit: &str,
) -> Receipt {
    let authority = store.deployment().clone();
    let predecessor = store.checkpoint(SOURCE).unwrap();
    let mut capture = capture(SAMPLE);
    capture.expected_revision = predecessor.revision;
    capture.window = blob_digest(commit.as_bytes());
    capture.next_cursor = blob_digest(format!("through:{day}").as_bytes());
    let bundle = bundle(ROWS);
    let batch = BatchOperands {
        predecessor: &predecessor,
        capture: &capture,
        outputs: &MaterializedOutputContract::new(vec![slot()]).unwrap(),
        bundle: &bundle,
    };
    let calendar = calendar();
    let trigger = format!("batch-day-{day}");
    let observed_at = day * 86_400;
    let key = format!("schedule-tick-v1:{observed_at}");
    let cut = batch.cut(&authority, &trigger, &key, TASK).unwrap();
    let daily = schedule(&trigger, day, &calendar, &cut);
    store
        .provision_daily_batch_capture_schedule(&daily, &key, &batch, &mut |_| Ok(()))
        .unwrap();
    let (_, command) = wake(store, &daily, observed_at);
    let ScheduleAdmission::Admitted(id) = store
        .admit_scheduled_batch_capture(
            &authority,
            &daily,
            command.occurrence(),
            &batch,
            &mut |_| Ok(()),
        )
        .unwrap()
    else {
        panic!("expected scheduled batch");
    };
    let worker = store.register_worker("batch-reader").unwrap();
    let fence = store.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
    let deadline = Instant::now() + Duration::from_secs(5);
    cas.install(ROWS, MAX_BYTES, deadline).unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                fence,
                status: OutcomeStatus::Succeeded,
                commit: commit.into(),
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            cas,
            MAX_BYTES,
            deadline,
        )
        .unwrap()
}

fn check_request(subject: &NativeMaterialization) -> LocalTextCheck {
    LocalTextCheck {
        evaluation_commit: StableKey::new("evaluate-landing").unwrap(),
        subject_commit: StableKey::new(&subject.commit).unwrap(),
        subject: subject.check_subject(),
        definition: CheckContract {
            kind: CONTRACT_KIND.into(),
            revision: "local-artifact-utf8-v1".into(),
            subjects: vec!["payload".into()],
            predicate: Predicate::ValueEquals {
                subject: "payload".into(),
                expected: json!({"tag":"text","value":std::str::from_utf8(ROWS).unwrap()}),
            },
        },
        report_output: EmptyOutputSlot {
            asset: "quality-report".into(),
            coordinate: format!("asset_coordinate:{}", blob_digest(b"quality-report")),
            binding: format!("asset_binding:{}", blob_digest(b"quality-report")),
        },
    }
}

#[test]
fn checked_ordered_binding_refuses_fresh_authority_when_pin_is_changed() {
    use crate::native_task::{
        OrderedCaptureBoundary, OrderedCaptureLoad, OrderedCapturePass, OrderedCaptureWake,
        OrderedSensorDecision, ordered_sensor_run_id,
    };
    use flow_core::capture_order::InitialBoundary;
    use flow_model::{
        native_consumption::{ProtectedConsumptionIntent, protected_admission},
        native_selection::ExactCaptureRequest,
        native_task::InvocationId,
        protected_admission::{WriteScope, WriteSet},
    };

    let scratch = Scratch::new("checked-ordered-pin-authority");
    let cas = LocalArtifacts::initialize(scratch.path(), NS).unwrap();
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("source.sqlite"), NS).unwrap();
    let producer = accept_stock_batch(&mut store, &cas, 1, "original");
    let subject = store.materializations("original").unwrap().remove(0);
    let check = check_request(&subject);
    let asset = slot().asset;
    store
        .admit_preview_local_text_check(&producer, &asset, &check)
        .unwrap();
    let accepted = store
        .evaluate_preview_local_text_check(
            &producer,
            &asset,
            &check,
            &cas,
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap()
        .unwrap();

    let policy = blob_digest(b"strict");
    let scope = ConsumptionScope::new(NS, "load", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let origin = InitialBoundary {
        revision: 1,
        commit: "original",
    };
    store
        .bind_ordered_capture_scope(
            &producer.completion.fence.deployment,
            &scope,
            SOURCE,
            &policy,
            origin,
        )
        .unwrap();
    let retained = store
        .read_scheduled_capture_local_text_check()
        .unwrap()
        .unwrap();
    let pass = OrderedCapturePass {
        slot: retained.contract.check_slots()[0].clone(),
        evaluation_commit: accepted.completion.commit.clone(),
    };
    let other = ConsumptionScope::new(NS, "other", "warehouse-b", "v1", NonZeroU64::MIN).unwrap();
    assert!(matches!(
        store.bind_ordered_capture_scope_with_pass(
            &producer.completion.fence.deployment,
            &other,
            SOURCE,
            &policy,
            origin,
            &pass,
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let capture = checkpoint::lookup_capture(&store.conn, "original")
        .unwrap()
        .unwrap();
    let readers = BTreeMap::from([(capture.schema, blob_digest(b"reader"))]);
    let inputs = [subject.id];
    let request = CaptureSelectionRequest {
        consumer: "load",
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut: 1,
        after: 0,
        limit: 1,
        readers: &readers,
        exact_inputs: Some(&inputs),
    };
    let exact = ExactCaptureRequest::from_request(&request).unwrap();
    let selection = store.plan_capture_inputs(&request).unwrap();
    let operation = scope.application_digest(&inputs[0]).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap();
    let writes = WriteSet::new(
        StableKey::new(NS).unwrap(),
        &[WriteScope::Resource(StableKey::new("warehouse").unwrap())],
    )
    .unwrap();
    let admission = protected_admission(&selection, &operation, writes.clone()).unwrap();
    let trigger = "ordered-capture-sensor:checked";
    let id = InvocationId {
        run: ordered_sensor_run_id(NS, trigger, &scope, &inputs[0]).unwrap(),
        revision: "v1".into(),
        task: "load".into(),
    };
    let definition = blob_digest(b"load");
    let wake = |store: &mut SqliteTaskStore| {
        store.wake_ordered_capture_sensor(
            &OrderedCaptureWake {
                trigger,
                expected_revision: 0,
                source_cut: 1,
                daily: None,
                required_pass: None,
            },
            OrderedCaptureLoad {
                id: &id,
                definition: &definition,
                scope: &scope,
                exact: &exact,
                boundary: OrderedCaptureBoundary::Initial,
                writes: &writes,
            },
        )
    };
    let commit = accepted.completion.commit.as_str();
    let pin: String = store
        .conn
        .query_row("SELECT check_pin FROM ordered_capture_scope", [], |r| {
            r.get(0)
        })
        .unwrap();
    let set_pin = |store: &SqliteTaskStore, commit: Option<&str>, pin: Option<&str>| {
        store
            .conn
            .execute(
                "UPDATE ordered_capture_scope SET check_commit = ?1, check_pin = ?2",
                params![commit, pin],
            )
            .unwrap();
    };
    set_pin(&store, None, None);
    assert!(matches!(wake(&mut store), Err(CommandError::Format)));
    let crossed = blob_digest(b"crossed check pin");
    set_pin(&store, Some(commit), Some(&crossed));
    assert!(matches!(wake(&mut store), Err(CommandError::Format)));
    assert_eq!(
        store.trigger_cursor(trigger).unwrap(),
        TriggerCursor::default()
    );
    set_pin(&store, Some(commit), Some(&pin));
    assert!(matches!(
        wake(&mut store).unwrap(),
        Some(OrderedSensorDecision::Admit(_, None))
    ));

    let worker = store.register_worker("load-worker").unwrap();
    let reserve = |store: &mut SqliteTaskStore| {
        store.reserve_ordered_gated_consumption(&id, &worker, 60_000, &admission, &intent)
    };
    set_pin(&store, None, None);
    assert!(matches!(reserve(&mut store), Err(CommandError::Format)));
    set_pin(&store, Some(commit), Some(&pin));
    let fence = reserve(&mut store).unwrap().unwrap();
    assert_eq!(fence.epoch, 1);
    set_pin(&store, Some(commit), Some(&crossed));
    assert!(matches!(
        store.authorize_gated_dispatch(&fence),
        Err(CommandError::Format)
    ));
    set_pin(&store, Some(commit), Some(&pin));
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
}

#[test]
fn scheduled_capture_check_replays_exact_approval_and_copies_both_artifacts() {
    let scratch = Scratch::new("scheduled-capture-checked-copy");
    let db = scratch.path().join("source.sqlite");
    let target = scratch.path().join("copy.sqlite");
    let root = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let cas = LocalArtifacts::initialize(&root, NS).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NS).unwrap();
    let original = accept_stock_batch(&mut store, &cas, 1, "original");
    let subject = store.materializations("original").unwrap().remove(0);
    let asset = slot().asset;
    let check = check_request(&subject);
    let mut wrong_receipt = original.clone();
    wrong_receipt.completion.outcome = blob_digest(b"substituted outcome");
    assert!(is_conflict(store.admit_preview_local_text_check(
        &wrong_receipt,
        &asset,
        &check
    )));
    let binding = store
        .admit_preview_local_text_check(&original, &asset, &check)
        .unwrap();
    let correction = accept_stock_batch(&mut store, &cas, 2, "correction");
    let later = store.materializations("correction").unwrap().remove(0);
    assert_eq!(subject.artifact, later.artifact);
    assert_ne!(subject.check_subject(), later.check_subject());
    assert!(is_conflict(store.admit_preview_local_text_check(
        &correction,
        &asset,
        &check
    )));
    assert!(is_conflict(store.admit_preview_local_text_check(
        &correction,
        &asset,
        &check_request(&later)
    )));
    let deadline = || Instant::now() + Duration::from_secs(5);
    assert!(is_conflict(
        store.evaluate_preview_local_text_check_with_cas(
            &original,
            &asset,
            &check_request(&later),
            || -> Result<&LocalArtifacts> { panic!("crossed version reached the CAS") },
            deadline()
        )
    ));
    let landing_path = root
        .join(NS)
        .join(subject.artifact.local_blob_name().unwrap());
    let hidden = scratch.path().join("hidden");
    fs::rename(&landing_path, &hidden).unwrap();
    assert!(matches!(
        store.evaluate_preview_local_text_check(&original, &asset, &check, &cas, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(
        store
            .read_scheduled_capture_local_text_check()
            .unwrap()
            .unwrap()
            .state,
        PreviewTextCheckState::Pending
    );
    fs::rename(&hidden, &landing_path).unwrap();
    let accepted = store
        .evaluate_preview_local_text_check(&original, &asset, &check, &cas, deadline())
        .unwrap()
        .unwrap();
    assert_eq!(accepted.completion.fence.invocation, binding.evaluation.id);
    let PreviewTextCheckState::Accepted {
        report,
        verdict,
        receipt,
    } = store
        .read_scheduled_capture_local_text_check()
        .unwrap()
        .unwrap()
        .state
    else {
        panic!("expected retained evaluation");
    };
    assert_eq!(*receipt, accepted);
    assert_eq!(verdict, Verdict::Pass);
    let batches = store.capture_batches(SOURCE, 2, 0, 2).unwrap().batches;
    let [first, correction_batch] = batches.as_slice() else {
        panic!("expected both exact cuts");
    };
    let exact_slot = &binding.contract.check_slots()[0];
    let passes = |batch, slot| {
        crate::native_task::materialization::version_check_gate::capture_passes(
            &store.conn,
            store.deployment(),
            batch,
            slot,
            &accepted.completion.commit,
        )
        .unwrap()
    };
    assert!(passes(first, exact_slot));
    assert!(!passes(correction_batch, exact_slot));
    assert!(!passes(
        correction_batch,
        &flow_model::result_bundle::CheckSlot {
            subject_commit: later.commit.clone(),
            subject: later.check_subject(),
            ..exact_slot.clone()
        }
    ));
    let crossed = store
        .read_exact_version_check_point(&CatalogExactCheckSelection {
            subject_commit: later.commit,
            materialization_id: later.id,
            evaluation_commit: check.evaluation_commit.as_str().into(),
        })
        .unwrap()
        .unwrap();
    assert_eq!(crossed.evidence.1, Some((accepted.clone(), Vec::new())));
    assert_eq!(crossed.capture_evaluation_state, None);
    assert!(crossed.evaluation_materializations.is_empty());
    let incarnation = store.deployment().incarnation.clone();
    store.deactivate_local_preview(&incarnation).unwrap();
    let report_path = root.join(NS).join(report.local_blob_name().unwrap());
    for path in [&report_path, &landing_path] {
        fs::rename(path, &hidden).unwrap();
        assert!(matches!(
            SqliteTaskStore::copy_local_preview(&db, &target, &incarnation, Some(&cas)),
            Err(CommandError::Artifact(_))
        ));
        assert!(!target.exists());
        fs::rename(&hidden, path).unwrap();
    }
    assert!(is_conflict(SqliteTaskStore::restore_inactive(&db, &target)));
    SqliteTaskStore::copy_local_preview(&db, &target, &incarnation, Some(&cas)).unwrap();
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    copy.validate_local_preview_restore(&incarnation, Some(&cas))
        .unwrap();
    assert!(is_conflict(
        copy.activate_local_preview_restore(&incarnation, Some(&cas))
    ));
    assert!(is_conflict(copy.activate_restored()));
    fs::remove_file(report_path).unwrap();
    fs::remove_file(landing_path).unwrap();
    assert!(matches!(
        copy.validate_local_preview_restore(&incarnation, Some(&cas)),
        Err(CommandError::Artifact(_))
    ));
    let replay = copy
        .evaluate_preview_local_text_check_with_cas(
            &original,
            &asset,
            &check,
            || -> Result<&LocalArtifacts> { panic!("accepted replay reached the CAS") },
            Instant::now(),
        )
        .unwrap();
    assert_eq!(replay, Some(accepted));
}

#[test]
fn scheduled_capture_check_loss_stays_held_through_inactive_copy() {
    for expire in [true, false] {
        let scratch = Scratch::new("scheduled-capture-check-loss");
        let db = scratch.path().join("source.sqlite");
        let target = scratch.path().join("copy.sqlite");
        let root = scratch.path().join("cas");
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let cas = LocalArtifacts::initialize(&root, NS).unwrap();
        let mut store = SqliteTaskStore::initialize(&db, NS).unwrap();
        let original = accept_stock_batch(&mut store, &cas, 1, "original");
        let asset = slot().asset;
        let check = check_request(&store.materializations("original").unwrap().remove(0));
        let binding = store
            .admit_preview_local_text_check(&original, &asset, &check)
            .unwrap();
        let ordered = |store: &mut SqliteTaskStore| {
            let scope =
                ConsumptionScope::new(NS, "load", "warehouse", "v1", NonZeroU64::MIN).unwrap();
            store.bind_ordered_capture_scope(
                &original.completion.fence.deployment,
                &scope,
                SOURCE,
                &blob_digest(b"strict"),
                flow_core::capture_order::InitialBoundary {
                    revision: 1,
                    commit: "original",
                },
            )
        };
        assert!(is_conflict(ordered(&mut store)));
        let id = &binding.evaluation.id;
        let worker = store.register_worker("generic-worker").unwrap();
        assert!(store.submit(&binding.evaluation).is_err());
        assert!(
            store
                .submit_checked_outputs(&binding.evaluation, &binding.contract)
                .is_err()
        );
        assert!(!store.ready(None, 64).unwrap().ready.contains(id));
        assert!(store.claim(id, &worker, 60_000).unwrap().is_none());
        assert!(is_conflict(store.cancel(id)));

        // Let the real evaluator claim and compare valid landing bytes, then
        // make staging the deterministic report fail without producing a receipt.
        let check_slot = &binding.contract.check_slots()[0];
        let bytes = serde_json::to_vec(&json!({"format":"local-artifact-utf8-v1", "check":check_slot, "verdict":Verdict::Pass})).unwrap();
        let report = ArtifactRef::local(NS, &blob_digest(&bytes), bytes.len() as u64).unwrap();
        let report_path = root.join(NS).join(report.local_blob_name().unwrap());
        fs::write(&report_path, vec![b'x'; bytes.len()]).unwrap();
        fs::set_permissions(&report_path, fs::Permissions::from_mode(0o400)).unwrap();
        let deadline = || Instant::now() + Duration::from_secs(5);
        assert!(matches!(
            store.evaluate_preview_local_text_check(&original, &asset, &check, &cas, deadline()),
            Err(CommandError::Artifact(_))
        ));
        assert_eq!(
            store
                .read_scheduled_capture_local_text_check()
                .unwrap()
                .unwrap()
                .state,
            PreviewTextCheckState::InFlight
        );
        assert!(is_conflict(ordered(&mut store)));
        fs::remove_file(&report_path).unwrap();
        assert_eq!(
            cas.install(bytes.as_slice(), 4096, deadline()).unwrap(),
            report
        );
        let bundle = ResultBundle::new(
            NS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: check.report_output.binding.clone(),
                    coordinate: check.report_output.coordinate.clone(),
                    coverage: Coverage::Materialized(report),
                }],
                checks: vec![ProposedCheck {
                    contract: check_slot.contract.clone(),
                    subject: check.subject.clone(),
                    verdict: Verdict::Pass,
                }],
            },
        )
        .unwrap();
        let fence = store
            .conn
            .query_row(
                "SELECT id, worker FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
                params![id.run, id.revision, id.task],
                |row| {
                    Ok(Fence {
                        deployment: original.completion.fence.deployment.clone(),
                        invocation: id.clone(),
                        epoch: 1,
                        attempt: row.get(0)?,
                        worker_incarnation: row.get(1)?,
                    })
                },
            )
            .unwrap();
        let attempted = Completion {
            fence,
            commit: check.evaluation_commit.as_str().into(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        assert!(is_conflict(store.complete_local_materializations(
            &attempted,
            &bundle,
            &cas,
            4096,
            deadline()
        )));
        if expire {
            store
                .conn
                .execute(
                    "UPDATE attempt SET deadline = 1 WHERE id = ?1",
                    [&attempted.fence.attempt],
                )
                .unwrap();
            assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
            assert!(is_conflict(ordered(&mut store)));
            assert!(
                store
                    .evaluate_preview_local_text_check_with_cas(
                        &original,
                        &asset,
                        &check,
                        || -> Result<&LocalArtifacts> { panic!("held evaluation reached the CAS") },
                        deadline()
                    )
                    .unwrap()
                    .is_none()
            );
        }
        fs::remove_file(&report_path).unwrap();
        let incarnation = store.deployment().incarnation.clone();
        store.deactivate_local_preview(&incarnation).unwrap();
        SqliteTaskStore::copy_local_preview(&db, &target, &incarnation, Some(&cas)).unwrap();
        let mut copy = SqliteTaskStore::open(&target).unwrap();
        copy.validate_local_preview_restore(&incarnation, Some(&cas))
            .unwrap();
        let point = copy
            .read_exact_version_check_point(&CatalogExactCheckSelection {
                subject_commit: check.subject_commit.as_str().into(),
                materialization_id: check.subject.materialization_id.clone(),
                evaluation_commit: check.evaluation_commit.as_str().into(),
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            point.capture_evaluation_state,
            Some(PreviewTextCheckState::Held)
        );
        assert_eq!(point.evidence.1, None);
        assert!(point.evaluation_materializations.is_empty());
        assert_eq!(copy.pending_outcomes(8).unwrap(), ["original"]);
        let hold = copy.inspect_hold(id).unwrap().unwrap();
        assert_eq!(hold.summary.attempt, attempted.fence.attempt);
        assert_eq!(hold.summary.epoch, 1);
        assert!(is_conflict(
            copy.activate_local_preview_restore(&incarnation, Some(&cas))
        ));
        copy.conn
            .execute(
                "DELETE FROM write_reservation WHERE generation = ?1",
                [hold.summary.generation],
            )
            .unwrap();
        assert!(matches!(
            copy.validate_local_preview_restore(&incarnation, Some(&cas)),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn scheduled_capture_check_and_ordered_scope_admission_are_atomically_exclusive() {
    use flow_core::capture_order::InitialBoundary;
    use std::sync::Barrier;

    let scratch = Scratch::new("scheduled-capture-check-ordered-race");
    let db = scratch.path().join("source.sqlite");
    let root = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let cas = LocalArtifacts::initialize(&root, NS).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NS).unwrap();
    let producer = accept_stock_batch(&mut store, &cas, 1, "original");
    let check = check_request(&store.materializations("original").unwrap().remove(0));
    let scope = ConsumptionScope::new(NS, "load", "warehouse", "v1", NonZeroU64::MIN).unwrap();
    let barrier = Barrier::new(2);
    let admit_check = |store: &mut SqliteTaskStore| {
        store
            .admit_preview_local_text_check(&producer, &slot().asset, &check)
            .map(|_| ())
    };
    let bind_scope = |store: &mut SqliteTaskStore| {
        store.bind_ordered_capture_scope(
            &producer.completion.fence.deployment,
            &scope,
            SOURCE,
            &blob_digest(b"strict"),
            InitialBoundary {
                revision: 1,
                commit: "original",
            },
        )
    };
    let (checked, ordered) = std::thread::scope(|threads| {
        let checked = threads.spawn(|| {
            let mut store = SqliteTaskStore::open(&db).unwrap();
            barrier.wait();
            admit_check(&mut store)
        });
        barrier.wait();
        let ordered = bind_scope(&mut store);
        (checked.join().unwrap(), ordered)
    });
    if checked.is_ok() {
        assert!(is_conflict(ordered));
        assert!(is_conflict(bind_scope(&mut store)));
        assert!(
            store
                .read_scheduled_capture_local_text_check()
                .unwrap()
                .is_some()
        );
    } else {
        assert!(is_conflict(checked));
        ordered.unwrap();
        bind_scope(&mut store).unwrap();
        assert!(is_conflict(admit_check(&mut store)));
        assert!(
            store
                .read_scheduled_capture_local_text_check()
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn settled_stock_batch_and_later_empty_restore_as_original_history() {
    let scratch = Scratch::new("scheduled-capture-restore");
    let source = scratch.path().join("source.sqlite");
    let target = scratch.path().join("restored.sqlite");
    let mut writer = SqliteTaskStore::initialize(&source, NS).unwrap();
    let original = writer.deployment().clone();
    let capture = capture(SAMPLE);
    let bundle = bundle(ROWS);
    let batch = BatchOperands {
        predecessor: &Checkpoint::default(),
        capture: &capture,
        outputs: &MaterializedOutputContract::new(vec![slot()]).unwrap(),
        bundle: &bundle,
    };
    let calendar = calendar();
    let cut = batch.cut(&original, TRIGGER, KEY, TASK).unwrap();
    let daily = schedule(TRIGGER, 1, &calendar, &cut);
    writer
        .provision_daily_batch_capture_schedule(&daily, KEY, &batch, &mut |_| Ok(()))
        .unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    let (original_wake, command) = wake(&mut writer, &daily, 86_400);
    let ScheduleAdmission::Admitted(batch_id) = writer
        .admit_scheduled_batch_capture(&original, &daily, command.occurrence(), &batch, &mut |_| {
            Ok(())
        })
        .unwrap()
    else {
        panic!("expected fresh batch")
    };
    let worker = writer.register_worker("reader").unwrap();
    let claim = writer.claim(&batch_id, &worker, 60_000).unwrap().unwrap();
    let cas_path = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    cas.install(ROWS, MAX_BYTES, deadline()).unwrap();
    let batch_receipt = writer
        .complete_local_capture_batch(
            &Completion {
                fence: claim.fence,
                commit: "scheduled-batch".into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &cas,
            MAX_BYTES,
            deadline(),
        )
        .unwrap();

    let predecessor = writer.checkpoint(SOURCE).unwrap();
    let empty_capture = EmptyCapture {
        source: SOURCE.into(),
        expected_revision: 1,
        next_cursor: blob_digest(b"through-sequence:2"),
        window: blob_digest(b"sealed empty window"),
        schema: blob_digest(b"orders schema v2"),
    };
    let empty = scheduled_capture::ScheduledEmptyCapture {
        predecessor: &predecessor,
        capture: &empty_capture,
    };
    let empty_key = "schedule-tick-v1:172800";
    let empty_cut = empty
        .cut(
            &original,
            "later-empty",
            empty_key,
            TASK,
            &blob_digest(b"empty-reader"),
        )
        .unwrap();
    let later = schedule("later-empty", 2, &calendar, &empty_cut);
    writer
        .provision_daily_empty_capture_schedule(&later, empty_key, &empty, &mut |_| Ok(()))
        .unwrap();
    let (_, command) = wake(&mut writer, &later, 172_800);
    let ScheduleAdmission::Admitted(empty_id) = writer
        .admit_scheduled_empty_capture(&original, &later, command.occurrence(), &empty, &mut |_| {
            Ok(())
        })
        .unwrap()
    else {
        panic!("expected fresh empty capture")
    };
    let claim = writer.claim(&empty_id, &worker, 60_000).unwrap().unwrap();
    let empty_receipt = writer
        .complete_empty_capture(
            &Completion {
                fence: claim.fence,
                commit: "scheduled-empty".into(),
                status: OutcomeStatus::Succeeded,
                outcome: empty_capture.outcome_digest().unwrap(),
            },
            &empty_capture,
        )
        .unwrap();

    let ordinary_cut = CatalogTaskCut {
        task: "ordinary-task".into(),
        definition: blob_digest(b"ordinary task"),
        inputs: blob_digest(b"ordinary inputs"),
        output_contract: blob_digest(b"ordinary output"),
    };
    let request = TriggerRequest::for_catalog_task("ordinary-request", &ordinary_cut).unwrap();
    let evaluation = TriggerEvaluation {
        trigger: "ordinary-trigger".into(),
        id: "ordinary-evaluation".into(),
        expected_revision: 0,
        next_cursor: b"ordinary cursor".to_vec(),
        requests: vec![request.clone()],
    };
    writer.accept_trigger_evaluation(&evaluation).unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    let materialization = writer
        .materializations("scheduled-batch")
        .unwrap()
        .remove(0);
    let check = CatalogExactCheckSelection {
        subject_commit: batch_receipt.completion.commit.clone(),
        materialization_id: materialization.id.clone(),
        evaluation_commit: "absent-check".into(),
    };
    let point = writer
        .read_exact_version_check_point(&check)
        .unwrap()
        .unwrap();
    assert_eq!(point.evidence, (materialization, None));
    assert_eq!(
        point.stock_capture,
        Some((batch_receipt.clone(), slot().asset))
    );
    assert!(point.evaluation_materializations.is_empty());
    let mut crossed = batch_receipt.clone();
    crossed.completion.fence.attempt = empty_receipt.completion.fence.attempt.clone();
    let root = cut.invocation(&batch_id.run).unwrap();
    assert!(is_conflict(scheduled_capture::read_stock_batch_asset(
        &writer.conn,
        &crossed,
        &root,
    )));

    // A matching receipt and valid bundle are insufficient once the original
    // schedule's admission commitment no longer verifies.
    let admission: Vec<u8> = writer
        .conn
        .query_row(
            "SELECT evidence FROM daily_schedule_admission WHERE trigger_key = ?1",
            [TRIGGER],
            |r| r.get(0),
        )
        .unwrap();
    let replace_admission = |evidence: &[u8]| {
        writer
            .conn
            .execute(
                "UPDATE daily_schedule_admission SET evidence = ?2 WHERE trigger_key = ?1",
                params![TRIGGER, evidence],
            )
            .unwrap();
    };
    let mut corrupt = admission.clone();
    corrupt[0] ^= 1;
    replace_admission(&corrupt);
    assert!(matches!(
        writer.read_exact_version_check_point(&check),
        Err(CommandError::Format)
    ));
    replace_admission(&admission);

    writer.publish_catalog_task_cut(&ordinary_cut).unwrap();
    let run = writer
        .create_or_get_trigger_run(&evaluation.trigger, &request)
        .unwrap();
    let task = writer.plan_catalog_trigger_task(&run).unwrap().unwrap();
    writer.acknowledge_trigger_request(&run).unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    writer.cancel(&task.id).unwrap();

    let readers = BTreeMap::from([(capture.schema.clone(), blob_digest(b"reader"))]);
    let selection = CaptureSelectionRequest {
        consumer: "load",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"policy"),
        source: SOURCE,
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    let previous = writer.capture_batches(SOURCE, 1, 0, 2).unwrap();
    let read_recency = |path| {
        SqliteTaskStore::open_read_only(path)
            .unwrap()
            .read_capture_freshness(
                SOURCE,
                1,
                "scheduled-batch",
                &previous.batches[0].materializations[0].id,
                0,
                1000,
            )
    };
    let recency = read_recency(&source).unwrap();
    assert_eq!(recency.receipt, batch_receipt);
    let head = writer.checkpoint(SOURCE).unwrap();
    assert_eq!(
        head,
        Checkpoint {
            revision: 2,
            cursor: Some(empty_capture.next_cursor.clone())
        }
    );
    writer.deactivate().unwrap();
    drop(cas);
    fs::remove_dir_all(cas_path).unwrap();

    // An internally consistent replacement capture and outcome still cannot
    // satisfy the input pin of the original occurrence.
    let replace_empty = |store: &SqliteTaskStore, capture: &EmptyCapture| {
        store
            .conn
            .execute(
                "UPDATE source_capture SET window = ?1 WHERE commit_id = 'scheduled-empty'",
                [&capture.window],
            )
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE accepted SET digest = ?1 WHERE commit_id = 'scheduled-empty'",
                [capture.outcome_digest().unwrap()],
            )
            .unwrap();
    };
    let wrong = EmptyCapture {
        window: blob_digest(b"other window"),
        ..empty_capture.clone()
    };
    replace_empty(&writer, &wrong);
    assert!(is_conflict(SqliteTaskStore::restore_inactive(
        &source, &target
    )));
    assert!(!target.exists());
    replace_empty(&writer, &empty_capture);

    let mut stale = SqliteTaskStore::restore_inactive(&source, &target).unwrap();
    assert_eq!(read_recency(&target).unwrap(), recency);
    replace_empty(&stale, &wrong);
    assert!(is_conflict(stale.activate_restored()));
    replace_empty(&stale, &empty_capture);
    let fresh = stale.activate_restored().unwrap();
    assert_eq!(fresh.namespace, original.namespace);
    assert_ne!(fresh.incarnation, original.incarnation);
    assert!(matches!(
        read_recency(&target),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    for inactive in [&mut writer, &mut stale] {
        assert!(matches!(
            inactive.accept_daily_wake(&daily, &original_wake),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            inactive.claim(&batch_id, &worker, 60_000),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            inactive.complete_empty_capture(&empty_receipt.completion, &empty_capture),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    }
    let mut live = SqliteTaskStore::open(&target).unwrap();
    validate_schedule_history(&live.conn, NS).unwrap();
    assert!(live.accept_daily_wake(&daily, &original_wake).is_err());
    assert!(live.claim(&batch_id, &worker, 60_000).is_err());
    let late = Completion {
        commit: "late-empty".into(),
        ..empty_receipt.completion.clone()
    };
    assert!(matches!(
        live.complete_empty_capture(&late, &empty_capture),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(live.lookup(&late.commit).unwrap().is_none());
    assert_eq!(live.checkpoint(SOURCE).unwrap(), head);
    assert_eq!(live.capture_batches(SOURCE, 1, 0, 2).unwrap(), previous);
    assert_eq!(
        live.capture_batches(SOURCE, 2, 0, 2).unwrap().batches,
        previous.batches
    );
    assert_eq!(
        live.plan_pending_capture_inputs(&selection)
            .unwrap()
            .batches()[0]
            .batch,
        previous.batches[0]
    );
    assert_eq!(live.lookup_bundle("scheduled-batch").unwrap(), Some(bundle));
    assert_eq!(
        checkpoint::lookup_capture(&live.conn, "scheduled-empty").unwrap(),
        Some(empty_capture)
    );
    for receipt in [batch_receipt, empty_receipt] {
        assert_eq!(
            live.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
    assert_eq!(
        live.lookup_trigger_run(&evaluation.trigger, &request.key)
            .unwrap(),
        Some(run)
    );
    assert_eq!(
        live.lookup_trigger_evaluation(&evaluation.trigger, &evaluation.id)
            .unwrap(),
        Some(evaluation)
    );
    assert!(live.pending_trigger_requests(8).unwrap().is_empty());
}
