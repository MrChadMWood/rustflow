//! Declared once-only scopes on schedule-admitted ordinary roots: binding,
//! guard retention across schedules, recovery holds and their resolution.
#![cfg(target_os = "linux")]
use flow_core::schedule::{DailyCivilSchedule, DailyCivilSpec, ScheduleAdmission, ScheduleWake};
use flow_model::{
    Limits,
    calendar::PinnedCalendar,
    identity::blob_digest,
    native_hold::{ExclusionReleaseSelection, HoldReason},
    native_repeat::RepeatRisk,
    native_task::{
        Completion, Fence, InvocationId, OutcomeStatus, Recovery, Rejection, TaskCommands,
    },
    native_trigger::{CatalogTaskCut, TriggerEvaluation},
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    CatalogRecoveryHold, CommandError, OnceReconcileRequest, RetainedOnceState, ScheduledOnceScope,
    SqliteTaskStore, once_replacement_id, scheduled_replacement_id,
};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const DAY: i64 = 86_400;
const NAMESPACE: &str = "workspace:r128:f408e4db11eeed42cbbef7db64882fba";
const LIMITS: Limits = Limits {
    bytes: 16_384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("scheduled-once-{}-{nonce}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    Scratch(dir)
}

fn calendar() -> PinnedCalendar {
    // Synthetic pinned UTC TZif v1 covering the fixture horizon.
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 2, 1, 4] {
        raw.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, 400 * DAY] {
        raw.extend_from_slice(&(n as i32).to_be_bytes());
    }
    raw.extend_from_slice(&[0u8; 8]);
    raw.extend_from_slice(b"UTC\0");
    PinnedCalendar::from_tzif(&raw, -2 * DAY, 400 * DAY, LIMITS, &mut |_| Ok(())).unwrap()
}

fn cut() -> CatalogTaskCut {
    CatalogTaskCut {
        task: "load".into(),
        definition: blob_digest(b"plan with once scopes"),
        inputs: blob_digest(b"retained inputs"),
        output_contract: blob_digest(b"ordinary scalar"),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

/// The occurrence-resolved scope set: one partition per day plus, when
/// `global`, one scope shared by every occurrence.
fn writes(day: i64, global: bool) -> WriteSet {
    let mut scopes = vec![WriteScope::Asset {
        asset: key("wh:orders"),
        partition: Some(key(&format!("d{day}"))),
    }];
    if global {
        scopes.push(WriteScope::Asset {
            asset: key("wh:audit"),
            partition: None,
        });
    }
    WriteSet::new(key(NAMESPACE), &scopes).unwrap()
}

struct Schedule<'a> {
    binding: DailyCivilSchedule<'a>,
    evaluation: TriggerEvaluation,
}

fn register<'a>(
    store: &mut SqliteTaskStore,
    trigger: &'a str,
    calendar: &'a PinnedCalendar,
    cut: &'a CatalogTaskCut,
) -> Schedule<'a> {
    let spec = DailyCivilSpec {
        first_day: 0,
        last_day: 3,
        second_of_day: 0,
        max_lateness_seconds: (10 * DAY) as u32,
    };
    let binding =
        DailyCivilSchedule::new(trigger, spec, calendar, cut, LIMITS, &mut |_| Ok(())).unwrap();
    store.publish_catalog_task_cut(cut).unwrap();
    store.register_daily_schedule(&binding).unwrap();
    let ScheduleWake::Prepared(page) = binding
        .prepare(&Default::default(), 3 * DAY, 4, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected a prepared page")
    };
    store.accept_trigger_evaluation(&page.evaluation).unwrap();
    Schedule {
        binding,
        evaluation: page.evaluation,
    }
}

impl Schedule<'_> {
    fn admit(&self, store: &mut SqliteTaskStore, day: usize) -> ScheduleAdmission {
        store
            .admit_daily_schedule_occurrence(
                &self.binding,
                &self.evaluation.id,
                &self.evaluation.requests[day].key,
                &mut |_| Ok(()),
            )
            .unwrap()
    }

    fn admitted(
        &self,
        store: &mut SqliteTaskStore,
        day: usize,
    ) -> flow_model::native_task::Invocation {
        let ScheduleAdmission::Admitted(id) = self.admit(store, day) else {
            panic!("day {day} was not admitted")
        };
        self.binding
            .target()
            .invocation(&id.run)
            .filter(|i| i.id == id)
            .unwrap()
    }
}

fn expire(path: &Path, fence: &Fence, store: &mut SqliteTaskStore) {
    let raw = rusqlite::Connection::open(path).unwrap();
    assert_eq!(
        raw.execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&fence.attempt]
        )
        .unwrap(),
        1
    );
    assert_eq!(
        store.recover_expired(&fence.invocation).unwrap(),
        Recovery::Held
    );
}

fn bundle(value: i64) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(value)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn complete(store: &mut SqliteTaskStore, fence: Fence, value: i64) {
    let bundle = bundle(value);
    store
        .complete_bundle(
            &Completion {
                commit: format!("local:{}", fence.attempt),
                fence,
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
}

fn retained(store: &SqliteTaskStore, writes: &WriteSet) -> (InvocationId, RetainedOnceState) {
    match store.scheduled_once_scope(writes).unwrap() {
        ScheduledOnceScope::Retained {
            invocation, state, ..
        } => (invocation, state),
        ScheduledOnceScope::Open => panic!("scope is open"),
    }
}

fn hold_generation(store: &SqliteTaskStore, id: &InvocationId) -> (String, i64) {
    let hold = store.inspect_hold(id).unwrap().unwrap();
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    (hold.summary.attempt, hold.summary.generation)
}

#[test]
fn binding_is_exact_before_claim_and_occurrence_scopes_admit_independently() {
    let scratch = scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let (calendar, cut) = (calendar(), cut());
    let daily = register(&mut store, "daily-load", &calendar, &cut);
    let day0 = daily.admitted(&mut store, 0);
    // Only a complete asset-scope set for an exact schedule root binds.
    let mut ordinary = day0.clone();
    ordinary.id.run = "local-preview-v1".into();
    assert!(matches!(
        store.bind_scheduled_once(&ordinary, &writes(0, false)),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut crossed = day0.clone();
    crossed.inputs = blob_digest(b"other inputs");
    assert!(matches!(
        store.bind_scheduled_once(&crossed, &writes(0, false)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let resource = WriteSet::new(key(NAMESPACE), &[WriteScope::Resource(key("wh"))]).unwrap();
    assert!(matches!(
        store.bind_scheduled_once(&day0, &resource),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    assert!(matches!(
        store.bind_scheduled_once(&day0, &writes(1, false)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.scheduled_once_scope(&writes(0, false)).unwrap(),
        ScheduledOnceScope::Open
    );
    let fence = store
        .claim(&day0.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Running)
    );
    // A claimed root cannot change its declaration, even to the same set.
    assert!(matches!(
        store.bind_scheduled_once(&day0, &writes(0, true)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    complete(&mut store, fence, 7);
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Accepted)
    );
    // A successful completion keeps its admission: another schedule cannot
    // repeat day 0, while its own next day is a separate scope.
    let other = register(&mut store, "daily-load-rerun", &calendar, &cut);
    let rerun0 = other.admitted(&mut store, 0);
    store
        .bind_scheduled_once(&rerun0, &writes(0, false))
        .unwrap();
    assert!(store.claim(&rerun0.id, &worker, 60_000).unwrap().is_none());
    let day1 = daily.admitted(&mut store, 1);
    store.bind_scheduled_once(&day1, &writes(1, false)).unwrap();
    let fence = store
        .claim(&day1.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    complete(&mut store, fence, 8);
    let evidence = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_catalog_invocation(&day1.id)
        .unwrap()
        .unwrap();
    assert!(evidence.accepted.is_some() && evidence.recovery_hold.is_none());
    // A global scope is admitted at most once across every occurrence.
    let day2 = daily.admitted(&mut store, 2);
    store.bind_scheduled_once(&day2, &writes(2, true)).unwrap();
    let fence = store
        .claim(&day2.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    complete(&mut store, fence, 9);
    let day3 = daily.admitted(&mut store, 3);
    store.bind_scheduled_once(&day3, &writes(3, true)).unwrap();
    assert!(store.claim(&day3.id, &worker, 60_000).unwrap().is_none());
    assert_eq!(
        retained(&store, &writes(3, true)),
        (day2.id, RetainedOnceState::Accepted)
    );
    // An unbound root of a once plan stays on the ordinary claim route; the
    // trusted owner binds before claiming. Restore validates the guards.
    store.deactivate().unwrap();
    SqliteTaskStore::restore_inactive(&path, &scratch.0.join("restored")).unwrap();
}

#[test]
fn lost_occurrence_holds_across_schedules_until_reconciled_without_repeat() {
    let scratch = scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let (calendar, cut) = (calendar(), cut());
    let daily = register(&mut store, "daily-load", &calendar, &cut);
    let day0 = daily.admitted(&mut store, 0);
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    let fence = store
        .claim(&day0.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    expire(&path, &fence, &mut store);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let evidence = reader.read_catalog_invocation(&day0.id).unwrap().unwrap();
    let Some(CatalogRecoveryHold::Scoped(hold)) = evidence.recovery_hold else {
        panic!("expected a scoped hold")
    };
    assert_eq!(hold.writes, writes(0, false));
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Held)
    );
    // The held occurrence is not repeated by its own schedule, a re-claim,
    // or another schedule's backfill of the same day; its successor waits.
    assert!(store.claim(&day0.id, &worker, 60_000).unwrap().is_none());
    assert_eq!(daily.admit(&mut store, 1), ScheduleAdmission::Waiting);
    let backfill = register(&mut store, "daily-backfill", &calendar, &cut);
    let repeat0 = backfill.admitted(&mut store, 0);
    store
        .bind_scheduled_once(&repeat0, &writes(0, false))
        .unwrap();
    assert!(store.claim(&repeat0.id, &worker, 60_000).unwrap().is_none());
    // Another day of that backfill proceeds once the refused day is settled.
    assert_eq!(
        store.cancel(&repeat0.id).unwrap(),
        flow_model::native_task::Cancellation::CancelledBeforeDispatch
    );
    let backfill1 = backfill.admitted(&mut store, 1);
    store
        .bind_scheduled_once(&backfill1, &writes(1, false))
        .unwrap();
    let fence1 = store
        .claim(&backfill1.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    complete(&mut store, fence1, 1);
    // Reconcile the held original from the operator's confirmed result.
    let (attempt, generation) = hold_generation(&store, &day0.id);
    let request = OnceReconcileRequest {
        authority: store.deployment().clone(),
        invocation: day0.id.clone(),
        attempt,
        hold_generation: generation,
        value: ReturnValue::Integer(42),
        actor: key("operator"),
        reason: key("destination-confirmed"),
    };
    let mut wrong = request.clone();
    wrong.hold_generation += 1;
    assert!(matches!(
        store.reconcile_preview_once(&wrong),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let record = store.reconcile_preview_once(&request).unwrap();
    assert_eq!(record.value, ReturnValue::Integer(42));
    assert!(record.replacement.is_none());
    assert_eq!(store.reconcile_preview_once(&request).unwrap(), record);
    assert_eq!(
        store.lookup_once_reconciliation(&day0.id).unwrap().unwrap(),
        record
    );
    let evidence = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_catalog_invocation(&day0.id)
        .unwrap()
        .unwrap();
    assert_eq!(evidence.accepted, Some(record.receipt.clone()));
    assert!(evidence.recovery_hold.is_none());
    // Reconciliation keeps the admission: no schedule repeats day 0.
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Accepted)
    );
    let again = register(&mut store, "daily-again", &calendar, &cut);
    let again0 = again.admitted(&mut store, 0);
    store
        .bind_scheduled_once(&again0, &writes(0, false))
        .unwrap();
    assert!(store.claim(&again0.id, &worker, 60_000).unwrap().is_none());
    // The settled original admits its successor.
    let day1 = daily.admitted(&mut store, 1);
    store.bind_scheduled_once(&day1, &writes(1, false)).unwrap();
    // Day 1 was already admitted once through the backfill schedule.
    assert!(store.claim(&day1.id, &worker, 60_000).unwrap().is_none());
    store.deactivate().unwrap();
    SqliteTaskStore::restore_inactive(&path, &scratch.0.join("restored")).unwrap();
}

#[test]
fn release_without_repeat_settles_the_occurrence_and_keeps_its_admission() {
    let scratch = scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let (calendar, cut) = (calendar(), cut());
    let daily = register(&mut store, "daily-load", &calendar, &cut);
    let day0 = daily.admitted(&mut store, 0);
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    let fence = store
        .claim(&day0.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    expire(&path, &fence, &mut store);
    assert_eq!(daily.admit(&mut store, 1), ScheduleAdmission::Waiting);
    let (attempt, generation) = hold_generation(&store, &day0.id);
    store
        .release_without_repeat(&ExclusionReleaseSelection {
            authority: store.deployment().clone(),
            invocation: day0.id.clone(),
            attempt: key(&attempt),
            hold_generation: generation,
            actor: key("operator"),
            reason: key("effects-assessed"),
        })
        .unwrap();
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Released)
    );
    assert!(store.claim(&day0.id, &worker, 60_000).unwrap().is_none());
    let day1 = daily.admitted(&mut store, 1);
    store.bind_scheduled_once(&day1, &writes(1, false)).unwrap();
    let fence = store
        .claim(&day1.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    complete(&mut store, fence, 1);
    let rerun = register(&mut store, "daily-rerun", &calendar, &cut);
    let rerun0 = rerun.admitted(&mut store, 0);
    store
        .bind_scheduled_once(&rerun0, &writes(0, false))
        .unwrap();
    assert!(store.claim(&rerun0.id, &worker, 60_000).unwrap().is_none());
    // A released hold cannot then be reconciled as if it were still live.
    assert!(matches!(
        store.reconcile_preview_once(&OnceReconcileRequest {
            authority: store.deployment().clone(),
            invocation: day0.id.clone(),
            attempt,
            hold_generation: generation,
            value: ReturnValue::Null,
            actor: key("operator"),
            reason: key("late"),
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store.deactivate().unwrap();
    SqliteTaskStore::restore_inactive(&path, &scratch.0.join("restored")).unwrap();
}

#[test]
fn deliberate_repeat_runs_one_fenced_replacement_and_the_original_adopts_it() {
    let scratch = scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let (calendar, cut) = (calendar(), cut());
    let daily = register(&mut store, "daily-load", &calendar, &cut);
    let day0 = daily.admitted(&mut store, 0);
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    let fence = store
        .claim(&day0.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    expire(&path, &fence, &mut store);
    assert!(
        store
            .pending_scheduled_once_repeat(&day0.id)
            .unwrap()
            .is_none()
    );
    let replacement = scheduled_replacement_id(&day0.id).unwrap();
    assert_eq!(once_replacement_id(&day0.id), replacement);
    assert!(replacement.run.starts_with("trigger-repeat-v1:sha256:"));
    let decision = OnceRecoveryRequest {
        authority: store.deployment().clone(),
        original: store.inspect_hold(&day0.id).unwrap().unwrap(),
        replacement: replacement.clone(),
        actor: key("operator"),
        reason: key("destination-absent"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    };
    // Any other replacement identity is refused for a scheduled original.
    let mut crossed = decision.clone();
    crossed.replacement.run = "local-preview-repeat-v1".into();
    assert!(store.record_once_recovery(&crossed).is_err());
    assert!(store.record_once_recovery(&decision).unwrap());
    assert!(!store.record_once_recovery(&decision).unwrap());
    assert_eq!(
        store.pending_scheduled_once_repeat(&day0.id).unwrap(),
        Some(decision.clone())
    );
    // Recording reserves and dispatches nothing; the successor still waits.
    assert_eq!(daily.admit(&mut store, 1), ScheduleAdmission::Waiting);
    let fence = store
        .reserve_once_recovery(&decision, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(fence.invocation, replacement);
    assert!(
        store
            .reserve_once_recovery(&decision, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .pending_scheduled_once_repeat(&day0.id)
            .unwrap()
            .is_none()
    );
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    complete(&mut store, fence, 11);
    let record = store.lookup_once_reconciliation(&day0.id).unwrap().unwrap();
    assert_eq!(record.value, ReturnValue::Integer(11));
    assert_eq!(
        record.replacement.unwrap().completion.fence.invocation,
        replacement
    );
    let evidence = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_catalog_invocation(&day0.id)
        .unwrap()
        .unwrap();
    assert_eq!(evidence.accepted, Some(record.receipt));
    assert_eq!(
        retained(&store, &writes(0, false)),
        (day0.id.clone(), RetainedOnceState::Accepted)
    );
    let day1 = daily.admitted(&mut store, 1);
    store.bind_scheduled_once(&day1, &writes(1, false)).unwrap();
    assert!(store.claim(&day1.id, &worker, 60_000).unwrap().is_some());
    store.deactivate().unwrap();
    SqliteTaskStore::restore_inactive(&path, &scratch.0.join("restored")).unwrap();
}

#[test]
fn never_claimed_root_refused_by_another_once_admission_cancels_before_dispatch() {
    let scratch = scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let (calendar, cut) = (calendar(), cut());
    let daily = register(&mut store, "daily-load", &calendar, &cut);
    let other = register(&mut store, "daily-other", &calendar, &cut);
    // The daily schedule admits day 0 before the other schedule's day 0
    // claims the same scope and is accepted.
    let day0 = daily.admitted(&mut store, 0);
    let other0 = other.admitted(&mut store, 0);
    store
        .bind_scheduled_once(&other0, &writes(0, false))
        .unwrap();
    let fence = store
        .claim(&other0.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    complete(&mut store, fence, 3);
    let conflict = |result: Result<ScheduledOnceScope, CommandError>| {
        assert!(
            matches!(result, Err(CommandError::Rejected(Rejection::Conflict))),
            "{result:?}"
        );
    };
    // An unbound root cannot be cancelled on this route.
    conflict(store.cancel_scheduled_once_conflict(&day0, &writes(0, false)));
    store.bind_scheduled_once(&day0, &writes(0, false)).unwrap();
    assert!(store.claim(&day0.id, &worker, 60_000).unwrap().is_none());
    // The never-claimed root keeps its schedule's slot closed.
    assert_eq!(daily.admit(&mut store, 1), ScheduleAdmission::Waiting);
    // A scope set other than the bound declaration is refused.
    conflict(store.cancel_scheduled_once_conflict(&day0, &writes(0, true)));
    let mut crossed = day0.clone();
    crossed.inputs = blob_digest(b"other inputs");
    conflict(store.cancel_scheduled_once_conflict(&crossed, &writes(0, false)));
    assert!(!store.scheduled_root_cancelled(&day0.id).unwrap());
    let blocker = store
        .cancel_scheduled_once_conflict(&day0, &writes(0, false))
        .unwrap();
    assert!(matches!(
        &blocker,
        ScheduledOnceScope::Retained { invocation, state: RetainedOnceState::Accepted, .. }
            if invocation == &other0.id
    ));
    // Exact replay reports the same blocker; nothing can claim the root.
    assert_eq!(
        store
            .cancel_scheduled_once_conflict(&day0, &writes(0, false))
            .unwrap(),
        blocker
    );
    assert!(store.scheduled_root_cancelled(&day0.id).unwrap());
    assert!(store.claim(&day0.id, &worker, 60_000).unwrap().is_none());
    let evidence = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_catalog_invocation(&day0.id)
        .unwrap()
        .unwrap();
    assert!(evidence.accepted.is_none() && evidence.recovery_hold.is_none());
    // The cancelled occurrence settles its slot; the next day is admitted
    // and its open scope is not cancellable.
    let day1 = daily.admitted(&mut store, 1);
    store.bind_scheduled_once(&day1, &writes(1, false)).unwrap();
    conflict(store.cancel_scheduled_once_conflict(&day1, &writes(1, false)));
    let fence = store
        .claim(&day1.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    // A root retaining its own scope, here held after a lost lease, is
    // never cancelled through this route.
    expire(&path, &fence, &mut store);
    conflict(store.cancel_scheduled_once_conflict(&day1, &writes(1, false)));
    assert_eq!(
        retained(&store, &writes(1, false)),
        (day1.id.clone(), RetainedOnceState::Held)
    );
    store.deactivate().unwrap();
    SqliteTaskStore::restore_inactive(&path, &scratch.0.join("restored")).unwrap();
}
