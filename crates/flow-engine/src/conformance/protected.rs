//! Scopes, once admissions, holds and resolution on every backend.
//!
//! These cases carry the meaning of the protected-path tests of the
//! route-based stores over to the engine: `write_scope/tests.rs` and
//! `protected/tests.rs` of `flow-store`, `once_admission_*`,
//! `once_only_cases_*`, `once_recovery_*`, `once_operator_sqlite`,
//! `protected_consumption_*` and `once_completion_provenance`. Each case
//! names the old tests it replaces.

use super::*;
use flow_store_api::{
    HoldReason, HoldState, OnceState, ReservationState, ResolutionAction, ScopeKey, ScopeKind,
};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "overlapping_write_scopes_arbitrate_across_runs",
            scopes_arbitrate,
        ),
        (
            "lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it",
            lease_loss_holds,
        ),
        (
            "completed_once_target_is_not_repeated_under_any_policy_order",
            completed_once,
        ),
        (
            "exclusion_release_does_not_start_a_repeat_and_authorisation_is_separate",
            release_then_repeat,
        ),
        (
            "established_non_start_returns_to_eligible_and_voids_the_admission",
            non_start,
        ),
        (
            "authorised_repeat_is_consumed_once_and_keeps_exclusion",
            repeat_once,
        ),
        (
            "reconciliation_accepts_the_retained_result_without_repeating",
            reconcile_completion,
        ),
        (
            "abandon_stops_future_work_and_keeps_unresolved_protection",
            abandon,
        ),
        (
            "once_failure_holds_unless_the_body_never_started",
            once_failure,
        ),
        (
            "cancellation_and_retry_safe_loss_decide_scopes_truthfully",
            cancel_and_retry_safe,
        ),
        ("plan_validation_refuses_conflicting_protection", validation),
        (
            "resolution_survives_unknown_commits_and_a_new_incarnation",
            resolution_durability,
        ),
    ]
}

pub(super) fn asset(name: &str, partition: Option<&str>) -> WriteScope {
    WriteScope::asset(name, partition)
}

pub(super) fn scoped(name: &str, mut writes: Vec<WriteScope>, once: bool) -> TaskSpec {
    writes.sort();
    TaskSpec {
        writes,
        once,
        ..task(name)
    }
}

pub(super) fn evidence() -> Option<String> {
    Some(blob_digest(b"assessment"))
}

pub(super) fn resolution(id: &InvocationId, epoch: i64, action: Resolve) -> ResolveRequest {
    let evidence = match action {
        Resolve::AuthoriseRepeat { .. } | Resolve::Abandon => None,
        _ => evidence(),
    };
    ResolveRequest {
        id: id.clone(),
        epoch,
        actor: "operator".into(),
        explanation: "assessed".into(),
        evidence,
        action,
    }
}

pub(super) fn repeat() -> Resolve {
    Resolve::AuthoriseRepeat {
        risk: REPEAT_RISK.into(),
    }
}

/// Admit, lose the lease and recover to `held`. Returns the lost admission.
pub(super) fn lose<B: Backend>(
    h: &Harness<B>,
    e: &mut E<B>,
    worker: &str,
    id: &InvocationId,
) -> Admission {
    let admission = admit(e, worker, id);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(id).unwrap(), Recovery::Held);
    admission
}

fn reserved(verdict: &Verdict, by: &str, held: bool) -> bool {
    matches!(verdict, Verdict::Wait(Wait::ScopeReserved { task, held: h, .. })
        if task == by && *h == held)
}

fn once_admitted(verdict: &Verdict, by: &InvocationId) -> bool {
    matches!(verdict, Verdict::Wait(Wait::OnceAdmitted { run, task, .. })
        if *run == by.run && *task == by.task)
}

fn open_holds<S: Store>(e: &mut Engine<S>) -> Vec<(String, i64)> {
    e.holds(None, 100)
        .unwrap()
        .into_iter()
        .map(|hold| (hold.task, hold.epoch))
        .collect()
}

// write_scope/tests.rs `overlapping_claims_arbitrate_and_loss_survives_restore`
// and `release_is_atomic_and_failure_retains_the_next_reservation`;
// protected/tests.rs `protected_keys_arbitrate_across_runs_...`;
// once_admission `competing_once_claims_cannot_both_reserve_whole_and_slice`.
fn scopes_arbitrate<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut flaky = scoped("slice-b", vec![asset("wh:orders", Some("d2"))], false);
    flaky.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    let plan = plan_of(vec![
        scoped(
            "resource",
            vec![WriteScope::resource("warehouse"), asset("wh:audit", None)],
            false,
        ),
        scoped("slice-a", vec![asset("wh:orders", Some("d1"))], false),
        flaky,
        scoped("whole", vec![asset("wh:orders", None)], false),
    ]);
    let one = e.submit(&plan, &request("one")).unwrap();
    let two = e.submit(&plan, &request("two")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();

    // Disjoint slices run together; the whole asset overlaps both.
    let a = admit(&mut e, &worker, &id(&one, "slice-a"));
    let b = admit(&mut e, &worker, &id(&one, "slice-b"));
    let whole = id(&one, "whole");
    assert!(claim(&mut e, &worker, &whole).is_none());
    let explained = e.explain(&whole, &worker).unwrap().unwrap();
    let (guard, verdict) = explained
        .guards
        .iter()
        .find(|(_, verdict)| *verdict != Verdict::Admit)
        .unwrap();
    assert_eq!(*guard, "10 write scopes");
    assert!(reserved(verdict, "slice-a", false), "{verdict:?}");
    // The same slice of another run waits too: exclusion is deployment-wide.
    assert!(reserved(
        &verdict_of(&mut e, &id(&two, "slice-a"), &worker),
        "slice-a",
        false
    ));
    assert!(claim(&mut e, &worker, &id(&two, "slice-a")).is_none());

    // An accepted outcome releases, success or failure.
    e.complete(&succeed(&a, "a-1")).unwrap();
    assert!(reserved(
        &verdict_of(&mut e, &whole, &worker),
        "slice-b",
        false
    ));
    let other_a = admit(&mut e, &worker, &id(&two, "slice-a"));
    e.complete(&succeed(&other_a, "a-2")).unwrap();
    let mut failed = fail(&b, "b-1", "boom");
    failed.status = Status::Failed {
        class: "boom".into(),
        body_started: BodyStarted::No,
        retry_after_ms: None,
    };
    e.complete(&failed).unwrap();
    assert_eq!(
        state(&mut e, &id(&one, "slice-b")),
        InvocationState::RetryWait
    );
    // A scheduled retry holds nothing while it waits; whoever is admitted
    // first takes the scope and the retry then waits its turn.
    h.controls.advance(DELAY + SLACK);
    let whole_admission = admit(&mut e, &worker, &whole);
    assert!(reserved(
        &verdict_of(&mut e, &id(&one, "slice-b"), &worker),
        "whole",
        false
    ));
    assert!(claim(&mut e, &worker, &id(&one, "slice-b")).is_none());
    e.complete(&succeed(&whole_admission, "whole-1")).unwrap();
    let retried = admit(&mut e, &worker, &id(&one, "slice-b"));
    assert_eq!(retried.fence.epoch, 2);
    e.complete(&succeed(&retried, "b-2")).unwrap();

    // A resource key and a second scope of the same task are taken together.
    let resource = admit(&mut e, &worker, &id(&one, "resource"));
    assert!(reserved(
        &verdict_of(&mut e, &id(&two, "resource"), &worker),
        "resource",
        false
    ));
    // Discovery passes over the blocked candidate instead of stopping at it.
    let next = e.claim(&worker, &Selector::default(), LEASE).unwrap();
    assert_ne!(
        next.as_ref().map(|a| a.fence.invocation.task.as_str()),
        Some("resource")
    );
    e.complete(&succeed(&resource, "resource-1")).unwrap();
    let second = admit(&mut e, &worker, &id(&two, "resource"));
    e.complete(&succeed(&second, "resource-2")).unwrap();
}

fn verdict_of<S: Store>(e: &mut Engine<S>, id: &InvocationId, worker: &str) -> Verdict {
    verdict(e, id, worker)
}

fn export_plan(partition: &str) -> PlanSpec {
    plan_of(vec![scoped(
        "export",
        vec![asset("wh:orders", Some(partition))],
        true,
    )])
}

// once_only_cases `lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it`
// (SQLite and PostgreSQL), `lease_loss_held_scope_survives_server_restart`,
// protected_consumption `planned_gated_task_keeps_uncertain_effect_held_across_fresh_runs`.
fn lease_loss_holds<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let first = e.submit(&export_plan("d1"), &request("first")).unwrap();
    let export = id(&first, "export");
    let worker = e.register_worker("lost", "host").unwrap();
    let lost = lose(h, &mut e, &worker, &export);
    drop(e);

    // A restarted process and a different worker see the same hold.
    let mut e = h.engine();
    let replacement = e.register_worker("replacement", "other-host").unwrap();
    let holds = e.holds(None, 10).unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(
        (
            holds[0].run.as_str(),
            holds[0].task.as_str(),
            holds[0].epoch
        ),
        ("first", "export", 1)
    );
    assert_eq!(holds[0].reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!((holds[0].state, &holds[0].commit), (HoldState::Open, &None));
    let view = e.hold(&export, None).unwrap().unwrap();
    assert_eq!(view.invocation.state, InvocationState::Held);
    assert_eq!(view.detail.reservations.len(), 1);
    assert_eq!(view.detail.reservations[0].state, ReservationState::Held);
    assert_eq!(view.detail.reservations[0].generation, 1);
    assert_eq!(view.scopes.once.len(), 1);
    assert_eq!(view.scopes.once[0].state, OnceState::Admitted);
    assert_eq!(
        (view.scopes.once[0].run.as_str(), view.scopes.once[0].epoch),
        ("first", 1)
    );
    assert!(view.detail.resolutions.is_empty());

    // No worker, old or new, is dispatched the held operation again.
    for worker in [&worker, &replacement] {
        assert!(claim(&mut e, worker, &export).is_none());
        assert!(
            e.claim(worker, &Selector::default(), LEASE)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        verdict(&mut e, &export, &replacement),
        Verdict::Wait(Wait::State(InvocationState::Held))
    );
    rejected(e.complete(&succeed(&lost, "late")), Rejection::Stale);
    assert_eq!(e.recover_expired(&export).unwrap(), Recovery::Held);
    assert_eq!(open_holds(&mut e), [("export".to_owned(), 1)]);

    // A new run, a backfill of the whole asset and an edited non-once
    // writer of the partition all stay blocked by the held scope.
    let second = e.submit(&export_plan("d1"), &request("second")).unwrap();
    let whole = plan_of(vec![scoped(
        "backfill",
        vec![asset("wh:orders", None)],
        false,
    )]);
    let backfill = e.submit(&whole, &request("backfill")).unwrap();
    let edited = plan_of(vec![scoped(
        "export",
        vec![asset("wh:orders", Some("d1"))],
        false,
    )]);
    let edited = e.submit(&edited, &request("edited")).unwrap();
    for blocked in [
        id(&second, "export"),
        id(&backfill, "backfill"),
        id(&edited, "export"),
    ] {
        assert!(claim(&mut e, &replacement, &blocked).is_none());
        let verdict = verdict(&mut e, &blocked, &replacement);
        assert!(reserved(&verdict, "export", true), "{verdict:?}");
    }
    // A different partition is a different logical operation.
    let other = e.submit(&export_plan("d2"), &request("other-day")).unwrap();
    let admitted = admit(&mut e, &replacement, &id(&other, "export"));
    e.complete(&succeed(&admitted, "d2-1")).unwrap();
    assert_eq!(state(&mut e, &export), InvocationState::Held);
}

// once_only_cases `completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy`,
// once_admission `once_route_and_retained_overlap_apply_across_policy_changes_in_both_orders`
// and `revised_membership_keeps_the_retained_partition_guard`.
fn completed_once<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let first = e.submit(&export_plan("d1"), &request("first")).unwrap();
    let export = id(&first, "export");
    let done = admit(&mut e, &worker, &export);
    e.complete(&succeed(&done, "export-1")).unwrap();
    assert!(e.holds(None, 10).unwrap().is_empty());

    // The same target requested again: the retained admission forbids it,
    // whatever policy the new request declares.
    let again = e.submit(&export_plan("d1"), &request("again")).unwrap();
    let plain = plan_of(vec![scoped(
        "rewrite",
        vec![asset("wh:orders", Some("d1"))],
        false,
    )]);
    let plain = e.submit(&plain, &request("plain")).unwrap();
    let whole = plan_of(vec![scoped(
        "backfill",
        vec![asset("wh:orders", None)],
        true,
    )]);
    let whole = e.submit(&whole, &request("whole")).unwrap();
    for blocked in [
        id(&again, "export"),
        id(&plain, "rewrite"),
        id(&whole, "backfill"),
    ] {
        assert!(claim(&mut e, &worker, &blocked).is_none());
        let explained = e.explain(&blocked, &worker).unwrap().unwrap();
        let (guard, verdict) = explained
            .guards
            .iter()
            .find(|(_, verdict)| *verdict != Verdict::Admit)
            .unwrap();
        assert_eq!(*guard, "12 once admission");
        assert!(once_admitted(verdict, &export), "{verdict:?}");
    }
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );

    // The other order: an ordinary writer first leaves no admission, so a
    // later once-only operation runs, and then forbids the ordinary one.
    let ordinary = plan_of(vec![scoped("audit", vec![asset("wh:audit", None)], false)]);
    let protected = plan_of(vec![scoped("audit", vec![asset("wh:audit", None)], true)]);
    let run = e.submit(&ordinary, &request("audit-1")).unwrap();
    let a = admit(&mut e, &worker, &id(&run, "audit"));
    e.complete(&succeed(&a, "audit-1")).unwrap();
    let run = e.submit(&protected, &request("audit-2")).unwrap();
    let owner = id(&run, "audit");
    let a = admit(&mut e, &worker, &owner);
    e.complete(&succeed(&a, "audit-2")).unwrap();
    let run = e.submit(&ordinary, &request("audit-3")).unwrap();
    assert!(once_admitted(
        &verdict(&mut e, &id(&run, "audit"), &worker),
        &owner
    ));

    // A new logical operation follows its own policy.
    let next = e.submit(&export_plan("d2"), &request("next-day")).unwrap();
    let admitted = admit(&mut e, &worker, &id(&next, "export"));
    e.complete(&succeed(&admitted, "export-2")).unwrap();
}

// once_only_cases `exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate`,
// once_admission `assessed_release_unblocks_resource_but_does_not_refund_once_admission`,
// protected_outputs `required_outputs_hold_and_release_together_without_allowing_a_repeat`.
fn release_then_repeat<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let protected = plan_of(vec![scoped(
        "export",
        vec![
            asset("wh:orders", Some("d1")),
            WriteScope::resource("warehouse"),
        ],
        true,
    )]);
    let first = e.submit(&protected, &request("first")).unwrap();
    let export = id(&first, "export");
    let load = plan_of(vec![scoped(
        "load",
        vec![WriteScope::resource("warehouse")],
        false,
    )]);
    let load = e.submit(&load, &request("load")).unwrap();
    let load = id(&load, "load");
    let queued = e.submit(&protected, &request("queued")).unwrap();
    let queued = id(&queued, "export");
    lose(h, &mut e, &worker, &export);
    assert!(reserved(&verdict(&mut e, &load, &worker), "export", true));

    // A release asserts that work stopped: it needs evidence.
    let mut release = resolution(&export, 1, Resolve::ReleaseExclusion);
    release.evidence = None;
    rejected(e.resolve(&release), Rejection::Invalid);
    let release = resolution(&export, 1, Resolve::ReleaseExclusion);
    let recorded = e.resolve(&release).unwrap();
    assert!(!recorded.replayed);
    assert_eq!(recorded.record.action, ResolutionAction::ReleaseExclusion);
    let scopes: serde_json::Value = serde_json::from_str(&recorded.record.scopes).unwrap();
    assert_eq!(scopes.as_array().unwrap().len(), 2);
    assert!(
        scopes
            .as_array()
            .unwrap()
            .iter()
            .all(|scope| scope["generation"] == 2)
    );
    // The identical request replays its record; a different one conflicts.
    let replay = e.resolve(&release).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.record, recorded.record);
    let mut different = release.clone();
    different.explanation = "another".into();
    rejected(e.resolve(&different), Rejection::Conflict);

    // The resource is free. Nothing else moved: the held operation stays
    // held, is not dispatched, and its admission still forbids the target.
    let admitted = admit(&mut e, &worker, &load);
    e.complete(&succeed(&admitted, "load-1")).unwrap();
    assert_eq!(state(&mut e, &export), InvocationState::Held);
    assert!(claim(&mut e, &worker, &export).is_none());
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(open_holds(&mut e), [("export".to_owned(), 1)]);
    assert!(once_admitted(&verdict(&mut e, &queued, &worker), &export));

    // Repeat permission is a separate recorded action with an explicit risk.
    let wrong = Resolve::AuthoriseRepeat {
        risk: "fine".into(),
    };
    rejected(
        e.resolve(&resolution(&export, 1, wrong)),
        Rejection::Invalid,
    );
    assert_eq!(state(&mut e, &export), InvocationState::Held);
    let authorised = e.resolve(&resolution(&export, 1, repeat())).unwrap();
    assert_eq!(authorised.record.action, ResolutionAction::AuthoriseRepeat);
    assert_eq!(row(&mut e, &export).state, InvocationState::Ready);
    assert!(e.holds(None, 10).unwrap().is_empty());
    // The permission belongs to the held operation, not to the queued one.
    assert!(once_admitted(&verdict(&mut e, &queued, &worker), &export));
    let repeated = admit(&mut e, &worker, &export);
    assert_eq!(repeated.fence.epoch, 3);
    e.complete(&succeed(&repeated, "export-2")).unwrap();
    assert_eq!(state(&mut e, &export), InvocationState::Succeeded);
    assert!(once_admitted(&verdict(&mut e, &queued, &worker), &export));
    let view = e.hold(&export, Some(1)).unwrap().unwrap();
    assert_eq!(view.detail.hold.state, HoldState::Closed);
    assert_eq!(view.detail.resolutions.len(), 2);
    assert_eq!(view.scopes.once[0].state, OnceState::Completed);
}

// once_operator `sealed_non_start_operator_grant_records_without_releasing_exclusion`,
// protected_consumption `non_start_replacement_claim_transfers_exclusion_once_without_a_dispatch_grant`,
// once_recovery `both_recovery_actions_are_exact_audits_...`.
fn non_start<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        scoped("export", vec![asset("wh:orders", Some("d1"))], true),
        scoped("post", vec![asset("wh:orders", Some("d2"))], true),
    ]);
    let run = e.submit(&plan, &request("first")).unwrap();
    let (export, post) = (id(&run, "export"), id(&run, "post"));
    lose(h, &mut e, &worker, &export);

    let mut bare = resolution(&export, 1, Resolve::EstablishedNonStart);
    bare.evidence = None;
    rejected(e.resolve(&bare), Rejection::Invalid);
    // A hold that does not exist is stale, at any epoch.
    rejected(
        e.resolve(&resolution(&export, 2, Resolve::EstablishedNonStart)),
        Rejection::Stale,
    );
    rejected(
        e.resolve(&resolution(&post, 1, Resolve::EstablishedNonStart)),
        Rejection::Stale,
    );
    let request = resolution(&export, 1, Resolve::EstablishedNonStart);
    let recorded = e.resolve(&request).unwrap();
    assert!(!recorded.replayed);
    assert!(e.resolve(&request).unwrap().replayed);
    let now = row(&mut e, &export);
    assert_eq!((now.state, now.epoch), (InvocationState::Ready, 2));
    let view = e.hold(&export, Some(1)).unwrap().unwrap();
    assert_eq!(view.detail.hold.state, HoldState::Closed);
    assert_eq!(
        view.detail.reservations[0].state,
        ReservationState::Released
    );
    assert_eq!(view.scopes.once[0].state, OnceState::Void);
    assert!(e.holds(None, 10).unwrap().is_empty());
    // Other actions on the closed hold are stale; it decides nothing now.
    rejected(
        e.resolve(&resolution(&export, 1, repeat())),
        Rejection::Stale,
    );
    rejected(
        e.resolve(&resolution(&export, 1, Resolve::Abandon)),
        Rejection::Stale,
    );
    let again = admit(&mut e, &worker, &export);
    assert_eq!(again.fence.epoch, 3);
    e.complete(&succeed(&again, "export-1")).unwrap();

    // An accepted failure that reported a started body contradicts it.
    let started = admit(&mut e, &worker, &post);
    e.complete(&fail(&started, "post-1", "boom")).unwrap();
    assert_eq!(state(&mut e, &post), InvocationState::Held);
    rejected(
        e.resolve(&resolution(&post, 1, Resolve::EstablishedNonStart)),
        Rejection::Conflict,
    );
    assert_eq!(state(&mut e, &post), InvocationState::Held);
    let kinds: Vec<_> = e
        .events(10)
        .unwrap()
        .into_iter()
        .map(|event| (event.task, event.epoch, event.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            ("export".to_owned(), 1, EventKind::Held),
            ("export".to_owned(), 1, EventKind::Recovered),
            ("export".to_owned(), 3, EventKind::Succeeded),
            ("post".to_owned(), 1, EventKind::Held),
        ]
    );
}

// once_recovery `exact_once_recovery_transfers_exclusion_once_and_requires_separate_authorization`,
// once_operator `deliberate_repeat_operator_grant_records_without_releasing_exclusion`,
// protected_consumption `repeat_operator_grant_records_only_the_exact_held_replacement`.
fn repeat_once<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let first = e.submit(&export_plan("d1"), &request("first")).unwrap();
    let export = id(&first, "export");
    let backfill = plan_of(vec![scoped(
        "backfill",
        vec![asset("wh:orders", None)],
        false,
    )]);
    let backfill = e.submit(&backfill, &request("backfill")).unwrap();
    let backfill = id(&backfill, "backfill");
    lose(h, &mut e, &worker, &export);

    e.resolve(&resolution(&export, 1, repeat())).unwrap();
    // The exclusion moved with the authorisation: only the repeat takes it.
    assert_eq!(row(&mut e, &export).epoch, 2);
    assert!(reserved(
        &verdict(&mut e, &backfill, &worker),
        "export",
        true
    ));
    assert!(claim(&mut e, &worker, &backfill).is_none());
    // A replayed authorisation grants nothing more.
    assert!(
        e.resolve(&resolution(&export, 1, repeat()))
            .unwrap()
            .replayed
    );
    let second = admit(&mut e, &worker, &export);
    assert_eq!(second.fence.epoch, 3);
    assert!(reserved(
        &verdict(&mut e, &backfill, &worker),
        "export",
        false
    ));

    // The permission was for one dispatch. Losing that one holds again.
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&export).unwrap(), Recovery::Held);
    assert_eq!(open_holds(&mut e), [("export".to_owned(), 3)]);
    assert!(claim(&mut e, &worker, &export).is_none());
    assert!(
        e.resolve(&resolution(&export, 1, repeat()))
            .unwrap()
            .replayed
    );
    assert_eq!(state(&mut e, &export), InvocationState::Held);
    assert!(claim(&mut e, &worker, &export).is_none());
    let view = e.hold(&export, None).unwrap().unwrap();
    assert_eq!(view.detail.hold.epoch, 3);
    assert!(!view.scopes.once[0].repeat_authorised);

    let third = e.resolve(&resolution(&export, 3, repeat())).unwrap();
    assert!(!third.replayed);
    let last = admit(&mut e, &worker, &export);
    assert_eq!(last.fence.epoch, 5);
    e.complete(&succeed(&last, "export-1")).unwrap();
    // The scope is free, and the completed admission is history that still
    // forbids the overlapping backfill.
    assert!(once_admitted(&verdict(&mut e, &backfill, &worker), &export));
}

// protected_consumption `held_lookup_finds_original_receipt_without_accepting_or_reapplying`
// and `operator_reconciliation_requires_session_and_exact_scope_authority`;
// `once_completion_provenance.rs`.
fn reconcile_completion<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        after("child", TriggerRule::AllSuccess, &["export"]),
        scoped("export", vec![asset("wh:orders", Some("d1"))], true),
    ]);
    let run = e.submit(&plan, &request("first")).unwrap();
    let (export, child) = (id(&run, "export"), id(&run, "child"));
    let lost = lose(h, &mut e, &worker, &export);
    // The worker finished and kept its result, but its fence is stale.
    let retained = succeed(&lost, "export-1");
    rejected(e.complete(&retained), Rejection::Stale);
    assert_eq!(e.lookup("export-1").unwrap(), None);

    let reconcile = |envelope: &Envelope| {
        resolution(
            &export,
            1,
            Resolve::ReconcileCompletion(Box::new(envelope.clone())),
        )
    };
    let mut other_epoch = retained.clone();
    other_epoch.fence.epoch = 2;
    rejected(e.resolve(&reconcile(&other_epoch)), Rejection::Conflict);
    let mut other_worker = retained.clone();
    other_worker.fence.worker_incarnation = e.register_worker("other", "host").unwrap();
    rejected(e.resolve(&reconcile(&other_worker)), Rejection::Conflict);
    rejected(
        e.resolve(&reconcile(&fail(&lost, "export-1", "boom"))),
        Rejection::Conflict,
    );
    let mut undeclared = retained.clone();
    undeclared.outputs.clear();
    rejected(e.resolve(&reconcile(&undeclared)), Rejection::Conflict);
    let mut bare = reconcile(&retained);
    bare.evidence = None;
    rejected(e.resolve(&bare), Rejection::Invalid);
    assert_eq!(state(&mut e, &export), InvocationState::Held);
    assert_eq!(state(&mut e, &child), InvocationState::Waiting);
    // The hold shows the held dispatch's attempt: its fence is the one a
    // reconciled result must carry.
    let shown = e.hold(&export, None).unwrap().unwrap().attempt.unwrap();
    assert_eq!(shown.fence(&e.deployment().namespace), lost.fence);

    let recorded = e.resolve(&reconcile(&retained)).unwrap();
    assert_eq!(recorded.record.commit.as_deref(), Some("export-1"));
    assert!(e.resolve(&reconcile(&retained)).unwrap().replayed);
    let mut different = retained.clone();
    different.outputs[0].value = Value::Inline(b"1".to_vec());
    rejected(e.resolve(&reconcile(&different)), Rejection::Conflict);
    // Accepted exactly as a live completion would have been, without a
    // second dispatch.
    let accepted = row(&mut e, &export);
    assert_eq!(
        (accepted.state, accepted.epoch),
        (InvocationState::Succeeded, 1)
    );
    assert_eq!(
        e.lookup("export-1").unwrap().unwrap().completion,
        retained.completion()
    );
    assert_eq!(e.outputs("export-1").unwrap().len(), 1);
    assert_eq!(
        e.complete(&retained).unwrap().completion,
        retained.completion()
    );
    drain(&mut e);
    let dependant = admit(&mut e, &worker, &child);
    assert_eq!(
        dependant.inputs[0]
            .evidence
            .as_ref()
            .map(|e| e.commit.as_str()),
        Some("export-1")
    );
    assert!(e.holds(None, 10).unwrap().is_empty());
    let view = e.hold(&export, None).unwrap().unwrap();
    assert_eq!(view.scopes.once[0].state, OnceState::Completed);
    assert_eq!(
        view.detail.reservations[0].state,
        ReservationState::Released
    );
    // ... and keeps showing it, now settled, so a replay reads one fence.
    let settled = view.attempt.unwrap();
    assert_eq!((settled.epoch, settled.state), (1, AttemptState::Succeeded));
    let again = e.submit(&export_plan("d1"), &request("again")).unwrap();
    assert!(once_admitted(
        &verdict(&mut e, &id(&again, "export"), &worker),
        &export
    ));
}

// once_recovery `abandoned_hold_cannot_get_its_first_recovery_audit` and
// `released_hold_cannot_get_its_first_recovery_audit`;
// protected_consumption `held_resolution_peer_binds_full_grant_and_keeps_exclusion`.
fn abandon<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        after("child", TriggerRule::AllSuccess, &["export"]),
        scoped(
            "export",
            vec![
                asset("wh:orders", Some("d1")),
                WriteScope::resource("warehouse"),
            ],
            true,
        ),
        task("plain"),
    ]);
    let run = e.submit(&plan, &request("first")).unwrap();
    let (export, child, plain) = (id(&run, "export"), id(&run, "child"), id(&run, "plain"));
    let load = plan_of(vec![scoped(
        "load",
        vec![WriteScope::resource("warehouse")],
        false,
    )]);
    let load = e.submit(&load, &request("load")).unwrap();
    let load = id(&load, "load");
    let lost = lose(h, &mut e, &worker, &export);
    lose(h, &mut e, &worker, &plain);
    assert_eq!(
        open_holds(&mut e),
        [("export".to_owned(), 1), ("plain".to_owned(), 1)]
    );
    assert_eq!(e.holds(None, 1).unwrap().len(), 1);
    let after_first = ("first".to_owned(), "export".to_owned(), 1);
    assert_eq!(e.holds(Some(&after_first), 10).unwrap()[0].task, "plain");

    // A hold without scopes has no exclusion to release; abandoning it ends it.
    rejected(
        e.resolve(&resolution(&plain, 1, Resolve::ReleaseExclusion)),
        Rejection::Conflict,
    );
    e.resolve(&resolution(&plain, 1, Resolve::Abandon)).unwrap();
    assert_eq!(state(&mut e, &plain), InvocationState::Cancelled);
    assert_eq!(open_holds(&mut e), [("export".to_owned(), 1)]);

    let abandoned = e
        .resolve(&resolution(&export, 1, Resolve::Abandon))
        .unwrap();
    assert!(!abandoned.replayed);
    assert_eq!(state(&mut e, &export), InvocationState::Cancelled);
    drain(&mut e);
    assert!(state(&mut e, &child).is_terminal());
    assert!(claim(&mut e, &worker, &child).is_none());
    // Future work stopped; what is unresolved stays protected and listed.
    assert_eq!(open_holds(&mut e), [("export".to_owned(), 1)]);
    assert!(reserved(&verdict(&mut e, &load, &worker), "export", true));
    for vetoed in [
        Resolve::EstablishedNonStart,
        repeat(),
        Resolve::ReconcileCompletion(Box::new(succeed(&lost, "export-1"))),
    ] {
        rejected(
            e.resolve(&resolution(&export, 1, vetoed)),
            Rejection::Conflict,
        );
    }
    assert_eq!(state(&mut e, &export), InvocationState::Cancelled);
    assert!(
        e.resolve(&resolution(&export, 1, Resolve::Abandon))
            .unwrap()
            .replayed
    );

    // An assessed release is still possible and ends the hold.
    e.resolve(&resolution(&export, 1, Resolve::ReleaseExclusion))
        .unwrap();
    assert!(e.holds(None, 10).unwrap().is_empty());
    let admitted = admit(&mut e, &worker, &load);
    e.complete(&succeed(&admitted, "load-1")).unwrap();
    // The admission history is never refunded.
    let again = e.submit(&export_plan("d1"), &request("again")).unwrap();
    assert!(once_admitted(
        &verdict(&mut e, &id(&again, "export"), &worker),
        &export
    ));
    assert_eq!(state(&mut e, &export), InvocationState::Cancelled);
}

// DESIGN `next_state`: `Failed, once-protected, body_started != No -> held`;
// once_only_cases `no_body` / `no_prepare` helpers and
// once_admission `rollback_and_seed_restore`.
fn once_failure<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut export = scoped("export", vec![asset("wh:orders", Some("d1"))], true);
    export.retry = Some(RetryPolicy::fixed(3, DELAY as u64));
    let plan = plan_of(vec![
        after("child", TriggerRule::AllDone, &["export"]),
        export,
    ]);
    let run = e.submit(&plan, &request("first")).unwrap();
    let (export, child) = (id(&run, "export"), id(&run, "child"));
    let not_started = |admission: &Admission, commit: &str, started: BodyStarted| {
        let mut envelope = fail(admission, commit, "boom");
        envelope.status = Status::Failed {
            class: "boom".into(),
            body_started: started,
            retry_after_ms: None,
        };
        envelope
    };

    // Provably never started: the admission is void and the policy retries.
    let first = admit(&mut e, &worker, &export);
    e.complete(&not_started(&first, "f-1", BodyStarted::No))
        .unwrap();
    assert_eq!(state(&mut e, &export), InvocationState::RetryWait);
    assert!(e.holds(None, 10).unwrap().is_empty());
    h.controls.advance(DELAY + SLACK);
    let second = admit(&mut e, &worker, &export);
    assert_eq!(second.fence.epoch, 2);

    // May have started: held, whatever retry budget is left.
    let unknown = not_started(&second, "f-2", BodyStarted::Unknown);
    let receipt = e.complete(&unknown).unwrap();
    assert_eq!(receipt.completion, unknown.completion());
    let held = row(&mut e, &export);
    assert_eq!((held.state, held.retries_used), (InvocationState::Held, 1));
    assert_eq!(e.complete(&unknown).unwrap(), receipt);
    assert_eq!(e.lookup("f-2").unwrap(), Some(receipt));
    let holds = e.holds(None, 10).unwrap();
    assert_eq!(holds[0].reason, HoldReason::AcceptedFailure);
    assert_eq!(holds[0].commit.as_deref(), Some("f-2"));
    h.controls.advance(10 * DELAY);
    assert!(claim(&mut e, &worker, &export).is_none());
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    drain(&mut e);
    assert_eq!(state(&mut e, &child), InvocationState::Waiting);
    let view = e.hold(&export, None).unwrap().unwrap();
    assert_eq!(view.scopes.once[0].state, OnceState::Admitted);
    assert_eq!(view.detail.reservations[0].state, ReservationState::Held);
    // Neither "never started" nor a success can be asserted over it.
    rejected(
        e.resolve(&resolution(&export, 2, Resolve::EstablishedNonStart)),
        Rejection::Conflict,
    );
    let claimed = Resolve::ReconcileCompletion(Box::new(succeed(&second, "s-2")));
    rejected(
        e.resolve(&resolution(&export, 2, claimed)),
        Rejection::Conflict,
    );
    e.resolve(&resolution(&export, 2, Resolve::Abandon))
        .unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &child), InvocationState::Ready);
}

// write_scope_postgres and `engine_loss_policy`; the
// cancellation cases of protected_consumption
// (`gated_authorization_and_cancellation_serialize_on_sqlite`).
fn cancel_and_retry_safe<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let writer = |name: &str, resource: &str, policy: LossPolicy| {
        let mut spec = scoped(name, vec![WriteScope::resource(resource)], false);
        spec.loss_policy = policy;
        spec
    };
    let plan = plan_of(vec![
        writer("cancelled", "r1", LossPolicy::RetrySafe),
        writer("lost", "r2", LossPolicy::RetrySafe),
        writer("swept", "r3", LossPolicy::Hold),
    ]);
    let one = e.submit(&plan, &request("one")).unwrap();
    let two = e.submit(&plan, &request("two")).unwrap();
    let task_of = |run: &Submitted, name: &str| id(run, name);

    // Cancelled after admission: possible effects, so the scope stays held.
    let cancelled = task_of(&one, "cancelled");
    admit(&mut e, &worker, &cancelled);
    assert_eq!(e.cancel(&cancelled).unwrap(), C::HeldForRecovery);
    let holds = e.holds(None, 10).unwrap();
    assert_eq!(holds[0].reason, HoldReason::CancelledAfterAdmission);
    let competitor = task_of(&two, "cancelled");
    assert!(reserved(
        &verdict(&mut e, &competitor, &worker),
        "cancelled",
        true
    ));
    // A cancelled dispatch is never repeated; established as not started,
    // it is simply cancelled.
    rejected(
        e.resolve(&resolution(&cancelled, 1, repeat())),
        Rejection::Conflict,
    );
    e.resolve(&resolution(&cancelled, 1, Resolve::EstablishedNonStart))
        .unwrap();
    assert_eq!(state(&mut e, &cancelled), InvocationState::Cancelled);
    assert!(e.holds(None, 10).unwrap().is_empty());
    let admitted = admit(&mut e, &worker, &competitor);
    e.complete(&succeed(&admitted, "c-2")).unwrap();

    // A retry-safe loss gives the scope back; either run may take it next.
    let lost = task_of(&one, "lost");
    admit(&mut e, &worker, &lost);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&lost).unwrap(), Recovery::Ready);
    let other = admit(&mut e, &worker, &task_of(&two, "lost"));
    assert!(reserved(&verdict(&mut e, &lost, &worker), "lost", false));
    e.complete(&succeed(&other, "l-2")).unwrap();
    let again = admit(&mut e, &worker, &lost);
    assert_eq!(again.fence.epoch, 2);
    e.complete(&succeed(&again, "l-1")).unwrap();

    // A run-wide cancellation holds its running writer the same way.
    let swept = task_of(&one, "swept");
    admit(&mut e, &worker, &swept);
    let outcome = e.cancel_run("one").unwrap();
    assert_eq!(outcome.tasks["swept"], C::HeldForRecovery);
    assert_eq!(open_holds(&mut e), [("swept".to_owned(), 1)]);
    assert!(reserved(
        &verdict(&mut e, &task_of(&two, "swept"), &worker),
        "swept",
        true
    ));
    e.resolve(&resolution(&swept, 1, Resolve::Abandon)).unwrap();
    assert_eq!(open_holds(&mut e), [("swept".to_owned(), 1)]);
    e.resolve(&resolution(&swept, 1, Resolve::ReleaseExclusion))
        .unwrap();
    let admitted = admit(&mut e, &worker, &task_of(&two, "swept"));
    e.complete(&succeed(&admitted, "s-2")).unwrap();
}

// `protected_plan.rs`, flow-model `OnceAdmission::for_writes` and the
// `LOSS_RETRY_SAFE_WITH_ONCE` row of the design's conflict table.
fn validation<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let codes = |e: &mut E<B>, tasks: Vec<TaskSpec>| match e.submit(&plan_of(tasks), &request("r"))
    {
        Err(Error::Invalid(found)) => found.into_iter().map(|d| d.code).collect::<Vec<_>>(),
        other => panic!("expected a refusal, got {other:?}"),
    };
    let mut retry_safe = scoped("a", vec![asset("wh:orders", None)], true);
    retry_safe.loss_policy = LossPolicy::RetrySafe;
    assert_eq!(
        codes(&mut e, vec![retry_safe]),
        ["LOSS_RETRY_SAFE_WITH_ONCE"]
    );
    assert_eq!(
        codes(
            &mut e,
            vec![scoped("a", vec![WriteScope::resource("r")], true)]
        ),
        ["ONCE_WITHOUT_TARGET"]
    );
    assert_eq!(
        codes(&mut e, vec![scoped("a", Vec::new(), true)]),
        ["ONCE_WITHOUT_TARGET"]
    );
    let invalid: [Vec<WriteScope>; 5] = [
        vec![asset("wh orders", None)],
        vec![asset("wh:orders", None), asset("wh:orders", Some("d1"))],
        vec![asset("wh:orders", Some("d 1"))],
        vec![asset("wh:orders", None), asset("wh:orders", None)],
        vec![WriteScope {
            kind: ScopeKind::Resource,
            name: "r".into(),
            slice: "d1".into(),
        }],
    ];
    for writes in invalid {
        let mut spec = task("a");
        spec.writes = writes;
        assert_eq!(codes(&mut e, vec![spec]), ["INVALID_WRITE_SCOPES"]);
    }
    let mut unordered = task("a");
    unordered.writes = vec![asset("b", None), asset("a", None)];
    assert_eq!(codes(&mut e, vec![unordered]), ["INVALID_WRITE_SCOPES"]);
    // Two once-only tasks of one plan can never both run on one target.
    assert_eq!(
        codes(
            &mut e,
            vec![
                scoped("a", vec![asset("wh:orders", None)], true),
                scoped("b", vec![asset("wh:orders", Some("d1"))], true),
            ]
        ),
        ["ONCE_TARGET_OVERLAP"]
    );

    // A plan without protection is stored exactly as before.
    let plain = plan_of(vec![task("a")]);
    let document = String::from_utf8(plain.document()).unwrap();
    assert!(!document.contains("writes") && !document.contains("once"));
    let protected = plan_of(vec![scoped(
        "a",
        vec![asset("wh:orders", Some("d1")), WriteScope::resource("r")],
        true,
    )]);
    assert_ne!(protected.revision(), plain.revision());
    assert_eq!(PlanSpec::parse(&protected.document()).unwrap(), protected);
    let run = e.submit(&protected, &request("stored")).unwrap();
    let stored = row(&mut e, &id(&run, "a"));
    assert!(stored.once);
    assert_eq!(
        crate::protect::scopes_of(&stored).unwrap(),
        [
            ScopeKey {
                kind: ScopeKind::Asset,
                name: "wh:orders".into(),
                slice: "d1".into()
            },
            ScopeKey {
                kind: ScopeKind::Resource,
                name: "r".into(),
                slice: String::new()
            },
        ]
    );
}

// once_recovery `inactive_restore_reads_history_but_cannot_record_even_an_exact_replay`,
// once_admission `inactive_restore_preserves_retained_guard_through_fresh_activation`
// and `restore_retains_once_admission`.
fn resolution_durability<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        scoped("export", vec![asset("wh:orders", Some("d1"))], true),
        scoped("keep", vec![asset("wh:orders", Some("d2"))], true),
    ]);
    let run = e.submit(&plan, &request("first")).unwrap();
    let (export, keep) = (id(&run, "export"), id(&run, "keep"));
    lose(h, &mut e, &worker, &export);
    lose(h, &mut e, &worker, &keep);

    // The acknowledgement of a recorded action is lost: repeating the
    // identical request finds the record.
    let release = resolution(&export, 1, Resolve::ReleaseExclusion);
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.resolve(&release), Err(Error::CommitUnknown)));
    assert!(e.resolve(&release).unwrap().replayed);
    // The commit itself is lost: nothing happened, and repeating records it.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    let authorise = resolution(&export, 1, repeat());
    assert!(matches!(e.resolve(&authorise), Err(Error::CommitUnknown)));
    assert_eq!(state(&mut e, &export), InvocationState::Held);
    assert!(claim(&mut e, &worker, &export).is_none());
    assert!(!e.resolve(&authorise).unwrap().replayed);
    assert_eq!(state(&mut e, &export), InvocationState::Ready);

    // An inactive deployment reads its history and records nothing, not
    // even an exact replay.
    e.deactivate().unwrap();
    rejected(e.resolve(&release), Rejection::Inactive);
    rejected(
        e.resolve(&resolution(&keep, 1, Resolve::Abandon)),
        Rejection::Inactive,
    );
    assert_eq!(open_holds(&mut e), [("keep".to_owned(), 1)]);
    assert_eq!(
        e.hold(&export, Some(1))
            .unwrap()
            .unwrap()
            .detail
            .resolutions
            .len(),
        2
    );

    // A fresh incarnation inherits every hold, admission and authorisation.
    e.activate().unwrap();
    let fresh = e.register_worker("fresh", "host").unwrap();
    assert_eq!(open_holds(&mut e), [("keep".to_owned(), 1)]);
    assert!(claim(&mut e, &fresh, &keep).is_none());
    let again = e.submit(&plan, &request("again")).unwrap();
    assert!(reserved(
        &verdict(&mut e, &id(&again, "keep"), &fresh),
        "keep",
        true
    ));
    assert!(once_admitted(
        &verdict(&mut e, &id(&again, "export"), &fresh),
        &export
    ));
    let repeated = admit(&mut e, &fresh, &export);
    assert_eq!(repeated.fence.epoch, 3);
    e.complete(&succeed(&repeated, "export-1")).unwrap();
    e.resolve(&resolution(&keep, 1, Resolve::Abandon)).unwrap();
    assert_eq!(state(&mut e, &keep), InvocationState::Cancelled);
}
