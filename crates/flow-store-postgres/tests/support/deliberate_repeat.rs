use super::*;
use flow_model::{
    native_dispatch_gate::SealDispatchGate,
    native_repeat::{DeliberateRepeatRequest, RepeatRisk},
    protected_admission::ProtectedAdmission,
};
#[cfg(target_os = "linux")]
use flow_runtime::operator_recovery::unix_repeat::{
    PeerRepeatGrant, RepeatError, RepeatResult, RepeatSelection, record_selected,
};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

#[path = "deliberate_repeat_use.rs"]
mod reservation;

#[path = "held_resolution.rs"]
mod held_resolution;

const HELD: &str = "repeat-still-held";
const AUDIT_FIRST: &str = "repeat-audit-first";
const RESULT_FIRST: &str = "repeat-result-first";
const NO_GRANT: &str = "repeat-never-authorized";

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn replacement_run(run: &str) -> String {
    format!("{run}-replacement")
}

fn repeat_writes(run: &str) -> WriteSet {
    WriteSet::new(
        key(WS),
        &[
            WriteScope::Resource(key(run)),
            WriteScope::Resource(key(&format!("{run}-second-scope"))),
        ],
    )
    .unwrap()
}

fn decision(
    authority: &Deployment,
    original: flow_model::native_hold::HoldDetails,
) -> DeliberateRepeatRequest {
    DeliberateRepeatRequest {
        replacement: invocation(
            &replacement_run(&original.summary.invocation.run),
            "",
            String::new(),
        )
        .id,
        authority: authority.clone(),
        original,
        actor: key("repeat-operator"),
        reason: key("accept-duplicate-risk"),
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
    }
}

#[cfg(target_os = "linux")]
fn repeat_selection(decision: &DeliberateRepeatRequest) -> RepeatSelection {
    RepeatSelection {
        deployment: decision.authority.clone(),
        original: decision.original.summary.invocation.clone(),
        attempt: key(&decision.original.summary.attempt),
        hold_generation: decision.original.summary.generation,
        replacement: decision.replacement.clone(),
    }
}

#[cfg(target_os = "linux")]
fn assert_rejects_unbound_grants(store: &mut PostgresTasks, held: &DeliberateRepeatRequest) {
    let (server, _client) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerRepeatGrant {
        uid: uid ^ 1,
        decision: held.clone(),
    };
    let select = || repeat_selection(held);
    assert_eq!(
        record_selected(&server, &grant, store, &select()),
        Err(RepeatError::Denied)
    );

    grant.uid = uid;
    for wrong in [
        RepeatSelection {
            deployment: deployment("unselected-repeat-incarnation"),
            ..select()
        },
        RepeatSelection {
            original: held.replacement.clone(),
            ..select()
        },
        RepeatSelection {
            attempt: key("unselected-repeat-attempt"),
            ..select()
        },
        RepeatSelection {
            hold_generation: held.original.summary.generation + 1,
            ..select()
        },
        RepeatSelection {
            replacement: held.original.summary.invocation.clone(),
            ..select()
        },
    ] {
        assert_eq!(
            record_selected(&server, &grant, store, &wrong),
            Err(RepeatError::Denied)
        );
    }

    // This grant and selector agree, but their incarnation isn't attached.
    grant.decision.authority = deployment("unattached-repeat-incarnation");
    assert_eq!(
        record_selected(&server, &grant, store, &repeat_selection(&grant.decision)),
        Err(RepeatError::StaleSelection)
    );
    grant.decision.authority = held.authority.clone();

    // All selector fields agree with the live row; only the grant's full write
    // set differs, omitting one of the two held scopes.
    grant.decision.original.writes = writes(&held.original.summary.invocation.run);
    assert_eq!(
        record_selected(&server, &grant, store, &select()),
        Err(RepeatError::StaleSelection)
    );
    let original = &held.original.summary.invocation;
    assert_eq!(store.lookup_deliberate_repeat(original).unwrap(), None);
    assert_eq!(
        store.inspect_hold(original).unwrap().as_ref(),
        Some(&held.original)
    );
}

fn seed_pair(
    store: &mut PostgresTasks,
    worker: &str,
    selection: &CaptureSelectionRequest<'_>,
    authorized: bool,
) -> (
    DeliberateRepeatRequest,
    ProtectedAdmission,
    ProtectedConsumptionIntent,
) {
    seed_pair_with(store, worker, selection, authorized, |store, fence| {
        assert_eq!(
            store.cancel(&fence.invocation).unwrap(),
            Cancellation::HeldForRecovery
        );
    })
}

fn seed_pair_with(
    store: &mut PostgresTasks,
    worker: &str,
    selection: &CaptureSelectionRequest<'_>,
    authorized: bool,
    finish: impl FnOnce(&mut PostgresTasks, Fence),
) -> (
    DeliberateRepeatRequest,
    ProtectedAdmission,
    ProtectedConsumptionIntent,
) {
    let run = selection.consumer;
    let plan = store.plan_protected_inputs(selection).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, run).unwrap();
    let original = invocation(run, plan.digest(), intent.contract_digest());
    let replacement = Invocation {
        id: invocation(&replacement_run(run), "", String::new()).id,
        ..original.clone()
    };
    let writes = repeat_writes(run);
    let pins = store
        .submit_gated_consumption(&original, selection, run, &writes)
        .unwrap();
    let replacement_pins = store
        .submit_gated_consumption(&replacement, selection, run, &writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&original.id, worker, 60_000, &pins, &intent)
        .unwrap()
        .unwrap();
    if authorized {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
    }
    finish(store, fence);
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    (decision(store.deployment(), hold), replacement_pins, intent)
}

#[cfg(target_os = "linux")]
pub(super) fn check_runtime_dispatch(
    mut store: PostgresTasks,
    admin: &mut Client,
    worker: &str,
    exact: &CaptureSelectionRequest<'_>,
    scratch: &std::path::Path,
) {
    use flow_runtime::{
        destination_inbox::InboxWriter,
        protected_consumption::{Dispatch, DispatchResult, dispatch_deliberate_repeat},
    };
    use flow_store::destination_inbox::Inbox;

    for (operation, fault) in [
        ("runtime-repeat-success", None),
        ("runtime-repeat-claim-loss", Some(true)),
        ("runtime-repeat-grant-loss", Some(false)),
    ] {
        let selection = CaptureSelectionRequest {
            consumer: operation,
            ..*exact
        };
        let plan = store.plan_protected_inputs(&selection).unwrap();
        let (decision, _, intent) = seed_pair(&mut store, worker, &selection, true);
        assert!(store.record_deliberate_repeat(&decision).unwrap());
        let original = &decision.original.summary;
        let writes = &decision.original.writes;
        let args = || Dispatch {
            id: &decision.replacement,
            worker,
            lease_ms: 60_000,
            request: &selection,
            operation,
            writes,
        };

        let (attempt, expected_gate) = if let Some(lose_claim) = fault {
            // The shared fault adapter runs the actual commits but panics on
            // any destination method (including lookup/verification and replay).
            store = gated_fault::check_repeat_ack_loss(store, &decision, args, lose_claim);
            assert_eq!(
                store.cancel(&decision.replacement).unwrap(),
                Cancellation::HeldForRecovery
            );
            let held = store.inspect_hold(&decision.replacement).unwrap().unwrap();
            assert_eq!(&held.writes, writes);
            let reconcilable = store
                .inspect_held_consumption(&decision.replacement)
                .unwrap();
            assert_eq!(
                reconcilable.map(|record| record.intent),
                (!lose_claim).then_some(intent)
            );
            for input in exact.exact_inputs.unwrap() {
                assert_eq!(store.consumed_input(plan.scope(), input).unwrap(), None);
            }
            (
                held.summary.attempt,
                if lose_claim { "reserved" } else { "authorized" },
            )
        } else {
            let path = scratch.join(operation);
            let scope = intent.scope_digest();
            let inbox = Inbox::initialize(&path, &scope, writes).unwrap();
            let mut writer = InboxWriter::open(&path, &scope, writes.clone()).unwrap();
            let mut verified_inputs = false;
            let DispatchResult::Accepted(receipt) =
                dispatch_deliberate_repeat(&mut store, &mut writer, &decision, args(), |p| {
                    assert_eq!(p.digest(), plan.digest());
                    verified_inputs = true;
                    true
                })
                .unwrap()
            else {
                panic!("the recorded repeat should dispatch and accept");
            };
            assert!(verified_inputs);
            assert_eq!(receipt.completion.fence.invocation, decision.replacement);
            for input in exact.exact_inputs.unwrap() {
                assert_eq!(
                    store
                        .consumed_input(plan.scope(), input)
                        .unwrap()
                        .as_deref(),
                    Some(receipt.completion.commit.as_str())
                );
            }
            assert_eq!(
                dispatch_deliberate_repeat(&mut store, &mut writer, &decision, args(), |_| true)
                    .unwrap(),
                DispatchResult::NotAdmitted
            );
            assert_eq!(inbox.effect_count().unwrap(), 1);
            (receipt.completion.fence.attempt, "authorized")
        };

        // An independent PostgreSQL connection observes the committed use
        // link and distinguishes a lost reservation from a lost grant.
        let row = admin
            .query_one(
                "SELECT a.id, a.dispatch_gate FROM flow_native_v1.deliberate_repeat_use u
                 JOIN flow_native_v1.attempt a ON a.id = u.replacement_attempt
                 WHERE u.attempt = $1",
                &[&original.attempt],
            )
            .unwrap();
        assert_ne!(attempt, original.attempt);
        assert_eq!(row.get::<_, String>(0), attempt);
        assert_eq!(row.get::<_, String>(1), expected_gate);
        assert_eq!(store.inspect_hold(&original.invocation).unwrap(), None);
        assert_eq!(
            store
                .lookup_deliberate_repeat(&original.invocation)
                .unwrap(),
            Some(decision)
        );
    }
}

// Pause the first writer inside its deferred trigger, after its insert but
// before commit. Observe the second writer waiting on that actual backend.
fn race<A: Send, B: Send>(
    admin: &mut Client,
    authority: &Deployment,
    table: &str,
    first: impl FnOnce(PostgresTasks) -> A + Send,
    second: impl FnOnce(PostgresTasks) -> B + Send,
    before_commit: impl FnOnce(),
) -> (A, B) {
    admin
        .batch_execute(&format!(
            "CREATE FUNCTION public.repeat_fixture_gate() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(7635, 607); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER repeat_fixture_gate AFTER INSERT ON flow_native_v1.{table}
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.repeat_fixture_gate();"
        ))
        .unwrap();
    let mut gate = client();
    let gate_pid = pid(&mut gate);
    let mut gate = gate.transaction().unwrap();
    gate.batch_execute("SELECT pg_advisory_xact_lock(7635, 607)")
        .unwrap();
    let mut one = client();
    let mut two = client();
    let first_pid = pid(&mut one);
    let second_pid = pid(&mut two);
    let one = PostgresTasks::attach(one, authority.clone()).unwrap();
    let two = PostgresTasks::attach(two, authority.clone()).unwrap();
    let res = thread::scope(|scope| {
        let first = scope.spawn(|| first(one));
        wait_advisory(admin, first_pid, gate_pid);
        let second = scope.spawn(|| second(two));
        let deadline = Instant::now() + Duration::from_secs(3);
        while !admin
            .query_one(
                "SELECT $1 = ANY(pg_blocking_pids($2))",
                &[&first_pid, &second_pid],
            )
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(
                Instant::now() < deadline,
                "second writer never waited on the first writer"
            );
            thread::sleep(Duration::from_millis(10));
        }
        before_commit();
        gate.commit().unwrap();
        (first.join().unwrap(), second.join().unwrap())
    });
    admin.batch_execute(&format!(
        "DROP TRIGGER repeat_fixture_gate ON flow_native_v1.{table}; DROP FUNCTION public.repeat_fixture_gate();"
    )).unwrap();
    res
}

fn assert_no_repeat_claim(
    store: &mut PostgresTasks,
    request: &DeliberateRepeatRequest,
    worker: &str,
    pins: &ProtectedAdmission,
    intent: &ProtectedConsumptionIntent,
) {
    assert!(
        store
            .claim(&request.replacement, worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_consumption(&request.replacement, worker, 60_000, pins, intent)
            .unwrap()
            .is_none()
    );
}

fn assert_scoped_claim(
    store: &mut PostgresTasks,
    run: &str,
    writes: &WriteSet,
    worker: &str,
    admitted: bool,
) {
    let inv = invocation(
        run,
        &blob_digest(b"scoped inputs"),
        blob_digest(b"scoped outputs"),
    );
    store.submit_scoped(&inv, writes).unwrap();
    assert_eq!(
        store.claim(&inv.id, worker, 60_000).unwrap().is_some(),
        admitted
    );
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn postgres_audit_is_atomic_and_arbitrates_with_reconciliation() {
    let mut admin = client();
    let source = deployment("deliberate-repeat-source");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("original-worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let ids: Vec<_> = store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let selection = |consumer| CaptureSelectionRequest {
        consumer,
        ..request(&policy, &readers, Some(&ids))
    };
    let (held, pins, intent) = seed_pair(&mut store, &worker, &selection(HELD), true);
    let original_id = &held.original.summary.invocation;
    let before = invocation_state(&mut admin, HELD);
    let before_replacement = invocation_state(&mut admin, &held.replacement.run);
    let before_outbox = store.pending_outcomes(10).unwrap();

    #[cfg(target_os = "linux")]
    assert_rejects_unbound_grants(&mut store, &held);

    let mut wrong = held.clone();
    wrong.original.summary.generation += 1;
    assert!(store.record_deliberate_repeat(&wrong).is_err());
    wrong.original = held.original.clone();
    wrong.original.writes = writes(HELD);
    assert!(store.record_deliberate_repeat(&wrong).is_err());
    let mut changed_definition = invocation(
        "repeat-changed-definition",
        intent.selection_digest(),
        intent.contract_digest(),
    );
    changed_definition.definition = blob_digest(b"changed definition");
    store
        .submit_gated_consumption(
            &changed_definition,
            &selection(HELD),
            HELD,
            &held.original.writes,
        )
        .unwrap();
    wrong = DeliberateRepeatRequest {
        replacement: changed_definition.id,
        ..held.clone()
    };
    assert!(store.record_deliberate_repeat(&wrong).is_err());
    assert_eq!(store.lookup_deliberate_repeat(original_id).unwrap(), None);

    let (unstarted, _, _) = seed_pair(&mut store, &worker, &selection(NO_GRANT), false);
    assert!(store.record_deliberate_repeat(&unstarted).is_err());
    assert!(
        store
            .seal_dispatch_without_authorization(&SealDispatchGate {
                authority: source.clone(),
                hold: unstarted.original.clone(),
                actor: key("operator"),
                reason: key("non-start"),
            })
            .unwrap()
    );
    assert!(store.record_deliberate_repeat(&unstarted).is_err());
    assert_eq!(
        store
            .lookup_deliberate_repeat(&unstarted.original.summary.invocation)
            .unwrap(),
        None
    );

    admin.batch_execute("CREATE FUNCTION public.fail_deliberate_repeat() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture deferred repeat failure'; END $$;
        CREATE CONSTRAINT TRIGGER fail_deliberate_repeat AFTER INSERT ON flow_native_v1.deliberate_repeat
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.fail_deliberate_repeat();").unwrap();
    assert!(
        matches!(store.record_deliberate_repeat(&held), Err(Error::Database(err))
        if err.as_db_error().is_some_and(|e| e.message() == "fixture deferred repeat failure"))
    );
    let reader = PostgresTasks::attach(client(), source.clone()).unwrap();
    assert_eq!(reader.lookup_deliberate_repeat(original_id).unwrap(), None);
    assert_eq!(
        reader.inspect_hold(original_id).unwrap().as_ref(),
        Some(&held.original)
    );
    assert_eq!(invocation_state(&mut admin, HELD), before);
    assert_eq!(
        invocation_state(&mut admin, &held.replacement.run),
        before_replacement
    );
    admin.batch_execute("DROP TRIGGER fail_deliberate_repeat ON flow_native_v1.deliberate_repeat; DROP FUNCTION public.fail_deliberate_repeat();").unwrap();

    #[cfg(target_os = "linux")]
    {
        // Two authenticated peers select the same decision on separate PG
        // connections. The replay must wait for the first writer's commit.
        let grant = PeerRepeatGrant {
            uid: rustix::process::geteuid().as_raw(),
            decision: held.clone(),
        };
        let selection = repeat_selection(&held);
        let record = |mut store: PostgresTasks| {
            let (server, _client) = UnixStream::pair().unwrap();
            record_selected(&server, &grant, &mut store, &selection)
        };
        assert_eq!(
            race(
                &mut admin,
                &source,
                "deliberate_repeat",
                record,
                record,
                || {
                    assert_eq!(reader.lookup_deliberate_repeat(original_id).unwrap(), None);
                }
            ),
            (Ok(RepeatResult::Recorded), Ok(RepeatResult::Retained))
        );
    }
    #[cfg(not(target_os = "linux"))]
    assert_eq!(
        race(
            &mut admin,
            &source,
            "deliberate_repeat",
            |mut one| one.record_deliberate_repeat(&held).unwrap(),
            |mut two| two.record_deliberate_repeat(&held).unwrap(),
            || assert_eq!(reader.lookup_deliberate_repeat(original_id).unwrap(), None),
        ),
        (true, false)
    );
    let conflict = DeliberateRepeatRequest {
        actor: key("different-operator"),
        ..held.clone()
    };
    assert!(matches!(
        store.record_deliberate_repeat(&conflict),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store
            .lookup_deliberate_repeat(original_id)
            .unwrap()
            .as_ref(),
        Some(&held)
    );
    assert_eq!(
        store.inspect_hold(original_id).unwrap().as_ref(),
        Some(&held.original)
    );
    assert_eq!(store.lookup_hold_release(original_id).unwrap(), None);
    assert_eq!(
        store.lookup_non_start_eligibility(original_id).unwrap(),
        None
    );
    assert_eq!(
        store
            .lookup_consumption_reconciliation(original_id)
            .unwrap(),
        None
    );
    assert_eq!(store.pending_outcomes(10).unwrap(), before_outbox);
    for id in &ids {
        assert_eq!(store.consumed_input(intent.scope(), id).unwrap(), None);
    }
    assert_no_repeat_claim(&mut store, &held, &worker, &pins, &intent);
    assert_eq!(invocation_state(&mut admin, HELD), before);
    assert_eq!(
        invocation_state(&mut admin, &held.replacement.run),
        before_replacement
    );
    for scope in [HELD.to_string(), format!("{HELD}-second-scope")] {
        assert_scoped_claim(
            &mut store,
            &format!("probe-{scope}"),
            &writes(&scope),
            &worker,
            false,
        );
    }
    assert_scoped_claim(
        &mut store,
        "disjoint-probe",
        &writes("disjoint"),
        &worker,
        true,
    );

    let (audit_first, audit_pins, audit_intent) =
        seed_pair(&mut store, &worker, &selection(AUDIT_FIRST), true);
    let mut peer = PostgresTasks::attach(client(), source.clone()).unwrap();
    let reconciliation = reconciliation_request(&store, AUDIT_FIRST);
    // Win after reconciliation's preflight read, while it verifies outside SQL.
    let accepted = store
        .reconcile_consumption(&reconciliation, |_| {
            assert!(peer.record_deliberate_repeat(&audit_first).unwrap());
            true
        })
        .unwrap();
    assert_eq!(
        accepted.receipt.completion.fence.attempt,
        audit_first.original.summary.attempt
    );
    assert_eq!(
        store
            .inspect_hold(&audit_first.original.summary.invocation)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .lookup_deliberate_repeat(&audit_first.original.summary.invocation)
            .unwrap()
            .as_ref(),
        Some(&audit_first)
    );
    assert!(!store.record_deliberate_repeat(&audit_first).unwrap());
    assert_no_repeat_claim(
        &mut store,
        &audit_first,
        &worker,
        &audit_pins,
        &audit_intent,
    );

    let (result_first, _, _) = seed_pair(&mut store, &worker, &selection(RESULT_FIRST), true);
    let reconciliation = reconciliation_request(&store, RESULT_FIRST);
    let (accepted, stale) = race(
        &mut admin,
        &source,
        "consumption_reconciliation",
        |mut one| {
            one.reconcile_consumption(&reconciliation, |_| true)
                .unwrap()
        },
        |mut two| two.record_deliberate_repeat(&result_first),
        || assert_eq!(reader.lookup(RESULT_FIRST).unwrap(), None),
    );
    assert!(matches!(stale, Err(Error::Rejected(Rejection::Stale))));
    assert_eq!(
        store
            .lookup_deliberate_repeat(&result_first.original.summary.invocation)
            .unwrap(),
        None
    );
    assert_eq!(store.lookup(RESULT_FIRST).unwrap(), Some(accepted.receipt));
    let count: i64 = admin
        .query_one("SELECT count(*) FROM flow_native_v1.deliberate_repeat", &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 2);
}

#[test]
#[ignore = "requires a dedicated PostgreSQL clone of the deliberate-repeat fixture"]
fn postgres_restore_reads_repeat_audit_without_admission() {
    let mut admin = client();
    let source = deployment("deliberate-repeat-source");
    PostgresTasks::stage_restore(&mut admin, &source).unwrap();
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();
    let mut staged = PostgresTasks::attach(client(), source.clone()).unwrap();
    let held_id = invocation(HELD, "", String::new()).id;
    let audit_id = invocation(AUDIT_FIRST, "", String::new()).id;
    let retained = decision(&source, staged.inspect_hold(&held_id).unwrap().unwrap());
    let original_result = staged
        .lookup_consumption_reconciliation(&audit_id)
        .unwrap()
        .unwrap();
    let reconciled = decision(&source, original_result.original.hold.clone());
    for expected in [&retained, &reconciled] {
        assert_eq!(
            staged
                .lookup_deliberate_repeat(&expected.original.summary.invocation)
                .unwrap()
                .as_ref(),
            Some(expected)
        );
        assert!(matches!(
            staged.record_deliberate_repeat(expected),
            Err(Error::Rejected(Rejection::Inactive))
        ));
    }
    assert_eq!(staged.inspect_hold(&audit_id).unwrap(), None);
    assert_eq!(
        staged
            .lookup_deliberate_repeat(&invocation(RESULT_FIRST, "", String::new()).id)
            .unwrap(),
        None
    );

    // Change only the reason, leaving the digest and all relational references
    // intact. Restore and passive reads must both reject this changed audit.
    for reason in ["changed-after-dump", retained.reason.as_str()] {
        assert_eq!(
            admin
                .execute(
                    "UPDATE flow_native_v1.deliberate_repeat SET reason = $1 WHERE attempt = $2",
                    &[&reason, &retained.original.summary.attempt],
                )
                .unwrap(),
            1
        );
        if reason != retained.reason.as_str() {
            assert!(matches!(
                staged.lookup_deliberate_repeat(&held_id),
                Err(Error::Invariant)
            ));
            assert!(matches!(
                PostgresTasks::validate_restore(&mut admin, &source),
                Err(Error::Invariant)
            ));
        }
    }
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();

    let fresh = deployment("deliberate-repeat-restored");
    PostgresTasks::activate_restore(&mut admin, &source, &fresh).unwrap();
    let mut restored = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    assert!(matches!(
        staged.lookup_deliberate_repeat(&held_id),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    for expected in [&retained, &reconciled] {
        assert_eq!(
            restored
                .lookup_deliberate_repeat(&expected.original.summary.invocation)
                .unwrap()
                .as_ref(),
            Some(expected)
        );
        assert!(matches!(
            restored.record_deliberate_repeat(expected),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    let rebound = DeliberateRepeatRequest {
        authority: fresh,
        ..retained.clone()
    };
    assert!(restored.record_deliberate_repeat(&rebound).is_err());
    assert_eq!(
        restored.inspect_hold(&held_id).unwrap(),
        Some(retained.original.clone())
    );
    assert_eq!(
        restored
            .lookup_consumption_reconciliation(&audit_id)
            .unwrap(),
        Some(original_result)
    );

    let worker = restored.register_worker("restored-worker").unwrap();
    let ids: Vec<_> = restored
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let readers = BTreeMap::from([(blob_digest(b"schema"), blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let selection = CaptureSelectionRequest {
        consumer: HELD,
        ..request(&policy, &readers, Some(&ids))
    };
    let plan = restored.plan_protected_inputs(&selection).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, HELD).unwrap();
    let pins = protected_admission(&plan, HELD, retained.original.writes.clone()).unwrap();
    assert_no_repeat_claim(&mut restored, &retained, &worker, &pins, &intent);
    assert_scoped_claim(
        &mut restored,
        "restore-overlapping-probe",
        &writes(HELD),
        &worker,
        false,
    );
    assert_scoped_claim(
        &mut restored,
        "restore-disjoint-probe",
        &writes("restore-disjoint"),
        &worker,
        true,
    );
}
