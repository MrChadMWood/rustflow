use super::*;

const USED: &str = "repeat-used";
const FAILURE: &str = "repeat-original-failed";
const USE_FIRST: &str = "repeat-use-first";
const RECONCILE_FIRST: &str = "repeat-reconcile-first";

fn authority() -> Deployment {
    deployment("deliberate-repeat-use-source")
}

fn use_link(admin: &mut Client, attempt: &str) -> Option<(String, i64)> {
    admin
        .query_opt(
            "SELECT replacement_attempt, replacement_generation
             FROM flow_native_v1.deliberate_repeat_use WHERE attempt = $1",
            &[&attempt],
        )
        .unwrap()
        .map(|row| (row.get(0), row.get(1)))
}

fn keys(admin: &mut Client, attempt: &str) -> Vec<(String, String)> {
    admin
        .query(
            "SELECT k.kind, k.key FROM flow_native_v1.protected_key k
             JOIN flow_native_v1.attempt a USING (run, revision, task, epoch)
             WHERE a.id = $1 ORDER BY k.kind, k.key",
            &[&attempt],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

fn inputs(store: &PostgresTasks) -> Vec<String> {
    store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect()
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn postgres_repeat_reservation_is_atomic_and_one_shot() {
    let mut admin = client();
    let source = authority();
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("original-worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let ids = inputs(&store);
    let selection = |consumer| CaptureSelectionRequest {
        consumer,
        ..request(&policy, &readers, Some(&ids))
    };

    let (repeat, pins, intent) = seed_pair_with(
        &mut store,
        &worker,
        &selection(USED),
        true,
        |store, fence| {
            store
                .complete(&Completion {
                    commit: FAILURE.into(),
                    fence,
                    status: OutcomeStatus::Failed,
                    outcome: blob_digest(b"original authorized attempt failed"),
                })
                .unwrap();
        },
    );
    let original = &repeat.original.summary;
    let writes = &repeat.original.writes;
    let failure = store.lookup(FAILURE).unwrap().unwrap();
    assert_eq!(failure.completion.fence.attempt, original.attempt);
    let original_keys = keys(&mut admin, &original.attempt);
    assert!(!original_keys.is_empty());
    assert!(store.record_deliberate_repeat(&repeat).unwrap());
    assert_no_repeat_claim(&mut store, &repeat, &worker, &pins, &intent);

    let plan = store.plan_protected_inputs(&selection(USED)).unwrap();
    let wrong_intent = ProtectedConsumptionIntent::for_selection(&plan, "wrong-operation").unwrap();
    let wrong_writes = WriteSet::new(key(WS), &writes.scopes()[..1]).unwrap();
    let wrong_decision = DeliberateRepeatRequest {
        actor: key("different-operator"),
        ..repeat.clone()
    };
    let before_original = invocation_state(&mut admin, USED);
    let before_replacement = invocation_state(&mut admin, &repeat.replacement.run);
    for (decision, intent, writes) in [
        (&wrong_decision, &intent, writes),
        (&repeat, &wrong_intent, writes),
        (&repeat, &intent, &wrong_writes),
    ] {
        assert!(
            store
                .reserve_deliberate_repeat_exact(decision, &worker, 60_000, intent, writes)
                .is_err()
        );
    }

    // The deferred trigger aborts COMMIT after all transfer writes have run.
    admin.batch_execute("CREATE FUNCTION public.fail_repeat_use() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture deferred repeat use failure'; END $$;
        CREATE CONSTRAINT TRIGGER fail_repeat_use AFTER INSERT ON flow_native_v1.deliberate_repeat_use
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.fail_repeat_use();").unwrap();
    assert!(matches!(
        store.reserve_deliberate_repeat_exact(&repeat, &worker, 60_000, &intent, writes),
        Err(Error::Database(err)) if err.as_db_error().is_some_and(|e| e.message() == "fixture deferred repeat use failure")
    ));
    admin.batch_execute("DROP TRIGGER fail_repeat_use ON flow_native_v1.deliberate_repeat_use; DROP FUNCTION public.fail_repeat_use();").unwrap();
    let reader = PostgresTasks::attach(client(), source.clone()).unwrap();
    assert_eq!(use_link(&mut admin, &original.attempt), None);
    assert_eq!(invocation_state(&mut admin, USED), before_original);
    assert_eq!(
        invocation_state(&mut admin, &repeat.replacement.run),
        before_replacement
    );
    assert_eq!(
        reader.inspect_hold(&original.invocation).unwrap().as_ref(),
        Some(&repeat.original)
    );

    let reserve = |mut peer: PostgresTasks| {
        peer.reserve_deliberate_repeat_exact(&repeat, &worker, 60_000, &intent, writes)
            .unwrap()
    };
    let (winner, replay) = race(
        &mut admin,
        &source,
        "deliberate_repeat_use",
        reserve,
        reserve,
        || {
            assert_eq!(
                reader.inspect_hold(&original.invocation).unwrap().as_ref(),
                Some(&repeat.original)
            )
        },
    );
    let fence = winner.expect("first committed use must return the only fence");
    assert_eq!(replay, None);
    assert_eq!(fence.invocation, repeat.replacement);
    assert_eq!(fence.epoch, 1);
    assert_ne!(fence.attempt, original.attempt);
    assert_eq!(reader.inspect_hold(&original.invocation).unwrap(), None);
    assert_eq!(
        reader.lookup_hold_release(&original.invocation).unwrap(),
        None
    );
    assert_eq!(
        reader
            .lookup_deliberate_repeat(&original.invocation)
            .unwrap()
            .as_ref(),
        Some(&repeat)
    );
    assert_eq!(reader.lookup(FAILURE).unwrap(), Some(failure));
    assert_eq!(invocation_state(&mut admin, USED), before_original);
    assert_eq!(keys(&mut admin, &original.attempt), original_keys);
    assert!(keys(&mut admin, &fence.attempt).is_empty());
    let generation = use_link(&mut admin, &original.attempt).unwrap();
    assert_eq!(generation.0, fence.attempt);
    assert!(generation.1 > original.generation);
    for scope in [USED.to_string(), format!("{USED}-second-scope")] {
        assert_scoped_claim(
            &mut store,
            &format!("use-probe-{scope}"),
            &super::writes(&scope),
            &worker,
            false,
        );
    }

    // Reservation returns no authorization; even a failure cannot complete yet.
    let denied = Completion {
        commit: "repeat-unauthorized-completion".into(),
        fence: fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"unpermitted completion"),
    };
    assert!(store.complete(&denied).is_err());
    assert_eq!(reader.lookup(&denied.commit).unwrap(), None);
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!store.authorize_gated_dispatch(&fence).unwrap());
    assert_eq!(
        store.cancel(&repeat.replacement).unwrap(),
        Cancellation::HeldForRecovery
    );
    let replacement_hold = reader.inspect_hold(&repeat.replacement).unwrap().unwrap();
    assert_eq!(replacement_hold.summary.attempt, fence.attempt);
    assert_eq!(replacement_hold.summary.generation, generation.1);
    assert_eq!(&replacement_hold.writes, writes);
    assert!(
        store
            .reserve_deliberate_repeat_exact(&repeat, &worker, 60_000, &intent, writes)
            .unwrap()
            .is_none()
    );

    let next = Invocation {
        id: invocation("repeat-chain", "", String::new()).id,
        ..invocation(USED, plan.digest(), intent.contract_digest())
    };
    store
        .submit_gated_consumption(&next, &selection(USED), USED, writes)
        .unwrap();
    let chained = DeliberateRepeatRequest {
        original: replacement_hold,
        replacement: next.id,
        ..repeat.clone()
    };
    assert!(store.record_deliberate_repeat(&chained).is_err());

    let (use_first, _, use_intent) = seed_pair(&mut store, &worker, &selection(USE_FIRST), true);
    assert!(store.record_deliberate_repeat(&use_first).unwrap());
    let reconcile = reconciliation_request(&store, USE_FIRST);
    let mut peer = PostgresTasks::attach(client(), source.clone()).unwrap();
    // Commit the use between reconciliation's preflight and final recheck.
    assert!(matches!(
        store.reconcile_consumption(&reconcile, |_| {
            assert!(
                peer.reserve_deliberate_repeat_exact(
                    &use_first,
                    &worker,
                    60_000,
                    &use_intent,
                    &use_first.original.writes
                )
                .unwrap()
                .is_some()
            );
            true
        }),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(reader.lookup(USE_FIRST).unwrap(), None);
    assert_eq!(
        reader
            .lookup_consumption_reconciliation(&use_first.original.summary.invocation)
            .unwrap(),
        None
    );

    let (result_first, _, result_intent) =
        seed_pair(&mut store, &worker, &selection(RECONCILE_FIRST), true);
    assert!(store.record_deliberate_repeat(&result_first).unwrap());
    let reconcile = reconciliation_request(&store, RECONCILE_FIRST);
    let (accepted, late_use) = race(
        &mut admin,
        &source,
        "consumption_reconciliation",
        |mut first| first.reconcile_consumption(&reconcile, |_| true).unwrap(),
        |mut second| {
            second
                .reserve_deliberate_repeat_exact(
                    &result_first,
                    &worker,
                    60_000,
                    &result_intent,
                    &result_first.original.writes,
                )
                .unwrap()
        },
        || assert_eq!(reader.lookup(RECONCILE_FIRST).unwrap(), None),
    );
    assert_eq!(late_use, None);
    assert_eq!(
        reader.lookup(RECONCILE_FIRST).unwrap(),
        Some(accepted.receipt)
    );
    assert_eq!(
        use_link(&mut admin, &result_first.original.summary.attempt),
        None
    );
    assert_eq!(
        reader
            .lookup_deliberate_repeat(&result_first.original.summary.invocation)
            .unwrap(),
        Some(result_first)
    );
}

#[test]
#[ignore = "requires the isolated PostgreSQL deliberate-repeat use dump"]
fn postgres_restore_preserves_spent_repeat() {
    let mut admin = client();
    let source = authority();
    PostgresTasks::stage_restore(&mut admin, &source).unwrap();
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();
    let mut staged = PostgresTasks::attach(client(), source.clone()).unwrap();
    let id = invocation(USED, "", String::new()).id;
    let repeat = staged.lookup_deliberate_repeat(&id).unwrap().unwrap();
    assert_eq!(repeat.authority, source);
    let original = &repeat.original.summary;
    let held = staged
        .inspect_held_consumption(&repeat.replacement)
        .unwrap()
        .unwrap();
    let link = use_link(&mut admin, &original.attempt).unwrap();
    assert_eq!(
        link,
        (
            held.hold.summary.attempt.clone(),
            held.hold.summary.generation
        )
    );
    assert_eq!(held.hold.writes, repeat.original.writes);
    assert_eq!(staged.inspect_hold(&id).unwrap(), None);
    let original_keys = keys(&mut admin, &original.attempt);
    assert!(!original_keys.is_empty());
    assert!(keys(&mut admin, &link.0).is_empty());
    let failure = staged.lookup(FAILURE).unwrap().unwrap();
    assert_eq!(failure.completion.fence.attempt, original.attempt);

    // Removing just the use leaves valid references but an unexplained transfer.
    assert_eq!(
        admin
            .execute(
                "DELETE FROM flow_native_v1.deliberate_repeat_use WHERE attempt = $1",
                &[&original.attempt]
            )
            .unwrap(),
        1
    );
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &source),
        Err(Error::Invariant)
    ));
    admin.execute("INSERT INTO flow_native_v1.deliberate_repeat_use (attempt, replacement_attempt, replacement_generation) VALUES ($1, $2, $3)", &[&original.attempt, &link.0, &link.1]).unwrap();
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();

    assert!(matches!(
        staged.reserve_deliberate_repeat_exact(
            &repeat,
            "inactive-worker",
            60_000,
            &held.intent,
            &held.hold.writes
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let fresh = deployment("deliberate-repeat-use-restored");
    PostgresTasks::activate_restore(&mut admin, &source, &fresh).unwrap();
    let mut active = PostgresTasks::attach(client(), fresh).unwrap();
    let worker = active.register_worker("fresh-worker").unwrap();
    assert!(matches!(
        active.reserve_deliberate_repeat_exact(
            &repeat,
            &worker,
            60_000,
            &held.intent,
            &held.hold.writes
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        active.inspect_hold(&repeat.replacement).unwrap(),
        Some(held.hold)
    );
    assert_eq!(
        active.lookup_deliberate_repeat(&id).unwrap().as_ref(),
        Some(&repeat)
    );
    assert_eq!(active.lookup(FAILURE).unwrap(), Some(failure));
    assert_eq!(use_link(&mut admin, &original.attempt), Some(link));
    assert_eq!(keys(&mut admin, &original.attempt), original_keys);
}
