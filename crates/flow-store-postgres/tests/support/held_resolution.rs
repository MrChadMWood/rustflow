use super::*;
use flow_model::{
    native_hold::{HeldResolutionAction, HeldResolutionRequest, HoldDetails},
    native_non_start::NonStartEligibilityRequest,
};
#[cfg(target_os = "linux")]
use flow_runtime::operator_recovery::unix_held_resolution::{
    HeldResolutionError, HeldResolutionSelection, PeerHeldResolutionGrant, record_selected,
};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

const FAILED: &str = "resolution-failed";
const ABANDON_THEN_RESULT: &str = "abandon-then-result";

fn authority() -> Deployment {
    deployment("held-resolution-source")
}

fn abandon(hold: HoldDetails) -> HeldResolutionRequest {
    HeldResolutionRequest {
        authority: authority(),
        hold,
        action: HeldResolutionAction::Abandon,
        actor: key("resolution-operator"),
        reason: key("no-replacement"),
    }
}

fn keep_held(request: &HeldResolutionRequest) -> HeldResolutionRequest {
    HeldResolutionRequest {
        action: HeldResolutionAction::KeepHeld,
        reason: key("await-evidence"),
        ..request.clone()
    }
}

fn assert_stale<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(
        matches!(result, Err(Error::Rejected(Rejection::Stale))),
        "{result:?}"
    );
}

#[cfg(target_os = "linux")]
fn peer_selection(decision: &HeldResolutionRequest) -> HeldResolutionSelection {
    let hold = &decision.hold.summary;
    HeldResolutionSelection {
        deployment: decision.authority.clone(),
        invocation: hold.invocation.clone(),
        attempt: key(&hold.attempt),
        hold_generation: hold.generation,
    }
}

#[cfg(target_os = "linux")]
fn peer_record(
    store: &mut PostgresTasks,
    decision: &HeldResolutionRequest,
) -> Result<i64, HeldResolutionError> {
    let (server, _peer) = UnixStream::pair().unwrap();
    let grant = PeerHeldResolutionGrant {
        uid: rustix::process::geteuid().as_raw(),
        decision: decision.clone(),
    };
    record_selected(&server, &grant, store, &peer_selection(decision))
}

#[cfg(target_os = "linux")]
fn assert_peer_refusals(
    store: &mut PostgresTasks,
    keep: &HeldResolutionRequest,
    replacement: &InvocationId,
) {
    let (server, _peer) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerHeldResolutionGrant {
        uid: uid ^ 1,
        decision: keep.clone(),
    };
    let select = || peer_selection(keep);
    assert_eq!(
        record_selected(&server, &grant, store, &select()),
        Err(HeldResolutionError::Denied)
    );

    grant.uid = uid;
    for (field, selection) in [
        (
            "deployment",
            HeldResolutionSelection {
                deployment: deployment("unselected-resolution-incarnation"),
                ..select()
            },
        ),
        (
            "invocation",
            HeldResolutionSelection {
                invocation: replacement.clone(),
                ..select()
            },
        ),
        (
            "attempt",
            HeldResolutionSelection {
                attempt: key("unselected-resolution-attempt"),
                ..select()
            },
        ),
        (
            "generation",
            HeldResolutionSelection {
                hold_generation: keep.hold.summary.generation + 1,
                ..select()
            },
        ),
    ] {
        assert_eq!(
            record_selected(&server, &grant, store, &selection),
            Err(HeldResolutionError::Denied),
            "{field} must match the grant"
        );
    }

    let mut unattached = keep.clone();
    unattached.authority = deployment("unattached-resolution-incarnation");
    assert_eq!(
        peer_record(store, &unattached),
        Err(HeldResolutionError::StaleSelection)
    );

    // The selector still matches the grant and shares the live hold's IDs;
    // PostgreSQL must reject the changed full hold inside the command.
    let mut partial = keep.clone();
    partial.hold.writes = writes(FAILED);
    assert_ne!(partial.hold.writes, keep.hold.writes);
    let mut wrong_reason = keep.clone();
    wrong_reason.hold.summary.reason = HoldReason::PriorDispatchUnresolved;
    for decision in [partial, wrong_reason] {
        grant.decision = decision;
        assert_eq!(
            record_selected(&server, &grant, store, &select()),
            Err(HeldResolutionError::DecisionUnconfirmed)
        );
    }
}

enum Replacement {
    NonStart(NonStartEligibilityRequest),
    Repeat(DeliberateRepeatRequest),
}

impl Replacement {
    fn new(store: &mut PostgresTasks, repeat: DeliberateRepeatRequest, non_start: bool) -> Self {
        if !non_start {
            return Self::Repeat(repeat);
        }
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: repeat.authority.clone(),
                    hold: repeat.original.clone(),
                    actor: key("seal-operator"),
                    reason: key("no-dispatch-grant"),
                })
                .unwrap()
        );
        let hold = repeat.original.summary;
        Self::NonStart(NonStartEligibilityRequest {
            authority: repeat.authority,
            original: hold.invocation,
            attempt: key(&hold.attempt),
            hold_generation: hold.generation,
            replacement: repeat.replacement,
            actor: key("non-start-operator"),
            reason: key("established-non-start"),
        })
    }

    fn record(&self, store: &mut PostgresTasks) -> Result<bool, Error> {
        match self {
            Self::NonStart(r) => store.record_non_start_eligibility(r),
            Self::Repeat(r) => store.record_deliberate_repeat(r),
        }
    }

    fn reserve(
        &self,
        store: &mut PostgresTasks,
        worker: &str,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Error> {
        match self {
            Self::NonStart(r) => {
                store.reserve_non_start_replacement_exact(r, worker, 60_000, intent, writes)
            }
            Self::Repeat(r) => {
                store.reserve_deliberate_repeat_exact(r, worker, 60_000, intent, writes)
            }
        }
    }

    fn assert_retained(&self, reader: &PostgresTasks, id: &InvocationId, retained: bool) {
        match self {
            Self::NonStart(r) => assert_eq!(
                reader.lookup_non_start_eligibility(id).unwrap().as_ref(),
                retained.then_some(r)
            ),
            Self::Repeat(r) => assert_eq!(
                reader.lookup_deliberate_repeat(id).unwrap().as_ref(),
                retained.then_some(r)
            ),
        }
    }

    fn use_table(&self) -> &'static str {
        match self {
            Self::NonStart(_) => "non_start_use",
            Self::Repeat(_) => "deliberate_repeat_use",
        }
    }
}

fn rollback_and_history(
    admin: &mut Client,
    store: &mut PostgresTasks,
    worker: &str,
    selection: &CaptureSelectionRequest<'_>,
) {
    let (repeat, pins, intent) = seed_pair_with(store, worker, selection, true, |store, fence| {
        store
            .complete(&Completion {
                commit: FAILED.into(),
                fence,
                status: OutcomeStatus::Failed,
                outcome: blob_digest(b"accepted failure"),
            })
            .unwrap();
    });
    let request = abandon(repeat.original.clone());
    let id = &request.hold.summary.invocation;
    assert_eq!(
        request.hold.summary.reason,
        HoldReason::AcceptedFailure {
            commit: FAILED.into()
        }
    );
    let keep = keep_held(&request);
    let reader = PostgresTasks::attach(client(), authority()).unwrap();
    let before = invocation_state(admin, FAILED);
    let receipt = reader.lookup(FAILED).unwrap().unwrap();
    let outbox = reader.pending_outcomes(32).unwrap();
    assert!(
        before.3 > 0,
        "protected keys must be retained by the original"
    );
    assert_eq!(
        receipt.completion.fence.attempt,
        request.hold.summary.attempt
    );

    let mut partial = keep.clone();
    partial.hold.writes = writes(FAILED); // Omit one of the two scopes.
    assert_stale(store.record_held_resolution(&partial));
    #[cfg(target_os = "linux")]
    assert_peer_refusals(store, &keep, &repeat.replacement);
    assert!(reader.lookup_held_resolutions(id).unwrap().is_empty());
    #[cfg(target_os = "linux")]
    let kept_at = peer_record(store, &keep).unwrap();
    #[cfg(not(target_os = "linux"))]
    let kept_at = store.record_held_resolution(&keep).unwrap();
    assert!(kept_at > keep.hold.summary.generation);

    // Abort at COMMIT, after the audit insert completed successfully.
    admin.batch_execute(
        "CREATE FUNCTION public.fail_held_resolution() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'fixture deferred held resolution failure'; END $$;
         CREATE CONSTRAINT TRIGGER fail_held_resolution AFTER INSERT ON flow_native_v1.held_resolution
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.fail_held_resolution();",
    ).unwrap();
    assert!(
        matches!(store.record_held_resolution(&request), Err(Error::Database(err))
        if err.as_db_error().is_some_and(|e| e.message() == "fixture deferred held resolution failure"))
    );
    #[cfg(target_os = "linux")]
    assert_eq!(
        peer_record(store, &request),
        Err(HeldResolutionError::DecisionUnconfirmed)
    );
    // Read from a separate connection without replaying the unconfirmed abandon.
    assert_eq!(
        reader.lookup_held_resolutions(id).unwrap(),
        [(keep.clone(), kept_at)]
    );
    assert_eq!(
        reader.inspect_hold(id).unwrap().as_ref(),
        Some(&request.hold)
    );
    assert_eq!(invocation_state(admin, FAILED), before);
    assert_eq!(reader.lookup(FAILED).unwrap().as_ref(), Some(&receipt));
    admin
        .batch_execute(
            "DROP TRIGGER fail_held_resolution ON flow_native_v1.held_resolution;
         DROP FUNCTION public.fail_held_resolution();",
        )
        .unwrap();

    // A rolled-back abandon must not veto recording. Leave the decision
    // unspent so restore can inspect its history along with the later veto.
    assert!(store.record_deliberate_repeat(&repeat).unwrap());
    #[cfg(target_os = "linux")]
    let abandoned_at = peer_record(store, &request).unwrap();
    #[cfg(not(target_os = "linux"))]
    let abandoned_at = store.record_held_resolution(&request).unwrap();
    // PostgreSQL sequences may leave gaps after an aborted transaction.
    assert!(abandoned_at > kept_at);
    assert_eq!(store.record_held_resolution(&keep).unwrap(), kept_at);
    assert_eq!(
        store.record_held_resolution(&request).unwrap(),
        abandoned_at
    );
    #[cfg(target_os = "linux")]
    {
        assert_eq!(peer_record(store, &keep), Ok(kept_at));
        assert_eq!(peer_record(store, &request), Ok(abandoned_at));
    }
    assert!(matches!(
        store.record_held_resolution(&HeldResolutionRequest {
            reason: key("different-reason"),
            ..request.clone()
        }),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        reader.lookup_held_resolutions(id).unwrap(),
        [(keep, kept_at), (request.clone(), abandoned_at)]
    );
    assert_eq!(reader.lookup(FAILED).unwrap(), Some(receipt));
    assert_eq!(reader.pending_outcomes(32).unwrap(), outbox);
    assert_eq!(invocation_state(admin, FAILED), before);
    assert_eq!(
        reader.inspect_hold(id).unwrap().as_ref(),
        Some(&request.hold)
    );
    assert_eq!(reader.lookup_hold_release(id).unwrap(), None);
    assert_no_repeat_claim(store, &repeat, worker, &pins, &intent);
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn postgres_held_resolution_rolls_back_and_arbitrates() {
    let mut admin = client();
    let source = authority();
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let reader = PostgresTasks::attach(client(), source.clone()).unwrap();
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
    let base = request(&policy, &readers, Some(&ids));
    let selection = |consumer| CaptureSelectionRequest { consumer, ..base };
    rollback_and_history(&mut admin, &mut store, &worker, &selection(FAILED));

    for (non_start, route) in [(true, "non-start"), (false, "repeat")] {
        for order in ["veto-record", "veto-use", "transfer-first"] {
            let run = format!("{route}-{order}");
            let selection = CaptureSelectionRequest {
                consumer: &run,
                ..base
            };
            let (repeat, _, intent) = seed_pair(&mut store, &worker, &selection, !non_start);
            let request = abandon(repeat.original.clone());
            let id = &request.hold.summary.invocation;
            let writes = &request.hold.writes;
            let replacement_id = repeat.replacement.clone();
            let replacement = Replacement::new(&mut store, repeat, non_start);
            let recorded = order != "veto-record";
            let before = invocation_state(&mut admin, &run);
            let candidate_before = invocation_state(&mut admin, &replacement_id.run);
            assert!(before.3 > 0);

            if order == "transfer-first" {
                let keep = keep_held(&request);
                let kept_at = store.record_held_resolution(&keep).unwrap();
                assert!(replacement.record(&mut store).unwrap());
                let (fence, stale) = race(
                    &mut admin,
                    &source,
                    replacement.use_table(),
                    |mut one| {
                        replacement
                            .reserve(&mut one, &worker, &intent, writes)
                            .unwrap()
                            .unwrap()
                    },
                    |mut two| two.record_held_resolution(&request),
                    || {
                        assert_eq!(
                            reader.inspect_hold(id).unwrap().as_ref(),
                            Some(&request.hold)
                        )
                    },
                );
                assert_eq!(fence.invocation, replacement_id);
                assert_eq!(fence.epoch, 1);
                assert_stale(stale);
                assert_eq!(reader.inspect_hold(id).unwrap(), None);
                assert_eq!(store.record_held_resolution(&keep).unwrap(), kept_at);
                #[cfg(target_os = "linux")]
                assert_eq!(peer_record(&mut store, &keep), Ok(kept_at));
                assert_eq!(
                    reader.lookup_held_resolutions(id).unwrap(),
                    [(keep, kept_at)]
                );
            } else {
                if recorded {
                    assert!(replacement.record(&mut store).unwrap());
                }
                let (abandoned_at, denied) = race(
                    &mut admin,
                    &source,
                    "held_resolution",
                    |mut one| one.record_held_resolution(&request).unwrap(),
                    |mut two| {
                        if recorded {
                            replacement
                                .reserve(&mut two, &worker, &intent, writes)
                                .map(|fence| fence.is_some())
                        } else {
                            replacement.record(&mut two)
                        }
                    },
                    || assert!(reader.lookup_held_resolutions(id).unwrap().is_empty()),
                );
                assert!(
                    matches!(
                        denied,
                        Ok(false) | Err(Error::Rejected(Rejection::Stale | Rejection::Conflict))
                    ),
                    "{denied:?}"
                );
                assert_eq!(
                    reader.inspect_hold(id).unwrap().as_ref(),
                    Some(&request.hold)
                );
                assert_eq!(
                    invocation_state(&mut admin, &replacement_id.run),
                    candidate_before
                );
                assert_eq!(
                    reader.lookup_held_resolutions(id).unwrap(),
                    [(request.clone(), abandoned_at)]
                );
                assert_scoped_claim(&mut store, &format!("probe-{run}"), writes, &worker, false);
            }
            replacement.assert_retained(&reader, id, recorded);
            assert_eq!(invocation_state(&mut admin, &run), before);
            assert_eq!(reader.lookup_hold_release(id).unwrap(), None);
        }
    }
    assert_scoped_claim(
        &mut store,
        "resolution-disjoint",
        &writes("disjoint"),
        &worker,
        true,
    );

    for (abandon_first, run) in [(true, ABANDON_THEN_RESULT), (false, "result-then-abandon")] {
        let (repeat, _, intent) = seed_pair(&mut store, &worker, &selection(run), true);
        let request = abandon(repeat.original);
        let id = &request.hold.summary.invocation;
        let reconcile = reconciliation_request(&store, run);
        let mut history = vec![];
        let accepted = if abandon_first {
            let mut peer = PostgresTasks::attach(client(), source.clone()).unwrap();
            store
                .reconcile_consumption(&reconcile, |_| {
                    // Verification runs after preflight and outside the write transaction.
                    history.push((
                        request.clone(),
                        peer.record_held_resolution(&request).unwrap(),
                    ));
                    true
                })
                .unwrap()
        } else {
            let (accepted, stale) = race(
                &mut admin,
                &source,
                "consumption_reconciliation",
                |mut one| one.reconcile_consumption(&reconcile, |_| true).unwrap(),
                |mut two| two.record_held_resolution(&request),
                || assert_eq!(reader.lookup(run).unwrap(), None),
            );
            assert_stale(stale);
            accepted
        };
        if abandon_first {
            assert_eq!(
                store.record_held_resolution(&request).unwrap(),
                history[0].1
            );
        }
        assert_eq!(reader.lookup_held_resolutions(id).unwrap(), history);
        assert_eq!(reader.inspect_hold(id).unwrap(), None);
        assert_eq!(reader.lookup(run).unwrap(), Some(accepted.receipt));
        for input in &ids {
            assert_eq!(
                reader
                    .consumed_input(intent.scope(), input)
                    .unwrap()
                    .as_deref(),
                Some(run)
            );
        }
    }
}

#[test]
#[ignore = "requires a dedicated PostgreSQL clone of the held-resolution fixture"]
fn postgres_restore_retains_held_resolution_history() {
    let mut admin = client();
    let source = authority();
    PostgresTasks::stage_restore(&mut admin, &source).unwrap();
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();
    let mut staged = PostgresTasks::attach(client(), source.clone()).unwrap();
    let id = invocation(FAILED, "", String::new()).id;
    let request = abandon(staged.inspect_hold(&id).unwrap().unwrap());
    let history = staged.lookup_held_resolutions(&id).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].0, keep_held(&request));
    assert_eq!(history[1].0, request);
    assert!(history[1].1 > history[0].1 && history[0].1 > request.hold.summary.generation);
    let receipt = staged.lookup(FAILED).unwrap().unwrap();
    let repeat = staged.lookup_deliberate_repeat(&id).unwrap().unwrap();
    assert_eq!(repeat.original, request.hold);
    assert!(matches!(
        staged.record_held_resolution(&request),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let reconciled_id = invocation(ABANDON_THEN_RESULT, "", String::new()).id;
    let reconciled = staged
        .lookup_consumption_reconciliation(&reconciled_id)
        .unwrap()
        .unwrap();
    let reconciled_history = staged.lookup_held_resolutions(&reconciled_id).unwrap();
    assert_eq!(reconciled_history.len(), 1);
    assert_eq!(reconciled_history[0].0, abandon(reconciled.original.hold));
    assert_eq!(staged.inspect_hold(&reconciled_id).unwrap(), None);

    // Change only the reason, retaining both generations and all SQL references.
    let generation = request.hold.summary.generation;
    for reason in ["altered-after-dump", request.reason.as_str()] {
        assert_eq!(admin.execute(
            "UPDATE flow_native_v1.held_resolution SET reason = $1 WHERE hold_generation = $2 AND action = 'abandon'",
            &[&reason, &generation],
        ).unwrap(), 1);
        if reason != request.reason.as_str() {
            assert!(matches!(
                staged.lookup_held_resolutions(&id),
                Err(Error::Invariant)
            ));
            assert!(matches!(
                PostgresTasks::validate_restore(&mut admin, &source),
                Err(Error::Invariant)
            ));
        }
    }
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();
    let fresh = deployment("held-resolution-restored");
    PostgresTasks::activate_restore(&mut admin, &source, &fresh).unwrap();
    let mut restored = PostgresTasks::attach(client(), fresh).unwrap();
    assert!(matches!(
        staged.lookup_held_resolutions(&id),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_stale(restored.record_held_resolution(&request));
    assert_eq!(restored.lookup_held_resolutions(&id).unwrap(), history);
    assert_eq!(
        restored.lookup_held_resolutions(&reconciled_id).unwrap(),
        reconciled_history
    );
    assert_eq!(restored.lookup(FAILED).unwrap(), Some(receipt));
    assert_eq!(restored.inspect_hold(&id).unwrap(), Some(request.hold));
    assert_eq!(
        restored.lookup_deliberate_repeat(&id).unwrap(),
        Some(repeat)
    );
    let worker = restored.register_worker("restored-worker").unwrap();
    assert_scoped_claim(
        &mut restored,
        "restored-resolution-overlap",
        &writes(FAILED),
        &worker,
        false,
    );
    assert_scoped_claim(
        &mut restored,
        "restored-resolution-disjoint",
        &writes("restore-disjoint"),
        &worker,
        true,
    );
}
