//! Output representation and input availability (guard 8) on every backend.
//!
//! The engine never touches an artifact store: an external value is a
//! reference to bytes its worker made durable first. These cases therefore
//! need no bytes; the cases that do (write faults, lost acknowledgements
//! around a real store) are `flow_artifacts::conformance`.

use super::*;
use flow_store_api::{ArtifactRef, InputFault, InputFaultState, Representation};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "several_slots_mix_inline_and_external_values_under_one_acceptance",
            mixed_slots,
        ),
        (
            "one_producer_bound_to_several_parameters_is_one_dependency",
            repeated_binding,
        ),
        (
            "an_input_in_an_unreachable_store_refuses_that_worker_only",
            unreachable_store,
        ),
        (
            "unavailable_committed_bytes_are_recorded_and_block_consumers_until_restored",
            unavailable_after_commit,
        ),
        (
            "returning_an_attempt_survives_unknown_commits_and_a_restart",
            return_durability,
        ),
        (
            "a_returned_once_attempt_gives_back_its_scopes_and_admission",
            returned_once,
        ),
        (
            "a_bound_external_output_is_verified_in_its_store_and_guarded_like_any_input",
            linked_external,
        ),
    ]
}

const STORE: &str = "store-a";

fn capability(stores: &[&str]) -> String {
    serde_json::json!({ decide::CAPABILITY_ARTIFACT_STORES: stores }).to_string()
}

fn artifact(store: &str, bytes: &[u8]) -> ArtifactRef {
    ArtifactRef {
        store: store.into(),
        digest: blob_digest(bytes),
        size: bytes.len() as i64,
    }
}

fn slot(name: &str, required: bool) -> SlotContract {
    SlotContract {
        slot: name.into(),
        codec_contract: codec(),
        required,
        keyed: false,
    }
}

fn data(name: &str, predecessor: &str, slot: &str) -> TaskSpec {
    let mut spec = task(name);
    spec.after = vec![EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some(slot.into()),
        parameter: Some("x".into()),
        optional: false,
        binding: 0,
    }];
    spec
}

/// A producer whose `return` value is external in `STORE`, accepted as `commit`.
fn external_producer<S: Store>(e: &mut Engine<S>, run: &Submitted, worker: &str, commit: &str) {
    let admitted = admit(e, worker, &id(run, "producer"));
    let mut envelope = succeed(&admitted, commit);
    envelope.outputs = vec![Output::external(
        "return",
        &codec(),
        artifact(STORE, b"large value"),
    )];
    e.complete(&envelope).unwrap();
}

fn mixed_slots<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut producer = task("producer");
    producer.outputs = vec![
        slot("large", true),
        slot("optional", false),
        slot("small", true),
    ];
    let run = e
        .submit(
            &plan_of(vec![
                producer,
                data("reads-large", "producer", "large"),
                data("reads-small", "producer", "small"),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e
        .register_worker_with("worker", "host", &capability(&[STORE]))
        .unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "producer"));
    let large = artifact(STORE, b"bytes that live in the artifact store");
    let mut good = succeed(&admitted, "p");
    good.outputs = vec![
        Output::external("large", &codec(), large.clone()),
        Output::inline("small", &codec(), *b"7"),
    ];

    let with = |change: &dyn Fn(&mut ArtifactRef)| {
        let mut envelope = good.clone();
        let mut reference = large.clone();
        change(&mut reference);
        envelope.outputs[0] = Output::external("large", &codec(), reference);
        envelope
    };
    let object_bytes = e.limits().object_bytes as i64;
    for malformed in [
        with(&|r| r.digest = "sha256:short".into()),
        with(&|r| r.store = "not a key".into()),
        with(&|r| r.size = -1),
        with(&|r| r.size = object_bytes + 1),
    ] {
        rejected(e.complete(&malformed), Rejection::Invalid);
    }
    // Required outputs commit together or not at all, whatever their placement.
    let mut partial = good.clone();
    partial.outputs.truncate(1);
    let mut failed = fail(&admitted, "p", "error");
    failed.outputs = good.outputs.clone();
    for refused in [&partial, &failed] {
        rejected(e.complete(refused), Rejection::Conflict);
    }
    assert!(e.outputs("p").unwrap().is_empty());

    let receipt = e.complete(&good).unwrap();
    let stored = e.outputs("p").unwrap();
    assert_eq!(stored.len(), 2);
    let (external, inline) = (&stored[0], &stored[1]);
    assert_eq!(external.slot, "large");
    assert_eq!(external.representation, Representation::External);
    assert_eq!(external.artifact(), Some(large.clone()));
    assert!(external.bytes.is_empty(), "the row never holds the bytes");
    assert_eq!(
        (external.size, external.digest.as_str()),
        (large.size, large.digest.as_str())
    );
    assert_eq!(external.codec_contract, codec());
    assert_eq!(inline.slot, "small");
    assert_eq!(inline.representation, Representation::Inline);
    assert_eq!((inline.store.as_ref(), inline.artifact()), (None, None));
    assert_eq!((inline.bytes.as_slice(), inline.size), (&b"7"[..], 1));
    assert_eq!(inline.digest, blob_digest(b"7"));
    // The passive view is the same rows without any value.
    let heads = e.output_heads("p").unwrap();
    assert_eq!(heads, [external.head(), inline.head()]);

    // Replay is decided from retained metadata: the identical envelope gets
    // its receipt; the same value placed differently is another outcome.
    assert_eq!(e.complete(&good).unwrap(), receipt);
    let elsewhere = with(&|r| r.store = "store-b".into());
    let mut inlined = good.clone();
    inlined.outputs[1] = Output::external("small", &codec(), artifact(STORE, b"7"));
    for different in [&elsewhere, &inlined] {
        rejected(e.complete(different), Rejection::Conflict);
    }
    assert_eq!(e.outputs("p").unwrap(), stored);

    // Each consumer binds its own slot of the one acceptance.
    for (task, slot) in [("reads-large", "large"), ("reads-small", "small")] {
        let admitted = admit(&mut e, &worker, &id(&run, task));
        assert_eq!(admitted.inputs[0].edge.slot.as_deref(), Some(slot));
        assert_eq!(
            admitted.inputs[0].evidence.as_ref().unwrap().commit,
            receipt.completion.commit
        );
    }
}

fn repeated_binding<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut producer = task("producer");
    producer.outputs = vec![slot("left", true), slot("right", true)];
    let bind = |slot: &str, parameter: &str, binding: i64| EdgeSpec {
        predecessor: "producer".into(),
        kind: EdgeKind::Data,
        slot: Some(slot.into()),
        parameter: Some(parameter.into()),
        optional: false,
        binding,
    };
    let mut consumer = task("consumer");
    consumer.after = vec![
        bind("right", "a", 0),
        bind("left", "b", 1),
        bind("right", "c", 2),
    ];
    let mut misnumbered = consumer.clone();
    misnumbered.after[1].binding = 2;
    match e.submit(
        &plan_of(vec![producer.clone(), misnumbered]),
        &request("misnumbered"),
    ) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "EDGE_ORDER"),
        other => panic!("expected EDGE_ORDER, got {other:?}"),
    }
    let run = e
        .submit(&plan_of(vec![consumer, producer]), &request("one-run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    // One producer is one dependency, however many parameters it feeds.
    assert_eq!(
        state(&mut e, &id(&run, "consumer")),
        InvocationState::Waiting
    );
    let admitted = admit(&mut e, &worker, &id(&run, "producer"));
    let mut done = succeed(&admitted, "p");
    done.outputs = vec![
        Output::inline("left", &codec(), *b"1"),
        Output::inline("right", &codec(), *b"2"),
    ];
    e.complete(&done).unwrap();
    assert_eq!(state(&mut e, &id(&run, "consumer")), InvocationState::Ready);
    let explained = e
        .explain(&id(&run, "consumer"), "observer")
        .unwrap()
        .unwrap();
    assert_eq!(explained.predecessors.len(), 1);
    let admitted = admit(&mut e, &worker, &id(&run, "consumer"));
    let bound: Vec<_> = admitted
        .inputs
        .iter()
        .map(|input| {
            (
                input.edge.parameter.as_deref().unwrap(),
                input.edge.slot.as_deref().unwrap(),
                input.edge.binding,
                input.evidence.as_ref().unwrap().commit.as_str(),
            )
        })
        .collect();
    assert_eq!(
        bound,
        [
            ("a", "right", 0, "p"),
            ("b", "left", 1, "p"),
            ("c", "right", 2, "p")
        ]
    );
}

fn unreachable_store<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut inline_producer = task("inline-producer");
    inline_producer.outputs = vec![slot("return", true)];
    let run = e
        .submit(
            &plan_of(vec![
                data("a-consumer", "producer", "return"),
                data("inline-consumer", "inline-producer", "return"),
                inline_producer,
                task("producer"),
                task("unrelated"),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let with_access = e
        .register_worker_with("near", "host", &capability(&[STORE]))
        .unwrap();
    let elsewhere = e
        .register_worker_with("far", "other-host", &capability(&["store-b"]))
        .unwrap();
    let without = e.register_worker("plain", "third-host").unwrap();
    external_producer(&mut e, &run, &with_access, "p");
    let admitted = admit(&mut e, &without, &id(&run, "inline-producer"));
    e.complete(&succeed(&admitted, "i")).unwrap();

    let consumer = id(&run, "a-consumer");
    for worker in [&elsewhere, &without] {
        assert_eq!(
            verdict(&mut e, &consumer, worker),
            Verdict::Refuse(Refusal::InputUnreachable)
        );
        // A targeted claim reports the per-task refusal, as guards 5 and 6 do.
        match e.claim(worker, &Selector::only(&consumer), LEASE) {
            Err(Error::Refused(Refusal::InputUnreachable)) => {}
            other => panic!("expected a refused claim, got {other:?}"),
        }
    }
    let unchanged = row(&mut e, &consumer);
    assert_eq!(
        (unchanged.state, unchanged.epoch),
        (InvocationState::Ready, 0),
        "a refusal writes nothing"
    );
    assert!(e.unavailable_inputs(None, 10).unwrap().is_empty());
    // The refused candidate does not hide the work this worker can do: an
    // inline input needs no store at all.
    let mut taken = Vec::new();
    while let Some(admitted) = e.claim(&without, &Selector::default(), LEASE).unwrap() {
        taken.push(admitted.invocation.id.task.clone());
    }
    taken.sort();
    assert_eq!(taken, ["inline-consumer", "unrelated"]);
    assert_eq!(
        verdict(&mut e, &consumer, &with_access),
        Verdict::Admit,
        "the worker that registered the store is admitted"
    );
    let admitted = admit(&mut e, &with_access, &consumer);
    assert_eq!(admitted.inputs[0].evidence.as_ref().unwrap().commit, "p");
}

fn unavailable_after_commit<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut retried = data("first", "producer", "return");
    retried.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    let mut mixed = data("second", "producer", "return");
    mixed.after.insert(
        0,
        EdgeSpec {
            predecessor: "inline".into(),
            kind: EdgeKind::Data,
            slot: Some("return".into()),
            parameter: Some("y".into()),
            optional: false,
            binding: 0,
        },
    );
    let run = e
        .submit(
            &plan_of(vec![retried, mixed, task("inline"), task("producer")]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e
        .register_worker_with("worker", "host", &capability(&[STORE]))
        .unwrap();
    let other = e
        .register_worker_with("other", "host", &capability(&[STORE]))
        .unwrap();
    external_producer(&mut e, &run, &worker, "p");
    let admitted = admit(&mut e, &worker, &id(&run, "inline"));
    e.complete(&succeed(&admitted, "i")).unwrap();
    let produced = (e.lookup("p").unwrap(), e.outputs("p").unwrap());

    let (first, second) = (id(&run, "first"), id(&run, "second"));
    let admitted = admit(&mut e, &worker, &first);
    let missing = |predecessor: &str| InputReport {
        predecessor: predecessor.into(),
        fault: InputFault::Missing,
    };
    // Only an external input of this very attempt can be reported.
    let held = admit(&mut e, &other, &second);
    for refused in [
        vec![missing("inline")],
        vec![missing("nobody")],
        vec![missing("producer"), missing("producer")],
    ] {
        rejected(
            e.return_unavailable(&held.fence, &refused),
            Rejection::Conflict,
        );
    }
    rejected(e.return_unavailable(&held.fence, &[]), Rejection::Invalid);
    let mut stale = admitted.fence.clone();
    stale.epoch += 1;
    rejected(
        e.return_unavailable(&stale, &[missing("producer")]),
        Rejection::Stale,
    );
    assert!(e.unavailable_inputs(None, 10).unwrap().is_empty());
    e.complete(&succeed(&held, "s")).unwrap();

    let events = e.events(100).unwrap().len();
    e.return_unavailable(&admitted.fence, &[missing("producer")])
        .unwrap();
    // The condition is a record against the output, not a retry.
    let records = e.unavailable_inputs(None, 10).unwrap();
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(
        (record.commit.as_str(), record.slot.as_str(), record.state),
        ("p", "return", InputFaultState::Open)
    );
    assert_eq!(
        (
            record.fault,
            record.task.as_str(),
            record.epoch,
            record.reports
        ),
        (InputFault::Missing, "first", 1, 1)
    );
    let returned = row(&mut e, &first);
    assert_eq!(
        (returned.state, returned.epoch, returned.retries_used),
        (InvocationState::Ready, 1, 0),
        "no retry budget is used and nothing is scheduled"
    );
    assert_eq!(returned.failure, None);
    let recorded = e.events(100).unwrap();
    assert_eq!(recorded.len(), events + 1);
    let last = recorded.last().unwrap();
    assert_eq!(
        (last.task.as_str(), last.epoch, last.kind, &last.commit),
        ("first", 1, EventKind::InputUnavailable, &None)
    );
    let page = e.run_page(&run.run, None, 10).unwrap();
    let attempt = page
        .tasks
        .iter()
        .find(|(row, _)| row.id.task == "first")
        .and_then(|(_, attempt)| attempt.clone())
        .unwrap();
    assert_eq!(
        (
            attempt.state,
            attempt.failure_class.as_deref(),
            &attempt.commit
        ),
        (
            AttemptState::Failed,
            Some(decide::FAILURE_INPUT_UNAVAILABLE),
            &None
        )
    );
    // The producer's acceptance and its rows are exactly what they were.
    assert_eq!((e.lookup("p").unwrap(), e.outputs("p").unwrap()), produced);
    assert_eq!(
        state(&mut e, &id(&run, "producer")),
        InvocationState::Succeeded
    );

    // No worker is dispatched it, now or after any amount of time.
    let waiting = Verdict::Wait(Wait::InputUnavailable {
        predecessor: "producer".into(),
        slot: "return".into(),
        commit: "p".into(),
        fault: InputFault::Missing,
    });
    for _ in 0..2 {
        for asking in [&worker, &other] {
            assert_eq!(verdict(&mut e, &first, asking), waiting);
            assert!(claim(&mut e, asking, &first).is_none());
            assert!(
                e.claim(asking, &Selector::default(), LEASE)
                    .unwrap()
                    .is_none()
            );
        }
        h.controls.advance(10 * DELAY);
    }
    // The returned fence is spent: it can neither complete nor renew.
    rejected(e.complete(&succeed(&admitted, "f")), Rejection::Stale);
    rejected(e.renew(&admitted.fence, LEASE), Rejection::Stale);
    // Returning again is the same recorded fact, not a second report.
    e.return_unavailable(&admitted.fence, &[missing("producer")])
        .unwrap();
    assert_eq!(e.unavailable_inputs(None, 10).unwrap(), records);
    // Its only ready task waits for the bytes: the run lists as blocked.
    let listed = |e: &mut Engine<_>, state| {
        e.list_runs(&RunListing {
            state: Some(state),
            limit: 10,
            ..RunListing::default()
        })
        .unwrap()
        .len()
    };
    assert_eq!(listed(&mut e, RunState::Blocked), 1);
    assert_eq!(listed(&mut e, RunState::Active), 0);

    // Only a recorded verification lets consumers run again.
    assert!(!e.restore_input("p", "other-slot").unwrap());
    assert!(e.restore_input("p", "return").unwrap());
    assert!(!e.restore_input("p", "return").unwrap());
    assert!(e.unavailable_inputs(None, 10).unwrap().is_empty());
    assert_eq!(listed(&mut e, RunState::Active), 1);
    assert_eq!(verdict(&mut e, &first, &other), Verdict::Admit);
    let again = admit(&mut e, &other, &first);
    assert_eq!(again.fence.epoch, 2);

    // A later fault reopens the same record and counts.
    e.return_unavailable(
        &again.fence,
        &[InputReport {
            predecessor: "producer".into(),
            fault: InputFault::Corrupt,
        }],
    )
    .unwrap();
    let reopened = e.unavailable_inputs(None, 10).unwrap();
    assert_eq!(
        (
            reopened[0].fault,
            reopened[0].epoch,
            reopened[0].reports,
            reopened[0].cleared_at_ms
        ),
        (InputFault::Corrupt, 2, 2, None)
    );
    assert!(e.restore_input("p", "return").unwrap());
    let last = admit(&mut e, &worker, &first);
    assert_eq!(last.fence.epoch, 3);
    e.complete(&succeed(&last, "f")).unwrap();
    assert_eq!(row(&mut e, &first).retries_used, 0);
}

fn return_durability<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &plan_of(vec![
                data("consumer", "producer", "return"),
                task("producer"),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e
        .register_worker_with("worker", "host", &capability(&[STORE]))
        .unwrap();
    external_producer(&mut e, &run, &worker, "p");
    let consumer = id(&run, "consumer");
    let report = [InputReport {
        predecessor: "producer".into(),
        fault: InputFault::Missing,
    }];

    // The commit is lost: nothing is recorded and the attempt is still live.
    let admitted = admit(&mut e, &worker, &consumer);
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(
        e.return_unavailable(&admitted.fence, &report),
        Err(Error::CommitUnknown)
    ));
    assert!(e.unavailable_inputs(None, 10).unwrap().is_empty());
    assert_eq!(state(&mut e, &consumer), InvocationState::Running);
    // Only the acknowledgement is lost: the repeat finds the fact recorded.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.return_unavailable(&admitted.fence, &report),
        Err(Error::CommitUnknown)
    ));
    e.return_unavailable(&admitted.fence, &report).unwrap();
    let records = e.unavailable_inputs(None, 10).unwrap();
    assert_eq!((records.len(), records[0].reports), (1, 1));
    drop(e);

    // A restarted process reads the same condition from the store.
    let mut e = h.engine();
    assert_eq!(e.unavailable_inputs(None, 10).unwrap(), records);
    assert!(matches!(
        verdict(&mut e, &consumer, &worker),
        Verdict::Wait(Wait::InputUnavailable { .. })
    ));
    assert!(claim(&mut e, &worker, &consumer).is_none());
    // A new incarnation does not clear it either.
    e.deactivate().unwrap();
    e.activate().unwrap();
    let worker = e
        .register_worker_with("worker", "host", &capability(&[STORE]))
        .unwrap();
    assert!(claim(&mut e, &worker, &consumer).is_none());
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.restore_input("p", "return"),
        Err(Error::CommitUnknown)
    ));
    assert!(
        !e.restore_input("p", "return").unwrap(),
        "already cleared by the commit whose acknowledgement was lost"
    );
    assert_eq!(admit(&mut e, &worker, &consumer).fence.epoch, 2);
}

fn returned_once<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut consumer = data("consumer", "producer", "return");
    consumer.writes = vec![WriteScope::asset("orders", None)];
    consumer.once = true;
    let mut rival = task("rival");
    rival.writes = vec![WriteScope::asset("orders", None)];
    let run = e
        .submit(
            &plan_of(vec![consumer, task("producer")]),
            &request("one-run"),
        )
        .unwrap();
    let other = e
        .submit(&plan_of(vec![rival]), &request("other-run"))
        .unwrap();
    let worker = e
        .register_worker_with("worker", "host", &capability(&[STORE]))
        .unwrap();
    external_producer(&mut e, &run, &worker, "p");
    let consumer = id(&run, "consumer");
    let admitted = admit(&mut e, &worker, &consumer);
    assert!(matches!(
        verdict(&mut e, &id(&other, "rival"), &worker),
        Verdict::Wait(Wait::ScopeReserved { .. })
    ));
    e.return_unavailable(
        &admitted.fence,
        &[InputReport {
            predecessor: "producer".into(),
            fault: InputFault::Corrupt,
        }],
    )
    .unwrap();
    // The body provably never started: the scope is free and the admission
    // void, so nothing is held and no resolution is needed.
    assert!(e.holds(None, 10).unwrap().is_empty());
    let rival = admit(&mut e, &worker, &id(&other, "rival"));
    let mut done = succeed(&rival, "r");
    done.outputs = vec![Output::inline("return", &codec(), *b"null")];
    e.complete(&done).unwrap();
    // Guard 8 answers before the once admission could be consumed again.
    assert!(claim(&mut e, &worker, &consumer).is_none());
    assert!(e.restore_input("p", "return").unwrap());
    let again = admit(&mut e, &worker, &consumer);
    assert_eq!(again.fence.epoch, 2);
    e.complete(&succeed(&again, "c")).unwrap();
    let view = e.explain(&consumer, &worker).unwrap().unwrap();
    assert_eq!(view.invocation.state, InvocationState::Succeeded);
}

/// Linked runs and restore read a parent's external output through the
/// artifact check, never through the row, and a consumer of a bound
/// external output passes guard 8 like a consumer of its own run's.
fn linked_external<B: Backend>(h: &mut Harness<B>) {
    use crate::link::{Action, Rerun};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let present = Arc::new(AtomicBool::new(true));
    let check: ArtifactCheck = {
        let present = present.clone();
        Arc::new(move |artifact: &ArtifactRef| {
            artifact.store == STORE && present.load(Ordering::SeqCst)
        })
    };
    let refused = |result: Result<link::RerunDecision>| match result {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "RERUN_MISSING_PREREQUISITE"),
        other => panic!("expected a missing prerequisite, got {other:?}"),
    };
    let mut e = h.engine();
    let plan = plan_of(vec![
        data("consumer", "producer", "return"),
        task("producer"),
    ]);
    let parent = e.submit(&plan, &request("parent")).unwrap();
    let near = e
        .register_worker_with("near", "host", &capability(&[STORE]))
        .unwrap();
    let plain = e.register_worker("plain", "other-host").unwrap();
    external_producer(&mut e, &parent, &near, "p");
    let admitted = admit(&mut e, &near, &id(&parent, "consumer"));
    e.complete(&succeed(&admitted, "c")).unwrap();

    // Binding needs the bytes confirmed where they live: an engine with no
    // check, or a store that no longer has them, has no retained output.
    let selection = Rerun {
        parent: "parent".into(),
        seeds: vec!["consumer".into()],
        downstream: false,
        upstream: false,
        partitions: None,
    };
    refused(e.preview_rerun(&plan, &selection));
    e.verify_artifacts_with(check.clone());
    present.store(false, Ordering::SeqCst);
    refused(e.preview_rerun(&plan, &selection));
    present.store(true, Ordering::SeqCst);
    let (linked, decision) = e.rerun(&plan, &request("linked"), &selection).unwrap();
    let bound = decision.task("producer").unwrap();
    assert_eq!(
        (bound.action, bound.commit.as_deref()),
        (Action::Bind, Some("p"))
    );

    // Guard 8 reads the bound acceptance's output row.
    let consumer = id(&linked, "consumer");
    assert_eq!(
        verdict(&mut e, &consumer, &plain),
        Verdict::Refuse(Refusal::InputUnreachable)
    );
    assert_eq!(verdict(&mut e, &consumer, &near), Verdict::Admit);
    let admitted = admit(&mut e, &near, &consumer);
    assert_eq!(admitted.inputs[0].evidence.as_ref().unwrap().commit, "p");
    // The bytes are gone when the linked consumer fetches them: the record
    // is against the parent's output and blocks the linked consumer.
    present.store(false, Ordering::SeqCst);
    e.return_unavailable(
        &admitted.fence,
        &[InputReport {
            predecessor: "producer".into(),
            fault: InputFault::Missing,
        }],
    )
    .unwrap();
    let records = e.unavailable_inputs(None, 10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        (
            records[0].commit.as_str(),
            records[0].run.as_str(),
            records[0].state
        ),
        ("p", "linked", InputFaultState::Open)
    );
    assert_eq!(
        verdict(&mut e, &consumer, &near),
        Verdict::Wait(Wait::InputUnavailable {
            predecessor: "producer".into(),
            slot: "return".into(),
            commit: "p".into(),
            fault: InputFault::Missing,
        })
    );
    refused(e.preview_rerun(&plan, &selection));

    // Restore validates the same way: the parent's own success and the
    // linked run's binding both depend on the stored object.
    e.deactivate().unwrap();
    let mut copy = h.restore_copy();
    let mut restored = copy.engine();
    let unverified = restored.validate_restore().unwrap();
    assert_eq!(unverified.bindings, 1);
    assert_eq!(unverified.problems.len(), 2, "{:?}", unverified.problems);
    restored.verify_artifacts_with(check.clone());
    assert_eq!(restored.validate_restore().unwrap().problems.len(), 2);
    match restored.activate_restored() {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "RESTORE_REFERENCE"),
        other => panic!("expected a refused activation, got {other:?}"),
    }
    present.store(true, Ordering::SeqCst);
    assert!(restored.validate_restore().unwrap().problems.is_empty());
    assert!(restored.activate_restored().unwrap().active);
    // The open record carried over; clearing it dispatches the consumer.
    let worker = restored
        .register_worker_with("after", "host", &capability(&[STORE]))
        .unwrap();
    assert!(matches!(
        verdict(&mut restored, &consumer, &worker),
        Verdict::Wait(Wait::InputUnavailable { .. })
    ));
    assert!(restored.restore_input("p", "return").unwrap());
    let admitted = admit(&mut restored, &worker, &consumer);
    assert_eq!(admitted.inputs[0].evidence.as_ref().unwrap().commit, "p");
}
