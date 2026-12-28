//! The run context (`run.context`, AU-03): why a run started, stored with
//! the run, handed to every admission, and part of the run's identity, so
//! the same run key with a changed context conflicts (R32-S14, the payload
//! clause), on every backend.

use super::*;
use serde_json::json;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_run_context_is_stored_admitted_and_a_changed_one_conflicts",
            stored_admitted_and_conflicting,
        ),
        (
            "a_run_context_is_a_bounded_canonical_object_whose_digest_is_the_parameters",
            bounded_and_canonical,
        ),
        (
            "a_linked_rerun_carries_its_parents_run_context_unless_given_its_own",
            linked_rerun_carries_context,
        ),
    ]
}

fn tick(key: &str, day: &str) -> String {
    context_document(&json!({
        "automation": "nightly-orders",
        "kind": "schedule",
        "key": key,
        "scheduled_at": "2026-12-25T02:00:00Z",
        "interval": {"start": "2026-12-24T02:00:00Z", "end": "2026-12-25T02:00:00Z"},
        "params": {"day": day},
    }))
    .unwrap()
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn stored<S: Store>(e: &mut Engine<S>, run: &str) -> Option<String> {
    e.run_page(run, None, 1)
        .unwrap()
        .run
        .unwrap_or_else(|| panic!("run {run} exists"))
        .context
}

fn rows<S: Store>(e: &mut Engine<S>) -> Vec<RunRow> {
    e.runs(None, 256).unwrap()
}

fn stored_admitted_and_conflicting<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    let context = tick("20261225T020000Z", "2026-12-25");
    let request =
        RunRequest::with_context(Some("nightly:20261225T020000Z".into()), context.clone());
    assert_eq!(request.parameters, context_digest(&context));
    let first = e.submit(&plan, &request).unwrap();
    assert!(!first.replayed);
    assert_eq!(stored(&mut e, &first.run), Some(context.clone()));

    // The same key and context replay; another handle reads the same row.
    let mut other = h.engine();
    assert!(other.submit(&plan, &request).unwrap().replayed);
    assert_eq!(stored(&mut other, &first.run), Some(context.clone()));

    // A changed payload under the same key conflicts and writes nothing,
    // whether it is another context, no context with the old digest, or
    // the old context under another digest.
    let before = rows(&mut e);
    let changed = RunRequest::with_context(request.run.clone(), tick("20261225T020000Z", "x"));
    rejected(e.submit(&plan, &changed), Rejection::Conflict);
    let bare = RunRequest {
        context: None,
        ..request.clone()
    };
    rejected(e.submit(&plan, &bare), Rejection::Conflict);
    let plain = RunRequest {
        run: request.run.clone(),
        ..super::request("unused")
    };
    rejected(e.submit(&plan, &plain), Rejection::Conflict);
    assert_eq!(rows(&mut e), before);

    // Every admission of the run carries the stored context; a run
    // without one carries none.
    let worker = e.register_worker("w", "host").unwrap();
    let a = admit(&mut e, &worker, &id(&first, "a"));
    assert_eq!(a.context.as_deref(), Some(context.as_str()));
    e.complete(&succeed(&a, "c-a")).unwrap();
    drain(&mut e);
    let b = admit(&mut e, &worker, &id(&first, "b"));
    assert_eq!(b.context.as_deref(), Some(context.as_str()));
    let none = e.submit(&plan, &super::request("no-context")).unwrap();
    assert_eq!(stored(&mut e, &none.run), None);
    assert_eq!(admit(&mut e, &worker, &id(&none, "a")).context, None);

    // A registered flow's run (the automation dispatcher's path) keeps
    // its context the same way.
    super::runs::apply(&mut e, &plan, None);
    let flow = RunRequest::with_context(Some("flow-tick".into()), context.clone());
    let submitted = e.submit_flow(super::runs::FLOW, &flow).unwrap();
    assert_eq!(stored(&mut e, &submitted.run), Some(context.clone()));
    assert!(
        other
            .submit_flow(super::runs::FLOW, &flow)
            .unwrap()
            .replayed
    );
    let before = rows(&mut e);
    let changed = RunRequest::with_context(flow.run.clone(), tick("20261226T020000Z", "y"));
    rejected(
        e.submit_flow(super::runs::FLOW, &changed),
        Rejection::Conflict,
    );
    assert_eq!(rows(&mut e), before);
    let admitted = admit(&mut e, &worker, &id(&submitted, "a"));
    assert_eq!(admitted.context.as_deref(), Some(context.as_str()));
}

fn bounded_and_canonical<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a")]);
    let at = |document: &str| RunRequest::with_context(Some("bounded".into()), document.into());

    // At most CONTEXT_BYTES: the largest document is admitted, one byte more
    // is refused before anything is written.
    let shell = r#"{"params":{"v":""}}"#.len();
    let largest = format!(
        r#"{{"params":{{"v":"{}"}}}}"#,
        "x".repeat(CONTEXT_BYTES - shell)
    );
    assert_eq!(largest.len(), CONTEXT_BYTES);
    let over = format!(
        r#"{{"params":{{"v":"{}"}}}}"#,
        "x".repeat(CONTEXT_BYTES - shell + 1)
    );
    assert_eq!(code(e.submit(&plan, &at(&over))), RUN_CONTEXT_TOO_LARGE);
    assert_eq!(
        context_document(&serde_json::from_str(&over).unwrap())
            .unwrap_err()
            .code,
        RUN_CONTEXT_TOO_LARGE
    );
    assert!(rows(&mut e).is_empty());

    // Only a canonical JSON object: keys sorted, no whitespace, no
    // duplicate key, nothing but an object.
    for document in [
        r#"{"b":1,"a":2}"#,
        r#"{"a": 1}"#,
        r#"{"a":1,"a":1}"#,
        "[1]",
        "\"text\"",
        "null",
        "{",
        "",
    ] {
        assert_eq!(
            code(e.submit(&plan, &at(document))),
            INVALID_RUN_CONTEXT,
            "{document:?}"
        );
    }
    assert_eq!(
        context_document(&json!(["not", "an", "object"]))
            .unwrap_err()
            .code,
        INVALID_RUN_CONTEXT
    );
    assert_eq!(
        context_document(&json!({"b": {"d": 1, "c": [true, null]}, "a": "é"})).unwrap(),
        r#"{"a":"é","b":{"c":[true,null],"d":1}}"#
    );

    // The parameters are exactly the context's digest.
    let mut mismatched = at("{}");
    mismatched.parameters = blob_digest(b"parameters");
    assert_eq!(code(e.submit(&plan, &mismatched)), INVALID_RUN_CONTEXT);
    assert_ne!(context_digest("{}"), context_digest(r#"{"a":1}"#));
    assert!(rows(&mut e).is_empty());

    let admitted = e.submit(&plan, &at(&largest)).unwrap();
    assert_eq!(stored(&mut e, &admitted.run), Some(largest));
}

fn linked_rerun_carries_context<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    let context = tick("20261225T020000Z", "2026-12-25");
    let parent = e
        .submit(
            &plan,
            &RunRequest::with_context(Some("nightly:20261225T020000Z".into()), context.clone()),
        )
        .unwrap();
    let worker = e.register_worker("w", "host").unwrap();
    let settle = |e: &mut Engine<_>, run: &Submitted| {
        for task in ["a", "b"] {
            let admitted = admit(e, &worker, &id(run, task));
            e.complete(&succeed(&admitted, &format!("c-{}-{task}", run.run)))
                .unwrap();
            drain(e);
        }
    };
    settle(&mut e, &parent);
    let rerun = Rerun {
        parent: parent.run.clone(),
        seeds: vec!["b".into()],
        downstream: false,
        upstream: false,
        partitions: None,
    };

    // Without its own context the linked run takes the parent's, and its
    // admissions read it; the same request replays.
    let request = super::request("repair");
    let (linked, _) = e.rerun(&plan, &request, &rerun).unwrap();
    assert_eq!(stored(&mut e, &linked.run), Some(context.clone()));
    let b = admit(&mut e, &worker, &id(&linked, "b"));
    assert_eq!(b.context.as_deref(), Some(context.as_str()));
    assert!(e.rerun(&plan, &request, &rerun).unwrap().0.replayed);

    // Its own context is kept, and a parent without one gives none.
    let own = tick("20261226T020000Z", "2026-12-26");
    let (given, _) = e
        .rerun(
            &plan,
            &RunRequest::with_context(Some("own".into()), own.clone()),
            &rerun,
        )
        .unwrap();
    assert_eq!(stored(&mut e, &given.run), Some(own));
    let bare = e.submit(&plan, &super::request("bare")).unwrap();
    settle(&mut e, &bare);
    let (plain, _) = e
        .rerun(
            &plan,
            &super::request("plain"),
            &Rerun {
                parent: bare.run.clone(),
                ..rerun
            },
        )
        .unwrap();
    assert_eq!(stored(&mut e, &plain.run), None);
}
