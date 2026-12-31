//! Guards 5 (hard eligibility) and 6 (owned domain): capability, task
//! groups, routing policy and domain generations, on every backend.

use super::*;
use crate::eligibility::{Ineligibility, PolicySpec, TaskPlacement};
use std::collections::BTreeSet;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_ineligible_worker_never_claims_and_a_refusal_consumes_nothing",
            ineligible_never_claims,
        ),
        (
            "task_groups_expand_for_allow_and_exclude_lists",
            groups_select_work,
        ),
        (
            "policy_and_capability_changes_are_new_revisions_recorded_on_admission",
            revisions_on_admission,
        ),
        (
            "a_drained_eligible_worker_leaves_the_task_waiting_explained",
            drained_eligible_worker,
        ),
        (
            "owned_domains_admit_only_the_current_owner_generation",
            owned_domains,
        ),
        (
            "policy_publication_refuses_ambiguity_overlap_and_invalid_documents",
            publication_refusals,
        ),
        (
            "a_soft_preference_waits_for_a_preferred_worker_then_falls_back_within_the_eligible_set",
            soft_preference,
        ),
        (
            "a_worker_without_the_tasks_role_never_claims_a_task_and_is_explained",
            tasks_role_guard,
        ),
        (
            "ineligible_tasks_beyond_the_eligibility_scan_do_not_hide_eligible_work",
            many_ineligible,
        ),
    ]
}

fn names(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|name| (*name).to_owned()).collect()
}

fn placed(tasks: Vec<TaskSpec>, placement: &[(&str, &[&str], &[&str])]) -> PlanSpec {
    let mut plan = plan_of(tasks);
    for (task, requires, groups) in placement {
        plan.placement.insert(
            (*task).to_owned(),
            TaskPlacement {
                requires: names(requires),
                groups: names(groups),
            },
        );
    }
    plan
}

fn policy(document: serde_json::Value) -> PolicySpec {
    PolicySpec::parse(document.to_string().as_bytes()).expect("policy parses")
}

fn invalid_codes<T: std::fmt::Debug>(result: Result<T>) -> Vec<&'static str> {
    match result {
        Err(Error::Invalid(found)) => found.iter().map(|d| d.code).collect(),
        other => panic!("expected an invalid refusal, got {other:?}"),
    }
}

fn refused<T: std::fmt::Debug>(result: Result<T>) -> Refusal {
    match result {
        Err(Error::Refused(refusal)) => refusal,
        other => panic!("expected a refused claim, got {other:?}"),
    }
}

/// Every task a worker claims until it finds no more work.
fn claim_all<S: Store>(e: &mut Engine<S>, worker: &str) -> Vec<Admission> {
    let mut admitted = Vec::new();
    while let Some(admission) = e.claim(worker, &Selector::default(), LEASE).unwrap() {
        admitted.push(admission);
    }
    admitted
}

fn tasks_of(admitted: &[Admission]) -> Vec<String> {
    let mut tasks: Vec<String> = admitted
        .iter()
        .map(|a| a.invocation.id.task.clone())
        .collect();
    tasks.sort();
    tasks
}

/// The attempt record of an admitted task.
fn recorded<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> serde_json::Value {
    let page = e.run_page(&id.run, None, 100).unwrap();
    let (_, attempt) = page
        .tasks
        .into_iter()
        .find(|(row, _)| row.id.task == id.task)
        .expect("task in run");
    serde_json::from_str(&attempt.expect("attempt").placement).expect("record parses")
}

fn explain<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> TaskExplanation {
    e.explain_task(id, None, 100).unwrap().expect("task exists")
}

fn eligible_workers(found: &TaskExplanation) -> BTreeSet<String> {
    found
        .workers
        .iter()
        .filter(|w| w.eligible())
        .map(|w| w.worker.incarnation.clone())
        .collect()
}

fn ineligible_never_claims<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &placed(
                vec![task("train"), task("prep"), task("etl")],
                &[("train", &["gpu"], &[]), ("etl", &[], &["batch"])],
            ),
            &request("eligibility"),
        )
        .unwrap();
    // The declarations are part of the plan revision and the stored row.
    assert_eq!(
        row(&mut e, &id(&run, "train")).placement,
        r#"{"requires":["gpu"]}"#
    );
    assert_eq!(row(&mut e, &id(&run, "prep")).placement, "{}");
    let plain = e.register_worker_with("plain", "h", "{}").unwrap();
    let gpu = e
        .register_worker_with("gpu", "h", r#"{"capabilities":["gpu"]}"#)
        .unwrap();
    let train = id(&run, "train");

    // A targeted claim is refused with the compatibility explanation; no
    // epoch, attempt or admission is consumed (P35).
    assert_eq!(
        refused(e.claim(&plain, &Selector::only(&train), LEASE)),
        Refusal::Ineligible(vec![Ineligibility::MissingCapability("gpu".into())])
    );
    let stored = row(&mut e, &train);
    assert_eq!((stored.state, stored.epoch), (InvocationState::Ready, 0));
    assert_eq!(
        verdict(&mut e, &train, &plain),
        Verdict::Refuse(Refusal::Ineligible(vec![Ineligibility::MissingCapability(
            "gpu".into()
        )]))
    );

    // An untargeted claim skips it: the plain worker takes only the rest.
    let held = claim_all(&mut e, &plain);
    assert_eq!(tasks_of(&held), ["etl", "prep"]);
    assert_eq!(state(&mut e, &train), InvocationState::Ready);
    let found = explain(&mut e, &train);
    assert_eq!(eligible_workers(&found), names(&[&gpu]));
    let refusal = found
        .workers
        .iter()
        .find(|w| w.worker.incarnation == plain)
        .unwrap();
    assert_eq!(
        refusal.eligibility.reasons,
        [Ineligibility::MissingCapability("gpu".into())]
    );
    assert_eq!(found.groups, Vec::<String>::new());
    assert_eq!(explain(&mut e, &id(&run, "etl")).groups, ["batch"]);

    // A worker that supports only another revision of the task's
    // definition, or serves another queue, is refused the same way (P35).
    let other_revision = e
        .register_worker_with(
            "old",
            "h",
            &serde_json::json!({
                "capabilities": ["gpu"],
                "definitions": [blob_digest(b"train-v0")],
                "queues": ["other"],
            })
            .to_string(),
        )
        .unwrap();
    assert_eq!(
        refused(e.claim(&other_revision, &Selector::only(&train), LEASE)),
        Refusal::Ineligible(vec![
            Ineligibility::UnsupportedDefinition,
            Ineligibility::QueueNotServed(plan::DEFAULT_QUEUE.into()),
        ])
    );
    assert_eq!(row(&mut e, &train).epoch, 0);
    let current = e
        .register_worker_with(
            "current",
            "h",
            &serde_json::json!({
                "capabilities": ["gpu"],
                "definitions": [blob_digest(b"train")],
            })
            .to_string(),
        )
        .unwrap();
    assert!(
        explain(&mut e, &train)
            .workers
            .iter()
            .any(|w| w.worker.incarnation == current && w.eligible())
    );

    // The eligible worker takes it.
    let admission = admit(&mut e, &gpu, &train);
    assert_eq!(admission.fence.worker_incarnation, gpu);
    // Unknown task names in a declaration are refused at submit.
    assert_eq!(
        invalid_codes(e.submit(
            &placed(vec![task("x")], &[("y", &["gpu"], &[])]),
            &request("bad-placement"),
        )),
        ["INVALID_PLACEMENT"]
    );
}

fn groups_select_work<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let published = e
        .publish_policy(
            &policy(serde_json::json!({
                "groups": {
                    "etl": {"tasks": ["extract", "load"], "children": ["reports"]},
                    "reports": {"tasks": ["report"]},
                },
            })),
            Some(0),
        )
        .unwrap();
    assert_eq!((published.generation, published.replayed), (1, false));
    let run = e
        .submit(
            &placed(
                vec![task("extract"), task("load"), task("report"), task("other")],
                &[("other", &[], &["adhoc"])],
            ),
            &request("groups"),
        )
        .unwrap();
    let recursive = e
        .register_worker_with("a", "h", r#"{"allow":{"groups":["etl"]}}"#)
        .unwrap();
    let direct = e
        .register_worker_with("b", "h", r#"{"allow":{"direct_groups":["etl"]}}"#)
        .unwrap();
    let excluding = e
        .register_worker_with("c", "h", r#"{"exclude":{"groups":["reports"]}}"#)
        .unwrap();
    let adhoc = e
        .register_worker_with("d", "h", r#"{"allow":{"groups":["adhoc"]}}"#)
        .unwrap();
    let eligible = |e: &mut E<B>, task: &str| eligible_workers(&explain(e, &id(&run, task)));
    assert_eq!(
        eligible(&mut e, "extract"),
        names(&[&recursive, &direct, &excluding])
    );
    assert_eq!(eligible(&mut e, "report"), names(&[&recursive]));
    assert_eq!(eligible(&mut e, "other"), names(&[&excluding, &adhoc]));
    let report = explain(&mut e, &id(&run, "report"));
    assert_eq!(report.groups, ["etl", "reports"]);
    let reasons = |who: &str| {
        report
            .workers
            .iter()
            .find(|w| w.worker.incarnation == who)
            .unwrap()
            .eligibility
            .reasons
            .clone()
    };
    assert_eq!(reasons(&direct), [Ineligibility::OutsideAllowList]);
    assert_eq!(reasons(&excluding), [Ineligibility::ExplicitlyExcluded]);
    // The claim path agrees with the explanation.
    assert_eq!(tasks_of(&claim_all(&mut e, &adhoc)), ["other"]);
    assert_eq!(tasks_of(&claim_all(&mut e, &direct)), ["extract", "load"]);
    assert!(claim_all(&mut e, &excluding).is_empty());
    assert_eq!(tasks_of(&claim_all(&mut e, &recursive)), ["report"]);
}

fn revisions_on_admission<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &placed(vec![task("a"), task("b")], &[("a", &["gpu"], &[])]),
            &request("revisions"),
        )
        .unwrap();
    let worker = e.register_worker_with("node", "h", "{}").unwrap();
    let first = e.worker(&worker).unwrap().unwrap().capability_revision;
    let routed = policy(serde_json::json!({"task_routes": {"b": {"pools": ["fast"]}}}));
    let published = e.publish_policy(&routed, None).unwrap();
    assert_eq!(published.generation, 1);
    // The identical policy replays; a stale expectation is a conflict.
    assert!(e.publish_policy(&routed, Some(0)).unwrap().replayed);
    assert_eq!(e.policy().unwrap().unwrap().1, routed);
    rejected(
        e.publish_policy(&policy(serde_json::json!({})), Some(0)),
        Rejection::Conflict,
    );
    assert_eq!(
        refused(e.claim(&worker, &Selector::only(&id(&run, "b")), LEASE)),
        Refusal::Ineligible(vec![Ineligibility::PoolNotRouted])
    );

    // A capability change is a new revision; the old document is kept.
    let document = r#"{"capabilities":["gpu"],"pools":["fast"]}"#;
    let second = e
        .update_capability(&worker, document)
        .unwrap()
        .expect("registered");
    assert_ne!(second, first);
    assert_eq!(
        e.update_capability(&worker, document).unwrap(),
        Some(second.clone())
    );
    assert_eq!(e.update_capability("unknown", document).unwrap(), None);
    assert_eq!(e.capability(&first).unwrap().as_deref(), Some("{}"));
    assert_eq!(
        e.worker(&worker).unwrap().unwrap().capability_revision,
        second
    );
    admit(&mut e, &worker, &id(&run, "a"));
    let a = recorded(&mut e, &id(&run, "a"));
    assert_eq!(a["capability"], second.as_str());
    assert_eq!(a["policy"]["generation"], 1);
    assert_eq!(a["policy"]["revision"], published.revision.as_str());
    assert_eq!(a["domain"], serde_json::Value::Null);

    // A new policy generation: later admissions record it, earlier keep theirs.
    let open = e
        .publish_policy(&policy(serde_json::json!({})), Some(1))
        .unwrap();
    assert_eq!(open.generation, 2);
    admit(&mut e, &worker, &id(&run, "b"));
    assert_eq!(recorded(&mut e, &id(&run, "b"))["policy"]["generation"], 2);
    assert_eq!(recorded(&mut e, &id(&run, "a"))["policy"]["generation"], 1);
}

fn drained_eligible_worker<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &placed(vec![task("train")], &[("train", &["gpu"], &[])]),
            &request("drained"),
        )
        .unwrap();
    let train = id(&run, "train");
    let gpu = e
        .register_worker_with("gpu", "h", r#"{"capabilities":["gpu"]}"#)
        .unwrap();
    let plain = e.register_worker_with("plain", "h", "{}").unwrap();
    e.drain_worker(&gpu).unwrap().expect("registered");
    assert!(claim_all(&mut e, &gpu).is_empty());
    assert!(claim_all(&mut e, &plain).is_empty());
    assert_eq!(state(&mut e, &train), InvocationState::Ready);
    // Explained: the only eligible worker is draining.
    let found = explain(&mut e, &train);
    assert_eq!(eligible_workers(&found), names(&[&gpu]));
    let draining = found
        .workers
        .iter()
        .find(|w| w.worker.incarnation == gpu)
        .unwrap();
    assert!(!draining.admitting());
    assert_eq!(
        draining.verdict(),
        &Verdict::Refuse(Refusal::WorkerDraining)
    );
    assert!(
        found
            .workers
            .iter()
            .all(|w| !(w.eligible() && w.admitting()))
    );
    // An eligible replacement takes it.
    let replacement = e
        .register_worker_with("gpu", "h", r#"{"capabilities":["gpu"]}"#)
        .unwrap();
    assert_eq!(tasks_of(&claim_all(&mut e, &replacement)), ["train"]);
}

fn owned_domains<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.publish_policy(
        &policy(serde_json::json!({
            "domains": {
                "ledger": {"members": {"tasks": ["post", "close"]}},
                "accel": {"members": {"tasks": ["train"]}},
            },
            "requires": {"train": ["gpu"]},
        })),
        None,
    )
    .unwrap();
    let run = e
        .submit(
            &plan_of(vec![
                task("post"),
                task("close"),
                task("free"),
                task("train"),
            ]),
            &request("domains"),
        )
        .unwrap();
    let (post, close) = (id(&run, "post"), id(&run, "close"));
    let a = e.register_worker_with("a", "h", "{}").unwrap();
    let b = e.register_worker_with("b", "h", "{}").unwrap();

    // Unassigned: nobody admits the domain's tasks.
    assert_eq!(
        refused(e.claim(&a, &Selector::only(&post), LEASE)),
        Refusal::NotDomainOwner {
            domain: "ledger".into(),
            generation: None,
            owner: None
        }
    );
    assert_eq!(tasks_of(&claim_all(&mut e, &a)), ["free"]);

    let first = e.assign_domain("ledger", Some(&a)).unwrap();
    assert_eq!(
        (first.generation, first.owner.as_deref()),
        (1, Some(a.as_str()))
    );
    assert_eq!(e.assign_domain("ledger", Some(&a)).unwrap(), first);
    let held = admit(&mut e, &a, &post);
    assert_eq!(
        recorded(&mut e, &post)["domain"],
        serde_json::json!({"name": "ledger", "generation": 1})
    );
    assert_eq!(
        refused(e.claim(&b, &Selector::only(&close), LEASE)),
        Refusal::NotDomainOwner {
            domain: "ledger".into(),
            generation: Some(1),
            owner: Some(a.clone())
        }
    );

    // Reassignment is a new generation: the old owner admits nothing new,
    // and keeps the fence of what it already holds.
    let second = e.assign_domain("ledger", Some(&b)).unwrap();
    assert_eq!(second.generation, 2);
    assert!(matches!(
        refused(e.claim(&a, &Selector::only(&close), LEASE)),
        Refusal::NotDomainOwner {
            generation: Some(2),
            ..
        }
    ));
    e.complete(&succeed(&held, "post-commit")).unwrap();
    assert_eq!(state(&mut e, &post), InvocationState::Succeeded);
    admit(&mut e, &b, &close);
    assert_eq!(recorded(&mut e, &close)["domain"]["generation"], 2);
    let inspected = e
        .inspect_worker(&b, Some(&run.run), None, 100)
        .unwrap()
        .unwrap();
    assert_eq!(inspected.owns, [second]);

    let released = e.assign_domain("ledger", None).unwrap();
    assert_eq!((released.generation, released.owner), (3, None));
    assert_eq!(e.domains().unwrap().len(), 1);

    // An owner must be able to run every policy member of the domain.
    assert_eq!(
        invalid_codes(e.assign_domain("accel", Some(&a))),
        ["DOMAIN_WITHOUT_COMMON_PROFILE"]
    );
    assert_eq!(
        invalid_codes(e.assign_domain("missing", Some(&a))),
        ["UNKNOWN_DOMAIN"]
    );
    assert_eq!(
        invalid_codes(e.assign_domain("ledger", Some("unknown"))),
        ["UNKNOWN_WORKER"]
    );
    e.drain_worker(&b).unwrap();
    assert_eq!(
        invalid_codes(e.assign_domain("ledger", Some(&b))),
        ["WORKER_NOT_ADMITTING"]
    );
    let gpu = e
        .register_worker_with("gpu", "h", r#"{"capabilities":["gpu"]}"#)
        .unwrap();
    assert_eq!(e.assign_domain("accel", Some(&gpu)).unwrap().generation, 1);
    assert_eq!(tasks_of(&claim_all(&mut e, &gpu)), ["train"]);
}

fn publication_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let cases = [
        (
            serde_json::json!({"groups": {"x": {"children": ["y"]}, "y": {"children": ["x"]}}}),
            "AMBIGUOUS_HARD_ROUTE",
        ),
        (
            serde_json::json!({
                "groups": {"g1": {"tasks": ["t"]}, "g2": {"tasks": ["t"]}},
                "group_routes": {"g1": {"pools": ["p1"]}, "g2": {"pools": ["p2"]}},
            }),
            "AMBIGUOUS_HARD_ROUTE",
        ),
        (
            serde_json::json!({"domains": {
                "one": {"members": {"tasks": ["t"]}},
                "two": {"members": {"tasks": ["t"]}},
            }}),
            "DOMAIN_OVERLAP",
        ),
        (serde_json::json!({"version": 2}), "INVALID_POLICY"),
        (
            serde_json::json!({"task_routes": {"t": {}}}),
            "INVALID_POLICY",
        ),
    ];
    for (document, code) in cases {
        assert_eq!(
            invalid_codes(e.publish_policy(&policy(document), None)),
            [code]
        );
    }
    assert!(e.policy().unwrap().is_none(), "nothing was published");
    // A task route resolves the inherited ambiguity.
    let resolved = policy(serde_json::json!({
        "groups": {"g1": {"tasks": ["t"]}, "g2": {"tasks": ["t"]}},
        "group_routes": {"g1": {"pools": ["p1"]}, "g2": {"pools": ["p2"]}},
        "task_routes": {"t": {"pools": ["p1"]}},
    }));
    assert_eq!(e.publish_policy(&resolved, None).unwrap().generation, 1);
    // Strict routes: a task without a route is refused for every worker.
    let strict = policy(serde_json::json!({
        "strict_routes": true,
        "task_routes": {"t": {"workers": ["node"]}},
    }));
    e.publish_policy(&strict, Some(1)).unwrap();
    let run = e
        .submit(&plan_of(vec![task("t"), task("u")]), &request("strict"))
        .unwrap();
    let node = e.register_worker_with("node", "h", "{}").unwrap();
    let other = e.register_worker_with("other", "h", "{}").unwrap();
    assert!(matches!(
        refused(e.claim(&node, &Selector::only(&id(&run, "u")), LEASE)),
        Refusal::Ineligible(reasons) if matches!(reasons.as_slice(), [Ineligibility::Policy(_)])
    ));
    assert_eq!(
        refused(e.claim(&other, &Selector::only(&id(&run, "t")), LEASE)),
        Refusal::Ineligible(vec![Ineligibility::WorkerNotRouted])
    );
    assert_eq!(tasks_of(&claim_all(&mut e, &node)), ["t"]);
}

fn soft_preference<B: Backend>(h: &mut Harness<B>) {
    const FALLBACK: i64 = 60_000;
    let mut e = h.engine();
    let run = e
        .submit(
            &placed(
                vec![
                    task("load"),
                    after("report", TriggerRule::AllSuccess, &["load"]),
                ],
                &[("load", &[], &["etl"]), ("report", &[], &["etl"])],
            ),
            &request("prefer"),
        )
        .unwrap();
    let warm = e
        .register_worker_with("warm", "h", r#"{"pools":["etl","warm"]}"#)
        .unwrap();
    let cold = e
        .register_worker_with("cold", "h", r#"{"pools":["etl"]}"#)
        .unwrap();
    let other = e
        .register_worker_with("other", "h", r#"{"pools":["other"]}"#)
        .unwrap();
    e.publish_policy(
        &policy(serde_json::json!({"group_routes": {"etl": {
            "pools": ["etl"],
            "prefer": {"pools": ["warm"], "fallback_after_ms": FALLBACK},
        }}})),
        None,
    )
    .unwrap();
    let load = id(&run, "load");
    let report = id(&run, "report");
    // A ready task waits for a preferred worker; the others are told when
    // they may take it.
    let refusal = refused(e.claim(&cold, &Selector::only(&load), LEASE));
    let Refusal::NotPreferred { fallback_at_ms } = refusal else {
        panic!("expected a preference refusal, got {refusal:?}");
    };
    assert!(fallback_at_ms > e.now_ms().unwrap());
    assert!(claim_all(&mut e, &cold).is_empty());
    assert!(claim_all(&mut e, &other).is_empty());
    let first = admit(&mut e, &warm, &load);
    e.complete(&succeed(&first, "load-1")).unwrap();
    // The dependent became ready at the acceptance: its own wait starts then.
    let accepted = e.now_ms().unwrap();
    h.controls.advance(FALLBACK - SLACK);
    assert!(claim_all(&mut e, &cold).is_empty());
    // After the delay any hard-eligible worker may claim it, never another.
    h.controls
        .advance(accepted + FALLBACK - e.now_ms().unwrap());
    assert!(claim_all(&mut e, &other).is_empty());
    assert_eq!(
        refused(e.claim(&other, &Selector::only(&report), LEASE)),
        Refusal::Ineligible(vec![Ineligibility::PoolNotRouted])
    );
    assert_eq!(tasks_of(&claim_all(&mut e, &cold)), ["report"]);

    // Groups that disagree on a preference are refused at publication.
    assert_eq!(
        invalid_codes(e.publish_policy(
            &policy(serde_json::json!({
                "groups": {"a": {"tasks": ["load"]}, "b": {"tasks": ["load"]}},
                "group_routes": {
                    "a": {"prefer": {"workers": ["warm"], "fallback_after_ms": 1}},
                    "b": {"prefer": {"workers": ["cold"], "fallback_after_ms": 1}},
                },
            })),
            None,
        )),
        ["AMBIGUOUS_PREFERENCE"]
    );
    assert_eq!(
        invalid_codes(e.publish_policy(
            &policy(serde_json::json!({"task_routes": {"load": {
                "prefer": {"pools": [], "fallback_after_ms": 0},
            }}})),
            None,
        )),
        ["INVALID_POLICY"]
    );
}

fn tasks_role_guard<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &placed(vec![task("load")], &[("load", &[], &["etl"])]),
            &request("roles"),
        )
        .unwrap();
    let load = id(&run, "load");
    let janitor = e
        .register_worker_with("janitor", "h", r#"{"roles":["maintenance"]}"#)
        .unwrap();
    // Never claimed, targeted or not, and nothing is consumed.
    assert_eq!(
        refused(e.claim(&janitor, &Selector::only(&load), LEASE)),
        Refusal::Ineligible(vec![Ineligibility::RoleNotHeld])
    );
    assert!(claim_all(&mut e, &janitor).is_empty());
    let stored = row(&mut e, &load);
    assert_eq!((stored.state, stored.epoch), (InvocationState::Ready, 0));
    // `tasks explain` lists it with reason `role_not_held`, and still
    // reports the task's groups.
    let found = explain(&mut e, &load);
    let listed = found
        .workers
        .iter()
        .find(|w| w.worker.incarnation == janitor)
        .expect("listed");
    assert!(!listed.eligible());
    assert_eq!(listed.eligibility.reasons, [Ineligibility::RoleNotHeld]);
    assert_eq!(Ineligibility::RoleNotHeld.code(), "role_not_held");
    assert_eq!(found.groups, ["etl"]);
    // A worker holding `tasks` (declared, or by default) claims it.
    let loader = e
        .register_worker_with("loader", "h", r#"{"roles":["tasks"]}"#)
        .unwrap();
    assert_eq!(eligible_workers(&explain(&mut e, &load)), names(&[&loader]));
    assert_eq!(tasks_of(&claim_all(&mut e, &loader)), ["load"]);
}

/// A worker restricted to one task (`--allow-task z`) behind 600 ready
/// tasks it may not run, more than one claim page passes
/// (`Limits::eligibility_scan`): the claim goes on page by page and
/// admits `z`; the 600 stay `ready` for other workers.
fn many_ineligible<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut tasks: Vec<TaskSpec> = (0..600).map(|n| task(&format!("m{n:03}"))).collect();
    tasks.push(task("z"));
    let run = e.submit(&plan_of(tasks), &request("wide")).unwrap();
    let only_z = e
        .register_worker_with("only-z", "h", r#"{"allow":{"tasks":["z"]}}"#)
        .unwrap();
    let admitted = e
        .claim(&only_z, &Selector::default(), LEASE)
        .unwrap()
        .expect("z is claimable by the worker allowed to run it");
    assert_eq!(admitted.invocation.id, id(&run, "z"));
    assert!(
        e.claim(&only_z, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    let other = e.register_worker("other", "h").unwrap();
    let first = e
        .claim(&other, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(first.invocation.id, id(&run, "m000"));
}
