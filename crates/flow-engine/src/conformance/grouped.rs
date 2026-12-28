//! Grouped ordered units on every backend (W26, P34).
//!
//! - A strict ordered task whose run covers several positions is refused
//!   at submission (`ORDER_UNIT_GROUPED`); only an explicit `unit: group`
//!   occupies them as one invocation, at most `MAX_GROUP`, and never a
//!   once-only one.
//! - A group checks only the predecessor of its first position. Until its
//!   one success is accepted no member has facts, so an outside successor,
//!   inside or after the group's span, waits on the live group: an
//!   unexecuted member is never a successful predecessor. The accepted
//!   success gives every member its facts, marked `grouped`.
//! - A failed group satisfies no successor; a held group blocks its
//!   successors until the exact group is reconciled; a linked rerun of a
//!   group occupies every member again.
//!
//! Replaces, for these clauses: the old `flow-core` `capture_order`
//! acceptance-policy tests, `tools/test-grouped-order-cases.sh` and
//! `flow-store-postgres/tests/grouped_order_postgres.rs`.

use super::order::{admitted, decisions, invalid, limits, ordered, rerun, tree, unit, waits};
use super::protected::{asset, lose, resolution, scoped};
use super::*;
use crate::order::{MAX_GROUP, ORDER_GROUP_TOO_LARGE, ORDER_UNIT_GROUPED, ORDER_WITH_ONCE_GROUP};
use flow_store_api::orders::{OrderDecisionKind, OrderFact};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_strict_task_covering_several_positions_is_refused_and_only_a_declared_group_occupies_them",
            strict_or_group,
        ),
        (
            "a_group_checks_only_its_first_predecessor_and_its_members_satisfy_nobody_until_accepted",
            group_contract,
        ),
        (
            "a_failed_or_held_group_satisfies_no_successor_until_repaired_or_reconciled",
            failed_and_held_group,
        ),
    ]
}

/// An explicit, sparse order on `stream` starting at `b001`.
fn batches(stream: &str, unit: &str, otherwise: &str) -> Json {
    json!({"by": "explicit", "after": "recorded", "requires": "succeeded",
        "otherwise": otherwise, "unit": unit, "stream": stream, "start": "b001"})
}

/// A run covering the explicit positions `keys`.
fn covering(run: &str, keys: &[&str]) -> RunRequest {
    RunRequest::with_context(
        Some(run.into()),
        crate::context_document(&json!({"kind": "manual", "keys": keys})).unwrap(),
    )
}

/// A run at the one explicit position `key`.
fn one(run: &str, key: &str) -> RunRequest {
    RunRequest::with_context(
        Some(run.into()),
        crate::context_document(&json!({"kind": "manual", "key": key})).unwrap(),
    )
}

fn members<B: Backend>(h: &mut Harness<B>, run: &str) -> Vec<String> {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_order_members(run, None)
        .unwrap()
        .into_iter()
        .map(|member| member.position)
        .collect()
}

/// The facts, grouped mark and owning commit of `stream`'s `position`.
fn owned<B: Backend>(
    h: &mut Harness<B>,
    stream: &str,
    position: &str,
) -> (Vec<OrderFact>, bool, Option<String>) {
    let row = unit(h, stream, position).expect("an occupied position has a unit row");
    (row.facts, row.grouped, row.commit)
}

fn strict_or_group<B: Backend>(h: &mut Harness<B>) {
    let strict = ordered(vec![(task("load"), batches("loads", "strict", "wait"))]);
    let group = ordered(vec![(task("load"), batches("loads", "group", "wait"))]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // A strict unit is one position: a run covering two is refused, and
    // nothing is written.
    assert_eq!(
        invalid(e.submit(&strict, &covering("both", &["b001", "b002"]))),
        [ORDER_UNIT_GROUPED]
    );
    assert!(unit(h, "loads", "b001").is_none());
    assert!(members(h, "both").is_empty());
    // A one-position list is an ordinary strict unit.
    let first = e.submit(&strict, &covering("first", &["b001"])).unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &id(&first, "load"));
    assert_eq!(decided["reason"], "start_boundary");
    assert!(decided.get("group").is_none());

    // The declared group occupies every position, ascending, as one
    // invocation whose stored gate names its first and last.
    let pair = e
        .submit(&group, &covering("pair", &["b003", "b002"]))
        .unwrap();
    assert_eq!(members(h, "pair"), ["b002", "b003"]);
    let stored: Json = serde_json::from_str(&row(&mut e, &id(&pair, "load")).gate).unwrap();
    assert_eq!(
        (
            stored["order"]["unit"].clone(),
            stored["order"]["position"].clone(),
            stored["order"]["last"].clone(),
            stored["order"]["members"].clone()
        ),
        (json!("group"), json!("b002"), json!("b003"), json!(2))
    );
    for position in ["b002", "b003"] {
        assert_eq!(owned(h, "loads", position), (Vec::new(), false, None));
    }

    // At most MAX_GROUP positions, and never once-only.
    let names: Vec<String> = (0..=MAX_GROUP).map(|n| format!("w{n:04}")).collect();
    let wide: Vec<&str> = names.iter().map(String::as_str).collect();
    assert_eq!(
        invalid(e.submit(&group, &covering("wide", &wide))),
        [ORDER_GROUP_TOO_LARGE]
    );
    assert!(members(h, "wide").is_empty());
    let once = ordered(vec![(
        scoped("load", vec![asset("wh:orders", None)], true),
        batches("loads", "group", "wait"),
    )]);
    assert_eq!(
        invalid(e.submit(&once, &covering("once", &["b004"]))),
        [ORDER_WITH_ONCE_GROUP]
    );
}

fn group_contract<B: Backend>(h: &mut Harness<B>) {
    let strict = ordered(vec![(task("load"), batches("loads", "strict", "wait"))]);
    let group = ordered(vec![(task("load"), batches("loads", "group", "wait"))]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let before = e.submit(&strict, &one("before", "b001")).unwrap();
    let pair = e
        .submit(&group, &covering("pair", &["b002", "b003"]))
        .unwrap();
    // Outside successors: one at a member's position, one after the span.
    let inside = e.submit(&strict, &one("inside", "b003")).unwrap();
    let after = e.submit(&strict, &one("after", "b004")).unwrap();
    let (pair, inside, after) = (id(&pair, "load"), id(&inside, "load"), id(&after, "load"));
    for waiting in [&pair, &inside, &after] {
        assert_eq!(
            verdict(&mut e, waiting, &worker),
            waits("loads", "pending"),
            "{waiting:?}"
        );
    }
    assert!(claim(&mut e, &worker, &pair).is_none());

    let admission = admit(&mut e, &worker, &id(&before, "load"));
    e.complete(&succeed(&admission, "before-1")).unwrap();
    // The group checks only the predecessor of its first position, and
    // its decision states the group it admitted.
    let (running, decided) = admitted(h, &mut e, &worker, &pair);
    assert_eq!(
        (
            decided["predecessor"].clone(),
            decided["commit"].clone(),
            decided["group"].clone()
        ),
        (
            json!("b001"),
            json!("before-1"),
            json!({"last": "b003", "members": 2})
        )
    );
    // While the group runs, no member is a successful predecessor.
    for waiting in [&inside, &after] {
        assert_eq!(verdict(&mut e, waiting, &worker), waits("loads", "pending"));
        assert!(claim(&mut e, &worker, waiting).is_none());
    }
    assert_eq!(owned(h, "loads", "b002"), (Vec::new(), false, None));

    // The one accepted success gives every member its facts, grouped.
    e.complete(&succeed(&running, "pair-1")).unwrap();
    for position in ["b002", "b003"] {
        assert_eq!(
            owned(h, "loads", position),
            (vec![OrderFact::Succeeded], true, Some("pair-1".into())),
            "{position}"
        );
    }
    assert_eq!(
        owned(h, "loads", "b001"),
        (vec![OrderFact::Succeeded], false, Some("before-1".into()))
    );
    for (waiting, predecessor) in [(&after, "b003"), (&inside, "b002")] {
        let (_, decided) = admitted(h, &mut e, &worker, waiting);
        assert_eq!(
            (decided["predecessor"].clone(), decided["commit"].clone()),
            (json!(predecessor), json!("pair-1"))
        );
    }
}

fn failed_and_held_group<B: Backend>(h: &mut Harness<B>) {
    let group = ordered(vec![(task("load"), batches("skips", "group", "skip"))]);
    let strict = ordered(vec![(task("load"), batches("skips", "strict", "skip"))]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let pair = e
        .submit(&group, &covering("pair", &["b001", "b002"]))
        .unwrap();
    let (admission, decided) = admitted(h, &mut e, &worker, &id(&pair, "load"));
    assert_eq!(decided["reason"], "start_boundary");
    e.complete(&fail(&admission, "pair-1", "boom")).unwrap();
    // A failed group gives no member facts: its successor settles as its
    // otherwise says.
    let next = e.submit(&strict, &one("next", "b003")).unwrap();
    let next = id(&next, "load");
    assert_eq!(
        verdict(&mut e, &next, &worker),
        Verdict::Settle(Settlement::GateSkipped)
    );
    assert!(claim(&mut e, &worker, &next).is_none());
    let kept = decisions(h, &next.run, "load");
    assert_eq!(kept[0].kind, OrderDecisionKind::Skipped);
    assert_eq!(
        (
            tree(&kept[0])["predecessor"].clone(),
            tree(&kept[0])["lacking"].clone()
        ),
        (json!("b002"), json!("succeeded"))
    );
    assert_eq!(owned(h, "skips", "b001"), (Vec::new(), false, None));

    // A linked rerun of the group occupies every member again.
    let (repair, _) = e
        .rerun(&group, &request("pair-repair"), &rerun(&pair, &["load"]))
        .unwrap();
    assert_eq!(members(h, &repair.run), ["b001", "b002"]);
    assert_eq!(
        row(&mut e, &id(&repair, "load")).gate,
        row(&mut e, &id(&pair, "load")).gate
    );
    let admission = admit(&mut e, &worker, &id(&repair, "load"));
    e.complete(&succeed(&admission, "pair-2")).unwrap();
    for position in ["b001", "b002"] {
        assert_eq!(
            owned(h, "skips", position),
            (vec![OrderFact::Succeeded], true, Some("pair-2".into()))
        );
    }
    // The skipped successor stays skipped; its position's new run admits.
    assert_eq!(state(&mut e, &next), InvocationState::Skipped);
    let later = e.submit(&strict, &one("later", "b003")).unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &id(&later, "load"));
    assert_eq!(decided["commit"], "pair-2");

    // A held group blocks its successors until it is reconciled; then
    // every member has the reconciled success's facts.
    let group = ordered(vec![(task("load"), batches("holds", "group", "skip"))]);
    let strict = ordered(vec![(task("load"), batches("holds", "strict", "skip"))]);
    let held = e
        .submit(&group, &covering("held", &["b001", "b002"]))
        .unwrap();
    let held = id(&held, "load");
    let lost = lose(h, &mut e, &worker, &held);
    let successor = e.submit(&strict, &one("successor", "b003")).unwrap();
    let successor = id(&successor, "load");
    let blocked = Verdict::Wait(Wait::Gate {
        subject: "previous:holds".into(),
        reason: "pending",
        held: true,
    });
    assert_eq!(verdict(&mut e, &successor, &worker), blocked);
    assert!(claim(&mut e, &worker, &successor).is_none());
    assert_eq!(state(&mut e, &successor), InvocationState::Ready);
    e.resolve(&resolution(
        &held,
        1,
        Resolve::ReconcileCompletion(Box::new(succeed(&lost, "held-1"))),
    ))
    .unwrap();
    for position in ["b001", "b002"] {
        assert_eq!(
            owned(h, "holds", position),
            (vec![OrderFact::Succeeded], true, Some("held-1".into()))
        );
    }
    let (_, decided) = admitted(h, &mut e, &worker, &successor);
    assert_eq!(decided["commit"], "held-1");
}
