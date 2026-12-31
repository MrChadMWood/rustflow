//! Completion with partitions on every backend (R32-M4-01, PT-04b): a
//! success records one materialization per slice it reports, a value or an
//! accepted empty slice, and one check verdict per declared check per
//! slice stored with a value; requested coverage (the slices submission
//! fixed) and actual coverage (the records) are read separately; a key
//! outside the requested slices, a missing requested slice of a required
//! slot or a verdict over a slice without a value is refused with nothing
//! written; a `reported` port lands the slices its body names and makes a
//! new key of a dynamic domain a member in the same transaction.

use super::automation::read;
use super::*;
use crate::assets::{CheckSpec, ReportedCheck, TaskAssets};
use crate::partition::status::{Span, StatusQuery};
use crate::partition::{
    AssetPartitionSpec, Dimension, DomainSpec, ExtentSpec, OutputPort, TaskPorts,
};
use flow_store_api::partitions::Coverage;
use flow_store_api::{CheckSeverity, CheckVerdict};
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_partitioned_success_records_each_reported_slice_and_its_checks",
            slice_records,
        ),
        (
            "a_completion_contradicting_its_requested_slices_is_refused_and_writes_nothing",
            slice_refusals,
        ),
        (
            "an_optional_keyed_slot_leaves_unreported_slices_requested_and_unfilled",
            optional_slices,
        ),
        (
            "an_empty_poll_records_accepted_evidence_and_never_a_value",
            empty_poll,
        ),
        (
            "a_reported_port_lands_named_slices_and_adds_new_dynamic_keys",
            reported_slices,
        ),
        (
            "a_retried_partitioned_recording_commits_only_the_succeeding_attempts_slices",
            retried_slices,
        ),
        (
            "a_partitioned_recording_lost_under_retry_safe_releases_its_slices_and_records_once",
            lost_retry_safe_slices,
        ),
    ]
}

const ORDERS: &str = "sales:orders";
const TOTALS: &str = "sales:totals";
const REGIONS: &str = "regions";

fn slot(name: &str, required: bool) -> SlotContract {
    SlotContract {
        slot: name.into(),
        codec_contract: codec(),
        required,
        keyed: false,
    }
}

fn selecting(run: &str, selection: serde_json::Value) -> RunRequest {
    let context = plan::context_document(&json!({ "partitions": selection })).unwrap();
    RunRequest::with_context(Some(run.into()), context)
}

fn regions() -> DomainSpec {
    DomainSpec::Static {
        keys: vec!["eu".into(), "us".into(), "fr".into()],
    }
}

/// `loads` materializes `sales:orders` per region (keyed slot `asset.0`,
/// required unless `optional`) and the whole `sales:totals` (slot
/// `asset.1`), with checks `positive` (orders) and `balanced` (totals).
pub(super) fn plan(optional: bool) -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![slot("asset.0", !optional), slot("asset.1", true)];
    let mut plan = plan_of(vec![loads]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset.0".into()),
                (TOTALS.into(), "asset.1".into()),
            ]),
            checks: BTreeMap::from([
                (
                    "positive".into(),
                    CheckSpec {
                        asset: ORDERS.into(),
                        severity: CheckSeverity::Error,
                    },
                ),
                (
                    "balanced".into(),
                    CheckSpec {
                        asset: TOTALS.into(),
                        severity: CheckSeverity::Warn,
                    },
                ),
            ]),
            partitions: None,
            expands: None,
        },
    );
    plan.partitions.domains.insert(REGIONS.into(), regions());
    plan.partitions.assets.insert(
        ORDERS.into(),
        AssetPartitionSpec {
            domain: REGIONS.into(),
            extent: ExtentSpec::default(),
        },
    );
    plan
}

pub(super) fn eu_and_us(run: &str) -> RunRequest {
    selecting(run, json!({ REGIONS: {"keys": ["eu", "us"]} }))
}

fn value(name: &str, bytes: &[u8]) -> Output {
    Output::inline(name, &codec(), bytes.to_vec())
}

fn verdict_of(name: &str, partition: Option<&str>, verdict: CheckVerdict) -> ReportedCheck {
    ReportedCheck {
        name: name.into(),
        verdict,
        partition: partition.map(Into::into),
    }
}

/// `eu` a value, `us` empty, totals a value; `positive` passes on `eu`.
pub(super) fn loads_envelope(admission: &Admission, commit: &str) -> Envelope {
    let mut envelope = succeed(admission, commit);
    envelope.outputs = vec![value("asset.0@eu", b"[1,2]"), value("asset.1", b"3")];
    envelope.empty = vec!["asset.0@us".into()];
    envelope.checks = vec![verdict_of("positive", Some("eu"), CheckVerdict::Pass)];
    envelope
}

type Record = (String, Option<String>, Coverage, String, i64, i64);

fn shape(records: &[MaterializationRow]) -> Vec<Record> {
    let mut out: Vec<Record> = records
        .iter()
        .map(|m| {
            (
                m.asset.clone(),
                m.partition.clone(),
                m.coverage,
                m.slot.clone(),
                m.size,
                m.order_key,
            )
        })
        .collect();
    out.sort();
    out
}

fn record(
    asset: &str,
    partition: Option<&str>,
    coverage: Coverage,
    slot: &str,
    size: i64,
    order_key: i64,
) -> Record {
    (
        asset.into(),
        partition.map(Into::into),
        coverage,
        slot.into(),
        size,
        order_key,
    )
}

/// R32-D "requested versus actual coverage" at the engine: before the
/// success the invocation requests `eu` and `us` and has no record; after
/// it the records are `eu` (a value), `us` (accepted empty, no output row)
/// and the whole totals, each with its order key, and verdicts exist only
/// for slices stored with a value.
fn slice_records<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan(false), &eu_and_us("slices")).unwrap();
    let loads = id(&run, "loads");
    let admission = admit(&mut e, &worker, &loads);
    // The keyed slot is derived at submission and delivered to the worker.
    let keyed: Vec<(&str, bool)> = admission
        .outputs
        .iter()
        .map(|contract| (contract.slot.as_str(), contract.keyed))
        .collect();
    assert_eq!(keyed, [("asset.0", true), ("asset.1", false)]);

    let before = e.slice_coverage(&loads).unwrap().unwrap();
    let requested: Vec<&str> = before.requested[ORDERS].required().collect();
    assert_eq!(requested, ["eu", "us"]);
    assert_eq!(before.requested[TOTALS].slices.len(), 1);
    assert!(before.actual.is_empty());
    assert_eq!(before.unfilled(ORDERS), ["eu", "us"]);

    let envelope = loads_envelope(&admission, "slices-loads");
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt, "an exact replay");

    let (records, checks) = e.asset_records("slices-loads").unwrap();
    assert_eq!(
        shape(&records),
        [
            record(ORDERS, Some("eu"), Coverage::Value, "asset.0@eu", 5, 0),
            record(ORDERS, Some("us"), Coverage::Empty, "", 0, 1),
            record(TOTALS, None, Coverage::Value, "asset.1", 1, 0),
        ]
    );
    let verdicts: Vec<_> = checks
        .iter()
        .map(|c| (c.check.as_str(), c.partition.as_deref(), c.verdict))
        .collect();
    assert_eq!(
        verdicts,
        [
            ("balanced", None, CheckVerdict::NotRun),
            ("positive", Some("eu"), CheckVerdict::Pass),
        ]
    );
    // An empty slice has no output; a keyed value is stored as its instance.
    let mut stored: Vec<String> = e
        .outputs("slices-loads")
        .unwrap()
        .into_iter()
        .map(|row| row.slot)
        .collect();
    stored.sort();
    assert_eq!(stored, ["asset.0@eu", "asset.1"]);

    let after = e.slice_coverage(&loads).unwrap().unwrap();
    assert_eq!(after.requested, before.requested, "requests never move");
    assert_eq!(shape(&after.actual), shape(&records));
    assert!(after.unfilled(ORDERS).is_empty());
    // The current record of each slice: `us` is accepted empty, `fr` has
    // none.
    let mut store = h.connect();
    let current = read(&mut store, |tx| {
        tx.load_slice_records(ORDERS, &["eu".into(), "fr".into(), "us".into()])
    });
    let current: Vec<_> = current
        .iter()
        .map(|m| (m.partition.as_deref(), m.coverage))
        .collect();
    assert_eq!(
        current,
        [(Some("eu"), Coverage::Value), (Some("us"), Coverage::Empty)]
    );
}

/// A partitioned recording task with a retry policy (`RetryTask` is the
/// worker's `retryable` class). In one run a first attempt fails and the
/// retry records `eu` and `us`: every slice record and verdict is the
/// retry's. In another every attempt fails until the retries are
/// exhausted: the invocation fails with each requested slice unfilled and
/// no slice record or verdict from any attempt.
fn retried_slices<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let retrying = || {
        let mut plan = plan(false);
        plan.tasks[0].retry = Some(RetryPolicy::fixed(1, DELAY as u64));
        plan
    };
    let mut store = h.connect();
    let mut slices = move || {
        read(&mut store, |tx| {
            tx.load_slice_records(ORDERS, &["eu".into(), "fr".into(), "us".into()])
        })
        .into_iter()
        .map(|m| (m.partition, m.coverage, m.commit, m.attempt))
        .collect::<Vec<_>>()
    };

    // Exhausted: both attempts fail, nothing is recorded.
    let run = e.submit(&retrying(), &eu_and_us("exhausted")).unwrap();
    let loads = id(&run, "loads");
    for (attempt, commit) in ["exhausted-1", "exhausted-2"].into_iter().enumerate() {
        if attempt > 0 {
            h.controls.advance(DELAY + SLACK);
        }
        let admission = admit(&mut e, &worker, &loads);
        e.complete(&fail(&admission, commit, "retryable")).unwrap();
        assert_eq!(e.asset_records(commit).unwrap(), (Vec::new(), Vec::new()));
    }
    let failed = row(&mut e, &loads);
    assert_eq!(
        (failed.state, failed.retries_used),
        (InvocationState::Failed, 1)
    );
    h.controls.advance(DELAY + SLACK);
    assert!(claim(&mut e, &worker, &loads).is_none(), "no retry is left");
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert!(coverage.actual.is_empty());
    assert_eq!(coverage.unfilled(ORDERS), ["eu", "us"]);
    assert!(slices().is_empty());
    assert_eq!(e.latest_materialization(ORDERS).unwrap(), None);
    assert_eq!(e.latest_materialization(TOTALS).unwrap(), None);

    // Retried: the first attempt fails, the retry records both slices.
    let run = e.submit(&retrying(), &eu_and_us("retried")).unwrap();
    let loads = id(&run, "loads");
    let first = admit(&mut e, &worker, &loads);
    e.complete(&fail(&first, "retried-1", "retryable")).unwrap();
    assert!(slices().is_empty());
    h.controls.advance(DELAY + SLACK);
    let second = admit(&mut e, &worker, &loads);
    assert_ne!(second.fence.attempt, first.fence.attempt);
    let mut envelope = succeed(&second, "retried-2");
    envelope.outputs = vec![
        value("asset.0@eu", b"[7]"),
        value("asset.0@us", b"[8]"),
        value("asset.1", b"15"),
    ];
    envelope.checks = vec![verdict_of("positive", Some("us"), CheckVerdict::Fail)];
    e.complete(&envelope).unwrap();
    let attempt = second.fence.attempt.clone();
    assert_eq!(
        slices(),
        [
            (
                Some("eu".to_owned()),
                Coverage::Value,
                "retried-2".to_owned(),
                attempt.clone()
            ),
            (
                Some("us".to_owned()),
                Coverage::Value,
                "retried-2".to_owned(),
                attempt.clone()
            ),
        ]
    );
    let (_, checks) = e.asset_records("retried-2").unwrap();
    let verdicts: Vec<_> = checks
        .iter()
        .map(|c| (c.check.as_str(), c.partition.as_deref(), c.verdict))
        .collect();
    assert_eq!(
        verdicts,
        [
            ("balanced", None, CheckVerdict::NotRun),
            ("positive", Some("eu"), CheckVerdict::NotRun),
            ("positive", Some("us"), CheckVerdict::Fail),
        ]
    );
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert!(coverage.unfilled(ORDERS).is_empty());
    assert!(
        coverage
            .actual
            .iter()
            .all(|m| m.commit == "retried-2" && m.attempt == attempt)
    );
}

/// Each `(key, producers as (task, reserved))` of `asset`'s slices, in
/// domain order.
fn slice_producers<S: Store>(e: &mut Engine<S>, asset: &str) -> Vec<(String, Vec<(String, bool)>)> {
    e.partition_status(&StatusQuery {
        asset,
        span: Span::All,
        only: None,
        after: None,
        limit: 16,
    })
    .unwrap()
    .slices
    .into_iter()
    .map(|slice| {
        let producers = slice
            .producers
            .into_iter()
            .map(|p| (p.task, p.reserved))
            .collect();
        (slice.key, producers)
    })
    .collect()
}

/// A partitioned recording task with `retry` and `loss_policy =
/// retry_safe`: its attempt over `eu` and `us` is lost by lease expiry.
/// Recovery releases both slice reservations (the slices stay requested,
/// unfilled, and no retry is spent); the lost attempt's late completion is
/// stale and lands no slice. The re-dispatch requests the same slices,
/// reserves them again, and records each slice and verdict exactly once.
fn lost_retry_safe_slices<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut plan = plan(false);
    plan.tasks[0].retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    plan.tasks[0].loss_policy = LossPolicy::RetrySafe;
    let mut store = h.connect();
    let mut slices = move || {
        read(&mut store, |tx| {
            tx.load_slice_records(ORDERS, &["eu".into(), "fr".into(), "us".into()])
        })
        .into_iter()
        .map(|m| (m.partition, m.coverage, m.commit, m.attempt))
        .collect::<Vec<_>>()
    };
    let producers = |reserved: bool| {
        let held = vec![("loads".to_owned(), reserved)];
        vec![
            ("eu".to_owned(), held.clone()),
            ("us".to_owned(), held),
            ("fr".to_owned(), Vec::new()),
        ]
    };

    let run = e.submit(&plan, &eu_and_us("safe")).unwrap();
    let loads = id(&run, "loads");
    let first = admit(&mut e, &worker, &loads);
    let requested: Vec<_> = first.output_slices[0]
        .slices
        .iter()
        .map(|slice| slice.key.as_str())
        .collect();
    assert_eq!(requested, ["eu", "us"]);
    assert_eq!(slice_producers(&mut e, ORDERS), producers(true));
    let mut lost = succeed(&first, "safe-lost");
    lost.outputs = vec![
        value("asset.0@eu", b"[1]"),
        value("asset.0@us", b"[2]"),
        value("asset.1", b"3"),
    ];

    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&loads).unwrap(), Recovery::Ready);
    let ready = row(&mut e, &loads);
    assert_eq!(
        (ready.state, ready.retries_used),
        (InvocationState::Ready, 0)
    );
    // Released, still requested: the slices wait for the re-dispatch.
    assert_eq!(slice_producers(&mut e, ORDERS), producers(false));
    rejected(e.complete(&lost), Rejection::Stale);
    assert_eq!(e.lookup("safe-lost").unwrap(), None);
    assert!(slices().is_empty());
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert!(coverage.actual.is_empty());
    assert_eq!(coverage.unfilled(ORDERS), ["eu", "us"]);

    let second = admit(&mut e, &worker, &loads);
    assert_eq!(second.fence.epoch, first.fence.epoch + 1);
    assert_ne!(second.fence.attempt, first.fence.attempt);
    assert_eq!(second.output_slices, first.output_slices);
    assert_eq!(slice_producers(&mut e, ORDERS), producers(true));
    rejected(e.complete(&lost), Rejection::Stale);
    let mut envelope = succeed(&second, "safe-2");
    envelope.outputs = vec![
        value("asset.0@eu", b"[7]"),
        value("asset.0@us", b"[8]"),
        value("asset.1", b"15"),
    ];
    envelope.checks = vec![verdict_of("positive", Some("us"), CheckVerdict::Fail)];
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    rejected(e.complete(&lost), Rejection::Stale);
    let attempt = second.fence.attempt.clone();
    assert_eq!(
        slices(),
        [
            (
                Some("eu".to_owned()),
                Coverage::Value,
                "safe-2".to_owned(),
                attempt.clone()
            ),
            (
                Some("us".to_owned()),
                Coverage::Value,
                "safe-2".to_owned(),
                attempt.clone()
            ),
        ]
    );
    let (_, checks) = e.asset_records("safe-2").unwrap();
    let verdicts: Vec<_> = checks
        .iter()
        .map(|c| (c.check.as_str(), c.partition.as_deref(), c.verdict))
        .collect();
    assert_eq!(
        verdicts,
        [
            ("balanced", None, CheckVerdict::NotRun),
            ("positive", Some("eu"), CheckVerdict::NotRun),
            ("positive", Some("us"), CheckVerdict::Fail),
        ]
    );
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert!(coverage.unfilled(ORDERS).is_empty());
    assert!(
        coverage
            .actual
            .iter()
            .all(|m| m.commit == "safe-2" && m.attempt == attempt)
    );
    assert_eq!(
        e.asset_records("safe-lost").unwrap(),
        (Vec::new(), Vec::new())
    );
}

/// Every contradiction of the requested slices or the keyed contract is
/// refused before anything is written; the invocation stays admitted and
/// the valid completion is then accepted.
fn slice_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();

    // A data edge never binds a keyed slot; a slot is keyed only by
    // holding a partitioned asset.
    let mut edge = plan(false);
    let mut report = task("report");
    report.after = vec![EdgeSpec {
        predecessor: "loads".into(),
        kind: EdgeKind::Data,
        slot: Some("asset.0".into()),
        parameter: Some("orders".into()),
        optional: false,
        binding: 0,
    }];
    edge.tasks.push(report);
    edge.tasks.sort_by(|a, b| a.task.cmp(&b.task));
    let mut keyed = plan(false);
    keyed.tasks[0].outputs[1].keyed = true;
    for wrong in [edge, keyed] {
        match e.submit(&wrong, &eu_and_us("wrong")) {
            Err(Error::Invalid(found)) => assert!(
                found
                    .iter()
                    .any(|d| d.code == crate::partition::INVALID_PARTITIONS),
                "{found:?}"
            ),
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    let run = e.submit(&plan(false), &eu_and_us("refusals")).unwrap();
    let loads = id(&run, "loads");
    let admission = admit(&mut e, &worker, &loads);
    let good = loads_envelope(&admission, "refusals-loads");
    let variant = |name: &str, change: &dyn Fn(&mut Envelope)| {
        let mut envelope = good.clone();
        envelope.commit = format!("refusals-{name}");
        change(&mut envelope);
        envelope
    };
    let conflicts = [
        // A key the run did not request.
        variant("outside", &|e| e.empty.push("asset.0@fr".into())),
        // A requested slice of a required slot left out.
        variant("missing", &|e| e.empty.clear()),
        // A plain instance of a keyed slot, a keyed one of a plain slot.
        variant("plain", &|e| e.outputs[0].slot = "asset.0".into()),
        variant("keyed", &|e| e.outputs[1].slot = "asset.1@eu".into()),
        // An empty report of a slot that materializes no asset.
        variant("no-asset", &|e| e.empty.push("return".into())),
        // A verdict without its slice, over an empty slice, or repeated.
        variant("whole-verdict", &|e| {
            e.checks = vec![verdict_of("positive", None, CheckVerdict::Pass)]
        }),
        variant("empty-verdict", &|e| {
            e.checks
                .push(verdict_of("positive", Some("us"), CheckVerdict::Fail))
        }),
        variant("repeated-verdict", &|e| {
            e.checks
                .push(verdict_of("positive", Some("eu"), CheckVerdict::Fail))
        }),
        // A value under another codec contract.
        variant("codec", &|e| {
            e.outputs[0].codec_contract = blob_digest(b"other")
        }),
    ];
    for envelope in &conflicts {
        rejected(e.complete(envelope), Rejection::Conflict);
        assert_eq!(
            e.asset_records(&envelope.commit).unwrap(),
            (Vec::new(), Vec::new()),
            "{} wrote nothing",
            envelope.commit
        );
    }
    // Malformed instances never reach the store.
    let malformed = [
        variant("twice", &|e| e.empty.push("asset.0@eu".into())),
        variant("bad-key", &|e| e.empty.push("asset.0@no key".into())),
        variant("bad-verdict-key", &|e| {
            e.checks[0].partition = Some("a b".into())
        }),
    ];
    for envelope in &malformed {
        rejected(e.complete(envelope), Rejection::Invalid);
    }
    assert_eq!(state(&mut e, &loads), InvocationState::Running);
    e.complete(&good).unwrap();
    assert_eq!(state(&mut e, &loads), InvocationState::Succeeded);
}

/// An optional keyed slot reports any subset: the rest stays requested and
/// unfilled.
fn optional_slices<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan(true), &eu_and_us("optional")).unwrap();
    let loads = id(&run, "loads");
    let admission = admit(&mut e, &worker, &loads);
    let mut envelope = loads_envelope(&admission, "optional-loads");
    envelope.empty.clear();
    e.complete(&envelope).unwrap();
    let coverage = e.slice_coverage(&loads).unwrap().unwrap();
    assert_eq!(coverage.unfilled(ORDERS), ["us"]);
    assert_eq!(
        shape(&coverage.actual),
        [
            record(ORDERS, Some("eu"), Coverage::Value, "asset.0@eu", 5, 0),
            record(TOTALS, None, Coverage::Value, "asset.1", 1, 0),
        ]
    );
}

/// W23's empty clause at the engine: a poll that proves its batch empty
/// records accepted empty evidence, never a fictitious value (no output,
/// size 0); a dependant is not failed by it, and completeness still needs
/// explicit coverage (a required slot with neither a value nor an empty
/// report is refused). A later batch is the newer record of the asset.
fn empty_poll<B: Backend>(h: &mut Harness<B>) {
    const BATCH: &str = "feed:batch";
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut poll = task("poll");
    poll.outputs = vec![slot("asset.0", true)];
    let mut plan = plan_of(vec![
        poll,
        after("report", TriggerRule::AllSuccess, &["poll"]),
    ]);
    plan.assets.insert(
        "poll".into(),
        TaskAssets {
            outputs: BTreeMap::from([(BATCH.into(), "asset.0".into())]),
            ..TaskAssets::default()
        },
    );

    let first = e.submit(&plan, &request("poll-1")).unwrap();
    let admission = admit(&mut e, &worker, &id(&first, "poll"));
    let mut nothing = succeed(&admission, "poll-1-unproven");
    nothing.outputs.clear();
    rejected(e.complete(&nothing), Rejection::Conflict);
    let mut proven = succeed(&admission, "poll-1-empty");
    proven.outputs.clear();
    proven.empty = vec!["asset.0".into()];
    e.complete(&proven).unwrap();
    assert!(e.outputs("poll-1-empty").unwrap().is_empty());
    let (records, _) = e.asset_records("poll-1-empty").unwrap();
    assert_eq!(
        shape(&records),
        [record(BATCH, None, Coverage::Empty, "", 0, 0)]
    );
    let (latest, _) = e.latest_materialization(BATCH).unwrap().unwrap();
    assert_eq!(latest.coverage, Coverage::Empty);
    drain(&mut e);
    let report = admit(&mut e, &worker, &id(&first, "report"));
    e.complete(&succeed(&report, "poll-1-report")).unwrap();

    let second = e.submit(&plan, &request("poll-2")).unwrap();
    let admission = admit(&mut e, &worker, &id(&second, "poll"));
    let mut batch = succeed(&admission, "poll-2-batch");
    batch.outputs = vec![value("asset.0", b"[7]")];
    e.complete(&batch).unwrap();
    let (latest, _) = e.latest_materialization(BATCH).unwrap().unwrap();
    assert_eq!(
        (latest.commit.as_str(), latest.coverage),
        ("poll-2-batch", Coverage::Value)
    );
}

/// A `reported` output port (sparse landing): the body names its slices.
/// `lands` reports `sales:orders` over the dynamic `regions` and
/// `sales:grid` over `regions` x the static `codes`. A key of the static
/// domain that does not exist is refused; known keys keep their ordinal, a
/// new key and a retired one become members (source `completion`) in one
/// new revision with the completion; the records carry the members'
/// ordinals; the exact replay changes nothing.
fn reported_slices<B: Backend>(h: &mut Harness<B>) {
    const GRID: &str = "sales:grid";
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut lands = task("lands");
    lands.outputs = vec![slot("asset.0", true), slot("asset.1", false)];
    let mut plan = plan_of(vec![lands]);
    plan.assets.insert(
        "lands".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset.0".into()),
                (GRID.into(), "asset.1".into()),
            ]),
            ..TaskAssets::default()
        },
    );
    let facet = &mut plan.partitions;
    facet.domains.insert(REGIONS.into(), DomainSpec::Dynamic {});
    facet.domains.insert(
        "codes".into(),
        DomainSpec::Static {
            keys: vec!["a".into(), "b".into()],
        },
    );
    facet.domains.insert(
        "grid".into(),
        DomainSpec::Multi {
            dimensions: vec![
                Dimension {
                    name: "region".into(),
                    domain: REGIONS.into(),
                },
                Dimension {
                    name: "code".into(),
                    domain: "codes".into(),
                },
            ],
        },
    );
    for (asset, domain) in [(ORDERS, REGIONS), (GRID, "grid")] {
        facet.assets.insert(
            asset.into(),
            AssetPartitionSpec {
                domain: domain.into(),
                extent: ExtentSpec::default(),
            },
        );
    }
    let reported = OutputPort {
        mapping: None,
        reported: true,
    };
    facet.ports.insert(
        "lands".into(),
        TaskPorts {
            inputs: Vec::new(),
            outputs: BTreeMap::from([(ORDERS.into(), reported.clone()), (GRID.into(), reported)]),
            consumes: Vec::new(),
        },
    );

    // The first run registers the domains; `eu` and `us` exist, `us` is
    // retired.
    let run = e.submit(&plan, &request("landing")).unwrap();
    let keys = |keys: &[&str]| keys.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>();
    e.change_membership(REGIONS, &keys(&["eu", "us"]), &[], "operator", None)
        .unwrap();
    e.change_membership(REGIONS, &[], &keys(&["us"]), "operator", None)
        .unwrap();
    let mut store = h.connect();
    let revision = |store: &mut B::Store| {
        read(store, |tx| tx.load_partition_domain(REGIONS))
            .unwrap()
            .revision
    };
    assert_eq!(revision(&mut store), 3);
    let admission = admit(&mut e, &worker, &id(&run, "lands"));

    let mut envelope = succeed(&admission, "landing-lands");
    envelope.outputs = vec![
        value("asset.0@eu", b"1"),
        value("asset.0@ap", b"2"),
        value("asset.1@sa|a", b"3"),
    ];
    envelope.empty = vec!["asset.0@us".into()];
    let mut absent = envelope.clone();
    absent.commit = "landing-absent-code".into();
    absent.outputs.push(value("asset.1@eu|z", b"4"));
    rejected(e.complete(&absent), Rejection::Conflict);
    assert_eq!(revision(&mut store), 3, "a refusal adds no member");

    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(revision(&mut store), 4, "one revision for the completion");
    let member = |store: &mut B::Store, key: &str| {
        let row = read(store, |tx| tx.load_partition_member(REGIONS, key)).unwrap();
        (
            row.ordinal,
            row.added_revision,
            row.source,
            row.retired_revision,
        )
    };
    assert_eq!(member(&mut store, "eu"), (0, 2, "operator".into(), None));
    assert_eq!(member(&mut store, "us"), (1, 4, "completion".into(), None));
    // New keys take the next ordinals, ascending by key.
    assert_eq!(member(&mut store, "ap"), (2, 4, "completion".into(), None));
    assert_eq!(member(&mut store, "sa"), (3, 4, "completion".into(), None));

    let (records, _) = e.asset_records("landing-lands").unwrap();
    assert_eq!(
        shape(&records),
        [
            record(GRID, Some("sa|a"), Coverage::Value, "asset.1@sa|a", 1, 0),
            record(ORDERS, Some("ap"), Coverage::Value, "asset.0@ap", 1, 2),
            record(ORDERS, Some("eu"), Coverage::Value, "asset.0@eu", 1, 0),
            record(ORDERS, Some("us"), Coverage::Empty, "", 0, 1),
        ]
    );
    // A reported port requests nothing: what it landed is all it covers.
    let coverage = e.slice_coverage(&id(&run, "lands")).unwrap().unwrap();
    assert!(coverage.requested[ORDERS].reported);
    assert!(coverage.unfilled(ORDERS).is_empty());
    assert_eq!(coverage.actual.len(), 4);
}
