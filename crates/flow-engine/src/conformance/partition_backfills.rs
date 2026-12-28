//! Partition backfills and partition necessity (R32-M4-01 section 6.3,
//! PT-09) on every backend.
//!
//! - A campaign over a dynamic domain pins the domain's revision at
//!   creation: a key retired, discovered or reintroduced while it runs
//!   changes neither its membership nor what its member runs read, and a
//!   later campaign sees the new revision (the S10 campaign clause).
//! - Each member run pins every domain of the plan at the campaign's
//!   revision, so an `all` mapping's upstream requirements are the
//!   campaign's membership cut even after a concurrent discovery, while a
//!   fresh run sees the new members (the S12 campaign clause).
//! - `chunk` runs consecutive windows as one member selecting a range;
//!   `reprocess missing|stale|all` is read per partition from PT-07's
//!   status; `--asset` narrows the outputs and the run's selection;
//!   coverage is reported by slice. `reprocess failed` reads earlier
//!   campaigns' members and passes a failed partition written since by
//!   another run.
//! - AU-12: the `backfill:` policy of a partitioned flow fills the
//!   partitions its outputs are missing inside the lookback, stops at a
//!   partition in progress, never fills one whose scheduled run failed,
//!   and offers each partition once.

use super::backfills::{code, pass, requests, row_of};
use super::project_schedules::{HORIZON, NOW, value};
use super::*;
use crate::assets::TaskAssets;
use crate::automation::backfill::{
    BACKFILL_INVALID, BackfillSpec, Cursor, Membership, Reprocess, definition,
};
use crate::automation::fill;
use crate::eligibility::PolicySpec;
use crate::partition::status::{Span, Status, StatusQuery};
use crate::partition::{AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing};
use crate::project::{
    CalendarSource, Desired, DesiredAutomation, DesiredDomain, DesiredFlow, OnMissing, canonical,
};
use flow_core::slices::{Mapping, Selection, key::format_date};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_partition_backfill_keeps_its_pinned_dynamic_membership_through_retire_and_reintroduce",
            dynamic_campaign,
        ),
        (
            "a_partition_backfill_member_reads_an_all_mapping_at_the_campaign_cut",
            all_mapping,
        ),
        (
            "chunk_reprocess_and_asset_follow_partition_status_and_coverage_is_by_slice",
            chunks_and_status,
        ),
        (
            "reprocess_failed_runs_the_partitions_whose_newest_earlier_member_failed",
            reprocess_failed,
        ),
        (
            "reprocess_failed_passes_a_failed_partition_written_since_by_another_run",
            reprocess_failed_written_since,
        ),
        (
            "a_partition_backfill_refuses_what_its_membership_cannot_run",
            refusals,
        ),
        (
            "a_policy_of_a_partitioned_flow_fills_missing_partitions_once_and_never_a_failed_one",
            necessity,
        ),
    ]
}

const FLOW: &str = "orders";
const ORDERS: &str = "sales:orders";
const REPORT: &str = "sales:report";
const TOTALS: &str = "sales:totals";
const CUSTOMERS: &str = "customers";
const DAILY: &str = "daily";
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

fn slot() -> SlotContract {
    SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }
}

/// A plan whose tasks each write one asset bound to a domain: `(task,
/// asset, domain)`, with input ports `(task, parameter, asset, mapping)`.
fn plan(
    outputs: &[(&str, &str, &str)],
    inputs: &[(&str, &str, &str, Option<Mapping>)],
) -> PlanSpec {
    let mut tasks = Vec::new();
    for (name, ..) in outputs {
        let mut spec = task(name);
        spec.outputs = vec![slot()];
        tasks.push(spec);
    }
    let mut plan = plan_of(tasks);
    for (name, asset, domain) in outputs {
        plan.assets.insert(
            (*name).into(),
            TaskAssets {
                outputs: BTreeMap::from([((*asset).into(), "asset.0".into())]),
                ..TaskAssets::default()
            },
        );
        plan.partitions.assets.insert(
            (*asset).into(),
            AssetPartitionSpec {
                domain: (*domain).into(),
                extent: ExtentSpec::default(),
            },
        );
        let spec = match *domain {
            CUSTOMERS => DomainSpec::Dynamic {},
            _ => DomainSpec::Time(flow_core::slices::TimeSpec::new(
                flow_core::slices::Grain::Day,
                "UTC",
            )),
        };
        plan.partitions.domains.insert((*domain).into(), spec);
    }
    for (name, parameter, asset, mapping) in inputs {
        plan.partitions
            .ports
            .entry((*name).into())
            .or_default()
            .inputs
            .push(InputPort {
                parameter: (*parameter).into(),
                asset: (*asset).into(),
                mapping: mapping.clone(),
                missing: Missing::Fail,
                from: None,
            });
    }
    plan
}

fn domain(name: &str) -> DesiredDomain {
    if name == CUSTOMERS {
        return DesiredDomain {
            name: name.into(),
            values: vec![value("kind", json!("dynamic"))],
            calendar: None,
        };
    }
    DesiredDomain {
        name: name.into(),
        values: vec![
            value("kind", json!("time")),
            value("grain", json!("day")),
            value("timezone", json!("UTC")),
        ],
        calendar: Some(CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: HORIZON.0,
            end_utc: HORIZON.1,
        }),
    }
}

fn desired(plan: PlanSpec, automations: Vec<DesiredAutomation>) -> Desired {
    flows(vec![(FLOW, plan)], automations)
}

/// A project of `(name, plan)` flows and the domains their plans use.
fn flows(plans: Vec<(&str, PlanSpec)>, automations: Vec<DesiredAutomation>) -> Desired {
    let mut used: Vec<String> = plans
        .iter()
        .flat_map(|(_, plan)| plan.partitions.domains.keys().cloned())
        .collect();
    used.sort();
    used.dedup();
    let mut want = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: plans
            .into_iter()
            .map(|(name, plan)| DesiredFlow {
                name: name.into(),
                values: vec![value("file", json!(format!("flows/{name}.py")))],
                plan,
            })
            .collect(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    want.partitions.domains = used.iter().map(|d| domain(d)).collect();
    want
}

fn apply<S: Store>(e: &mut Engine<S>, want: &Desired) {
    let planned = e.plan_project(want).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

/// A frozen clock at midnight, a few days ahead, inside the horizon.
fn clock<B: Backend>(h: &mut Harness<B>, e: &mut E<B>) -> i64 {
    let now = e.now_ms().unwrap().max(NOW);
    let t0 = (now / DAY + 8) * DAY;
    h.controls.freeze_clock(t0);
    t0
}

fn day(at_ms: i64) -> String {
    format_date(at_ms.div_euclid(DAY)).unwrap()
}

fn change<S: Store>(e: &mut Engine<S>, add: &[&str], retire: &[&str]) -> i64 {
    let owned = |keys: &[&str]| keys.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>();
    e.change_membership(CUSTOMERS, &owned(add), &owned(retire), "operator", None)
        .unwrap();
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_partition_domain(CUSTOMERS)
        .unwrap()
        .unwrap()
        .revision
}

fn partitions(domain: Option<&str>, selection: Selection) -> Membership {
    Membership::Partitions {
        domain: domain.map(str::to_owned),
        selection,
        chunk: None,
        assets: Vec::new(),
    }
}

fn campaign(name: &str, membership: Membership) -> BackfillSpec {
    BackfillSpec {
        name: Some(name.into()),
        ..BackfillSpec::operator(FLOW, membership)
    }
}

fn cursor<S: Store>(e: &mut Engine<S>, name: &str) -> Cursor {
    Cursor::parse(row_of(e, name).cursor.as_deref().unwrap()).unwrap()
}

fn context(row: &AutomationRequestRow) -> Json {
    serde_json::from_str(&row.context).unwrap()
}

/// `(domain, revision, selection)` of each pin of `run`.
fn pins<S: Store>(e: &mut Engine<S>, run: &str) -> Vec<(String, i64, Json)> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_run_partitions(run)
        .unwrap()
        .into_iter()
        .map(|row| {
            let selection = serde_json::from_str(&row.selection).unwrap();
            (row.domain, row.revision, selection)
        })
        .collect()
}

/// The upstream keys `run`'s `task` pinned for its input `parameter`.
fn inputs<S: Store>(e: &mut Engine<S>, run: &str, task: &str) -> Vec<String> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_asset_inputs(run, Some(task))
        .unwrap()
        .into_iter()
        .map(|row| row.partition_key)
        .collect()
}

/// Run every ready task of `run`, each writing a value of its output at
/// the keys `keys(task)` gives (`ok: false` fails it).
fn finish<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    run: &str,
    keys: &dyn Fn(&str) -> Vec<String>,
    ok: bool,
) {
    loop {
        let page = e.run_page(run, None, 256).unwrap();
        let ready: Vec<_> = page
            .tasks
            .iter()
            .filter(|(row, _)| row.state == InvocationState::Ready)
            .map(|(row, _)| row.id.clone())
            .collect();
        if ready.is_empty() {
            return;
        }
        for id in ready {
            let admission = admit(e, worker, &id);
            let commit = format!("{}-{}-{}", id.run, id.task, admission.fence.epoch);
            let envelope = if ok {
                let mut envelope = succeed(&admission, &commit);
                envelope.outputs = keys(&id.task)
                    .iter()
                    .map(|key| Output::inline(&format!("asset.0@{key}"), &codec(), *b"[1]"))
                    .collect();
                envelope
            } else {
                fail(&admission, &commit, "data")
            };
            e.complete(&envelope).unwrap();
        }
        drain(e);
    }
}

/// The keys `run` selects in `domain` (its context's `partitions`).
fn selected<S: Store>(e: &mut Engine<S>, run: &str, domain: &str) -> Vec<String> {
    pins(e, run)
        .into_iter()
        .find(|(d, ..)| d == domain)
        .map(|(_, _, selection)| match &selection {
            Json::Object(fields) if fields.contains_key("keys") => fields["keys"]
                .as_array()
                .unwrap()
                .iter()
                .map(|k| k.as_str().unwrap().to_owned())
                .collect(),
            Json::Object(fields) if fields.contains_key("range") => {
                let range = fields["range"].as_array().unwrap();
                let (first, last) = (range[0].as_str().unwrap(), range[1].as_str().unwrap());
                let mut out = vec![first.to_owned()];
                let mut at = flow_core::slices::key::parse_date(first).unwrap();
                while out.last().unwrap() != last {
                    at += 1;
                    out.push(format_date(at).unwrap());
                }
                out
            }
            other => panic!("unexpected selection {other}"),
        })
        .unwrap_or_default()
}

/// Run each dispatched, unfinished member of `name`, writing every output
/// at the keys its run selects in the campaign's domain.
fn finish_members<S: Store>(e: &mut Engine<S>, worker: &str, name: &str, domain: &str) -> usize {
    let runs: Vec<String> = requests(e, name)
        .into_iter()
        .filter(|row| row.state == RequestState::Dispatched && row.outcome.is_none())
        .filter_map(|row| row.run)
        .collect();
    for run in &runs {
        let keys = selected(e, run, domain);
        finish(e, worker, run, &|_| keys.clone(), true);
    }
    runs.len()
}

fn status<S: Store>(e: &mut Engine<S>, asset: &str, keys: &[String]) -> Vec<Status> {
    e.partition_status(&StatusQuery {
        asset,
        span: Span::Keys(keys.to_vec()),
        only: None,
        after: None,
        limit: 64,
    })
    .unwrap()
    .slices
    .into_iter()
    .map(|slice| slice.status)
    .collect()
}

/// R32-S10 at the engine: a campaign over every member of `customers` at
/// revision r pages its members from r. While it runs, `bolt` is retired,
/// `dana` discovered and `bolt` reintroduced: the campaign still admits
/// acme, bolt and cole, each member run pinning revision r, and never
/// dana. A campaign created afterwards pins the new revision.
fn dynamic_campaign<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    clock(h, &mut e);
    apply(
        &mut e,
        &desired(plan(&[("loads", ORDERS, CUSTOMERS)], &[]), vec![]),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let pinned = change(&mut e, &["acme", "bolt", "cole"], &[]);
    let mut spec = campaign("customers-all", partitions(None, Selection::All));
    spec.max_active = Some(1);
    e.create_backfill(&spec).unwrap();
    let stored = definition(&row_of(&mut e, "customers-all").document).unwrap();
    let crate::automation::backfill::Pinned::Partitions(pinned_campaign) = &stored.pinned else {
        panic!("a partition campaign: {stored:?}");
    };
    assert_eq!(pinned_campaign.domain, CUSTOMERS, "inferred: one domain");
    assert_eq!(pinned_campaign.revisions[CUSTOMERS], pinned);
    assert_eq!(pinned_campaign.assets, vec![ORDERS.to_owned()]);
    assert!(e.create_backfill(&spec).unwrap().replayed);

    let (evaluated, dispatched) = pass(h, &mut e);
    assert_eq!((evaluated.requested, dispatched.dispatched), (1, 1));
    let first = &requests(&mut e, "customers-all")[0];
    assert_eq!(first.key, "acme");
    assert_eq!(
        context(first)["partitions"],
        json!({CUSTOMERS: {"keys": ["acme"]}})
    );
    assert_eq!(
        context(first)["partition_revisions"],
        json!({CUSTOMERS: pinned})
    );
    // Retire, discover and reintroduce while acme runs.
    let retired = change(&mut e, &["dana"], &["bolt"]);
    let reintroduced = change(&mut e, &["bolt"], &[]);
    assert!(retired > pinned && reintroduced > retired);
    for _ in 0..3 {
        finish_members(&mut e, &worker, "customers-all", CUSTOMERS);
        pass(h, &mut e);
    }
    let rows = requests(&mut e, "customers-all");
    assert_eq!(
        rows.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
        ["acme", "bolt", "cole"],
        "the pinned membership, not the current one"
    );
    for row in &rows {
        let run = row.run.clone().unwrap();
        assert_eq!(
            pins(&mut e, &run),
            vec![(
                CUSTOMERS.to_owned(),
                pinned,
                json!({"keys": [row.key.clone()]})
            )],
            "{run} pins the campaign's revision"
        );
        assert_eq!(row.outcome, Some(RunOutcome::Succeeded), "{run}");
    }
    let row = row_of(&mut e, "customers-all");
    assert_eq!(row.state, AutomationState::Completed);
    let view = e.show_backfill("customers-all", None, 20).unwrap().unwrap();
    let slices = view.slices.unwrap();
    assert_eq!(slices.revision, pinned);
    assert_eq!((slices.requested, slices.succeeded), (3, 3));
    assert_eq!(slices.materialized, 3);
    assert_eq!(view.cursor.unwrap().consumed, 3);
    // A campaign created now pins the current revision and pages its
    // members: acme, cole, dana and bolt again.
    e.create_backfill(&campaign("customers-now", partitions(None, Selection::All)))
        .unwrap();
    let later = definition(&row_of(&mut e, "customers-now").document).unwrap();
    let crate::automation::backfill::Pinned::Partitions(later) = later.pinned else {
        panic!("a partition campaign");
    };
    assert_eq!(later.revisions[CUSTOMERS], reintroduced);
    // Every partition is current: nothing runs under `missing`.
    pass(h, &mut e);
    pass(h, &mut e);
    assert!(
        requests(&mut e, "customers-now")
            .iter()
            .all(|r| r.key == "dana"),
        "only dana has no record"
    );
}

/// R32-S12 at the engine: `totals` (daily) reads every member of
/// `customers` (written by `loads` of the same flow) through an `all`
/// mapping. A campaign over days selecting `totals` pins `customers` at r;
/// `loads` is not selected, so its domain needs no selection. After `cole`
/// is discovered, a later member's run still requires acme and bolt only,
/// the cut its campaign pinned, while a fresh run requires cole too.
fn all_mapping<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    let totals = plan(
        &[("loads", ORDERS, CUSTOMERS), ("totals", TOTALS, DAILY)],
        &[("totals", "orders", ORDERS, Some(Mapping::All))],
    );
    apply(&mut e, &desired(totals, vec![]));
    let worker = e.register_worker("worker", "host").unwrap();
    let pinned = change(&mut e, &["acme", "bolt", "cole"], &[]);
    // Every member's upstream slice exists.
    let seed = RunRequest::with_context(
        Some("seed".into()),
        plan::context_document(&json!({
            "partitions": {CUSTOMERS: "all"},
            "select": {"tasks": ["loads"]},
        }))
        .unwrap(),
    );
    e.submit_flow(FLOW, &seed).unwrap();
    let members = || vec!["acme".to_owned(), "bolt".to_owned(), "cole".to_owned()];
    finish(&mut e, &worker, "seed", &|_| members(), true);
    let pinned = {
        // The campaign's cut: cole is retired again before it starts.
        let _ = pinned;
        change(&mut e, &[], &["cole"])
    };
    let mut spec = campaign(
        "totals-days",
        Membership::Partitions {
            domain: Some(DAILY.into()),
            selection: Selection::range(&day(t0 - 2 * DAY), &day(t0 - DAY)),
            chunk: None,
            assets: vec![TOTALS.into()],
        },
    );
    spec.max_active = Some(1);
    e.create_backfill(&spec).unwrap();
    pass(h, &mut e);
    let first = requests(&mut e, "totals-days")[0].run.clone().unwrap();
    // Rediscovery while the campaign runs, before and after its first
    // member's task is admitted.
    let discovered = change(&mut e, &["cole"], &[]);
    assert!(discovered > pinned);
    let required = totals_inputs(&mut e, &worker, &first, &day(t0 - 2 * DAY));
    assert_eq!(required, ["acme", "bolt"]);
    pass(h, &mut e);
    let rows = requests(&mut e, "totals-days");
    assert_eq!(rows.len(), 2);
    let second = rows[1].run.clone().unwrap();
    assert!(
        pins(&mut e, &second)
            .iter()
            .any(|(domain, revision, _)| domain == CUSTOMERS && *revision == pinned),
        "every domain of the plan is pinned at the campaign's revision"
    );
    assert_eq!(
        totals_inputs(&mut e, &worker, &second, &day(t0 - DAY)),
        ["acme", "bolt"],
        "the campaign's cut determines the requirements"
    );
    pass(h, &mut e);
    assert_eq!(
        row_of(&mut e, "totals-days").state,
        AutomationState::Completed
    );
    // Without a selection of tasks, `loads` runs too and needs one of
    // `customers`.
    let whole = RunRequest::with_context(
        Some("whole".into()),
        plan::context_document(&json!({"partitions": {DAILY: {"keys": [day(t0 - DAY)]}}})).unwrap(),
    );
    assert_eq!(
        code(e.submit_flow(FLOW, &whole)),
        "PARTITION_SELECTION_REQUIRED"
    );
    // A fresh run now requires the discovered member too.
    let fresh = RunRequest::with_context(
        Some("fresh".into()),
        plan::context_document(&json!({
            "partitions": {DAILY: {"keys": [day(t0 - DAY)]}},
            "select": {"assets": [TOTALS]},
        }))
        .unwrap(),
    );
    e.submit_flow(FLOW, &fresh).unwrap();
    assert_eq!(
        totals_inputs(&mut e, &worker, "fresh", &day(t0 - DAY)),
        ["acme", "bolt", "cole"]
    );
}

/// Admit `totals` of `run`, read the upstream keys its input pinned, and
/// complete it writing `key`.
fn totals_inputs<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, key: &str) -> Vec<String> {
    let page = e.run_page(run, None, 16).unwrap();
    let task = page
        .tasks
        .iter()
        .find(|(row, _)| row.id.task == "totals")
        .map(|(row, _)| row.id.clone())
        .unwrap();
    let admission = admit(e, worker, &task);
    let required = inputs(e, run, "totals");
    let mut envelope = succeed(&admission, &format!("{run}-totals"));
    envelope.outputs = vec![Output::inline(&format!("asset.0@{key}"), &codec(), *b"[1]")];
    e.complete(&envelope).unwrap();
    drain(e);
    required
}

/// `chunk: 2` over five days admits three members selecting a range of
/// two days, two days and one. `reprocess: missing` then runs nothing
/// (every partition current, counted as kept), and after `loads` alone
/// reruns one day, `reprocess: stale` with `--asset sales:report` runs
/// only that day and only `report`. Coverage counts partitions.
fn chunks_and_status<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    let plan = plan(
        &[("loads", ORDERS, DAILY), ("report", REPORT, DAILY)],
        &[("report", "orders", ORDERS, None)],
    );
    apply(&mut e, &desired(plan, vec![]));
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=5).rev().map(|n| day(t0 - n * DAY)).collect();
    let span = Selection::range(&days[0], &days[4]);
    let spec = campaign(
        "five-days",
        Membership::Partitions {
            domain: None,
            selection: span.clone(),
            chunk: Some(2),
            assets: Vec::new(),
        },
    );
    e.create_backfill(&spec).unwrap();
    let (evaluated, dispatched) = pass(h, &mut e);
    assert_eq!((evaluated.requested, dispatched.dispatched), (3, 3));
    let rows = requests(&mut e, "five-days");
    let expect = [
        (days[0].clone(), json!({"range": [days[0], days[1]]})),
        (days[2].clone(), json!({"range": [days[2], days[3]]})),
        (days[4].clone(), json!({"keys": [days[4]]})),
    ];
    for (row, (key, selection)) in rows.iter().zip(&expect) {
        assert_eq!(&row.key, key);
        assert_eq!(context(row)["partitions"][DAILY], *selection);
    }
    assert_eq!(finish_members(&mut e, &worker, "five-days", DAILY), 3);
    pass(h, &mut e);
    assert_eq!(
        row_of(&mut e, "five-days").state,
        AutomationState::Completed
    );
    let view = e.show_backfill("five-days", None, 20).unwrap().unwrap();
    let slices = view.slices.unwrap();
    assert_eq!(
        (slices.chunk, slices.requested, slices.succeeded),
        (2, 5, 5)
    );
    assert_eq!(slices.materialized, 5);
    assert_eq!(view.coverage.requests, 3, "three member runs");
    assert_eq!(view.cursor.unwrap().consumed, 5, "five partitions consumed");
    assert_eq!(status(&mut e, REPORT, &days), vec![Status::Current; 5]);

    // Missing: everything is current.
    e.create_backfill(&campaign("again", partitions(None, span.clone())))
        .unwrap();
    pass(h, &mut e);
    assert!(requests(&mut e, "again").is_empty());
    assert_eq!(row_of(&mut e, "again").state, AutomationState::Completed);
    let kept = cursor(&mut e, "again").kept;
    assert_eq!(kept, BTreeMap::from([("current".to_owned(), 5)]));
    let slices = e.show_backfill("again", None, 20).unwrap().unwrap().slices;
    assert_eq!(slices.unwrap().not_run["current"], 5);

    // `loads` alone reruns the third day: `report` is stale there.
    let rerun = RunRequest::with_context(
        Some("loads-again".into()),
        plan::context_document(&json!({
            "partitions": {DAILY: {"keys": [days[2]]}},
            "select": {"assets": [ORDERS]},
        }))
        .unwrap(),
    );
    e.submit_flow(FLOW, &rerun).unwrap();
    finish(
        &mut e,
        &worker,
        "loads-again",
        &|_| vec![days[2].clone()],
        true,
    );
    assert_eq!(status(&mut e, REPORT, &days[2..3]), [Status::Stale]);
    let stale = BackfillSpec {
        reprocess: Some(Reprocess::Stale),
        ..campaign(
            "stale-report",
            Membership::Partitions {
                domain: Some(DAILY.into()),
                selection: span,
                chunk: Some(4),
                assets: vec![REPORT.into()],
            },
        )
    };
    e.create_backfill(&stale).unwrap();
    pass(h, &mut e);
    let rows = requests(&mut e, "stale-report");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, days[2]);
    assert_eq!(
        context(&rows[0])["select"],
        json!({"assets": [REPORT]}),
        "the run selects the asset"
    );
    let run = rows[0].run.clone().unwrap();
    let page = e.run_page(&run, None, 16).unwrap();
    let state = |task: &str| {
        page.tasks
            .iter()
            .find(|(row, _)| row.id.task == task)
            .map(|(row, _)| row.state)
            .unwrap()
    };
    assert_eq!(state("loads"), InvocationState::Skipped);
    finish(&mut e, &worker, &run, &|_| vec![days[2].clone()], true);
    pass(h, &mut e);
    assert_eq!(status(&mut e, REPORT, &days), vec![Status::Current; 5]);
    let kept = cursor(&mut e, "stale-report").kept;
    assert_eq!(kept, BTreeMap::from([("current".to_owned(), 4)]));
}

/// `--reprocess failed` over partitions reads the members of the earlier
/// campaigns of the flow, latest first. `first` (`chunk: 2`) runs four
/// days: d0 and d1 succeed, d2 and d3 fail. `second` (`failed`, one day per
/// member) over five days passes d0 and d1 (`succeeded`), reruns d2 and d3
/// and runs d4, which no campaign ran (the `missing` rule): d2 fails again,
/// the rest succeed. `third` then runs only d2: d3 failed in `first` but
/// later succeeded in `second`. A day in progress elsewhere is passed over.
fn reprocess_failed<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    apply(
        &mut e,
        &desired(plan(&[("loads", ORDERS, DAILY)], &[]), vec![]),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=5).rev().map(|n| day(t0 - n * DAY)).collect();
    // Finish every unfinished member of `name`, failing those whose run
    // selects a day of `failing`.
    let settle = |e: &mut E<B>, name: &str, failing: &[&String]| {
        let runs: Vec<String> = requests(e, name)
            .into_iter()
            .filter(|row| row.state == RequestState::Dispatched && row.outcome.is_none())
            .filter_map(|row| row.run)
            .collect();
        for run in &runs {
            let keys = selected(e, run, DAILY);
            let ok = !keys.iter().any(|key| failing.contains(&key));
            finish(e, &worker, run, &|_| keys.clone(), ok);
        }
    };
    let failed = |name: &str, span: Selection, chunk: Option<u32>| BackfillSpec {
        reprocess: Some(Reprocess::Failed),
        ..campaign(
            name,
            Membership::Partitions {
                domain: None,
                selection: span,
                chunk,
                assets: Vec::new(),
            },
        )
    };
    let first = BackfillSpec {
        reprocess: Some(Reprocess::All),
        ..failed("first", Selection::range(&days[0], &days[3]), Some(2))
    };
    e.create_backfill(&first).unwrap();
    pass(h, &mut e);
    settle(&mut e, "first", &[&days[2], &days[3]]);
    pass(h, &mut e);
    assert_eq!(row_of(&mut e, "first").state, AutomationState::Completed);

    let span = Selection::range(&days[0], &days[4]);
    e.create_backfill(&failed("second", span.clone(), None))
        .unwrap();
    let stored = definition(&row_of(&mut e, "second").document).unwrap();
    assert_eq!(stored.prior, ["first"], "the earlier campaign is recorded");
    pass(h, &mut e);
    let ran: Vec<String> = requests(&mut e, "second")
        .into_iter()
        .map(|row| row.key)
        .collect();
    assert_eq!(ran, days[2..].to_vec());
    assert_eq!(
        cursor(&mut e, "second").kept,
        BTreeMap::from([("succeeded".to_owned(), 2)])
    );
    settle(&mut e, "second", &[&days[2]]);
    pass(h, &mut e);
    assert_eq!(row_of(&mut e, "second").state, AutomationState::Completed);

    // A day in progress elsewhere is passed over: d2 runs in an ordinary
    // run while `busy` evaluates.
    let ordinary = RunRequest::with_context(
        Some("ordinary".into()),
        plan::context_document(&json!({"partitions": {DAILY: {"keys": [days[2]]}}})).unwrap(),
    );
    e.submit_flow(FLOW, &ordinary).unwrap();
    let page = e.run_page("ordinary", None, 16).unwrap();
    let admission = admit(&mut e, &worker, &page.tasks[0].0.id);
    e.create_backfill(&failed("busy", span.clone(), None))
        .unwrap();
    pass(h, &mut e);
    assert!(requests(&mut e, "busy").is_empty());
    assert_eq!(
        cursor(&mut e, "busy").kept,
        BTreeMap::from([("in_progress".to_owned(), 1), ("succeeded".to_owned(), 4)])
    );
    e.complete(&fail(&admission, "ordinary-loads", "data"))
        .unwrap();
    drain(&mut e);

    e.create_backfill(&failed("third", span, None)).unwrap();
    pass(h, &mut e);
    let ran: Vec<String> = requests(&mut e, "third")
        .into_iter()
        .map(|row| row.key)
        .collect();
    assert_eq!(
        ran,
        [days[2].clone()],
        "only the day whose newest member failed"
    );
    settle(&mut e, "third", &[]);
    pass(h, &mut e);
    assert_eq!(status(&mut e, ORDERS, &days), vec![Status::Current; 5]);
}

/// `--reprocess failed` passes a partition whose newest earlier member
/// failed when an output record of it was accepted after that member's
/// run ended, as `rflow partitions status` reads it. An ordinary run
/// writes d2, then `first` runs d0..d2 and d1 and d2 fail; a later
/// ordinary run writes d1. `again` (`failed`) runs only d2, whose record
/// predates the failure, and counts d0 and d1 as `succeeded`.
fn reprocess_failed_written_since<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    apply(
        &mut e,
        &desired(plan(&[("loads", ORDERS, DAILY)], &[]), vec![]),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=3).rev().map(|n| day(t0 - n * DAY)).collect();
    let ordinary = |e: &mut E<B>, name: &str, key: &String| {
        let request = RunRequest::with_context(
            Some(name.into()),
            plan::context_document(&json!({"partitions": {DAILY: {"keys": [key]}}})).unwrap(),
        );
        e.submit_flow(FLOW, &request).unwrap();
        finish(e, &worker, name, &|_| vec![key.clone()], true);
    };
    let spec = |name: &str, reprocess: Reprocess| BackfillSpec {
        reprocess: Some(reprocess),
        ..campaign(name, partitions(None, Selection::range(&days[0], &days[2])))
    };
    ordinary(&mut e, "before", &days[2]);
    h.controls.advance(1_000);

    e.create_backfill(&spec("first", Reprocess::All)).unwrap();
    pass(h, &mut e);
    let runs: Vec<String> = requests(&mut e, "first")
        .into_iter()
        .filter_map(|row| row.run)
        .collect();
    assert_eq!(runs.len(), 3);
    for run in &runs {
        let keys = selected(&mut e, run, DAILY);
        let ok = keys == [days[0].clone()];
        finish(&mut e, &worker, run, &|_| keys.clone(), ok);
    }
    pass(h, &mut e);
    assert_eq!(row_of(&mut e, "first").state, AutomationState::Completed);
    h.controls.advance(1_000);

    ordinary(&mut e, "after", &days[1]);
    h.controls.advance(1_000);
    // Status agrees: d1 and d2 both hold a current record.
    assert_eq!(status(&mut e, ORDERS, &days), vec![Status::Current; 3]);

    e.create_backfill(&spec("again", Reprocess::Failed))
        .unwrap();
    pass(h, &mut e);
    let ran: Vec<String> = requests(&mut e, "again")
        .into_iter()
        .map(|row| row.key)
        .collect();
    assert_eq!(
        ran,
        [days[2].clone()],
        "d1 was written after its member failed; d2 only before"
    );
    assert_eq!(
        cursor(&mut e, "again").kept,
        BTreeMap::from([("succeeded".to_owned(), 2)])
    );
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    let plan = plan(
        &[("loads", ORDERS, DAILY), ("people", REPORT, CUSTOMERS)],
        &[],
    );
    apply(&mut e, &desired(plan, vec![]));
    let range = Selection::range(&day(t0 - 2 * DAY), &day(t0 - DAY));
    let with =
        |domain: Option<&str>, selection: Selection, chunk: Option<u32>| Membership::Partitions {
            domain: domain.map(str::to_owned),
            selection,
            chunk,
            assets: Vec::new(),
        };
    // Two domains: name one.
    assert_eq!(
        code(e.create_backfill(&campaign("b", with(None, range.clone(), None)))),
        BACKFILL_INVALID
    );
    for (membership, reprocess) in [
        (with(Some("weekly"), range.clone(), None), None),
        (with(Some(DAILY), range.clone(), Some(0)), None),
    ] {
        let spec = BackfillSpec {
            reprocess,
            ..campaign("b", membership)
        };
        assert_eq!(code(e.create_backfill(&spec)), BACKFILL_INVALID, "{spec:?}");
    }
    // A key that is not one of the domain: the partition code.
    let bad = campaign(
        "b",
        with(Some(DAILY), Selection::range("2024-13-01", "x"), None),
    );
    assert_eq!(code(e.create_backfill(&bad)), "PARTITION_KEY_INVALID");
    let mut stale = campaign(
        "b",
        Membership::Every {
            every_ms: HOUR,
            from_ms: t0 - DAY,
            to_ms: t0,
        },
    );
    stale.reprocess = Some(Reprocess::Stale);
    assert_eq!(code(e.create_backfill(&stale)), BACKFILL_INVALID);
    let other = Membership::Partitions {
        domain: Some(DAILY.into()),
        selection: range,
        chunk: None,
        assets: vec![REPORT.into()],
    };
    assert_eq!(
        code(e.create_backfill(&campaign("b", other))),
        BACKFILL_INVALID,
        "--asset names an output of the domain"
    );
}

const SCHEDULE: &str = "nightly";

/// The project of [`necessity`]: a daily schedule selecting the previous
/// day, and its `backfill:` policy with a five-day lookback.
fn scheduled(t0: i64) -> Desired {
    let schedule = DesiredAutomation {
        kind: AutomationKind::Schedule,
        name: SCHEDULE.into(),
        flow: FLOW.into(),
        values: vec![
            value("flow", json!(FLOW)),
            value("every", json!("1d")),
            value("partitions", json!("previous")),
            value("catchup.mode", json!("none")),
        ],
        calendar: CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: 0,
            end_utc: 1,
        },
    };
    let _ = t0;
    desired(plan(&[("loads", ORDERS, DAILY)], &[]), vec![schedule])
}

fn policy_row(now_ms: i64) -> AutomationRow {
    let values = [
        ("flow", json!(FLOW)),
        ("lookback", json!("5d")),
        ("policy", json!(fill::POLICY)),
        ("schedule", json!(SCHEDULE)),
    ];
    let document = canonical(&Json::Array(
        values
            .into_iter()
            .map(|(path, value)| {
                json!({"path": path, "value": value, "origin": "explicit",
                       "source": "rflow_project.yml:4"})
            })
            .collect(),
    ));
    AutomationRow {
        name: fill::name(SCHEDULE),
        kind: AutomationKind::Condition,
        flow: Some(FLOW.into()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: Some(now_ms.to_string()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(now_ms),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: now_ms,
    }
}

fn write<S: Store>(e: &mut Engine<S>, mutations: Vec<Mutation>) {
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(mutations).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

/// The schedule `nightly` has evaluated through `at_ms`.
fn evaluated_through<S: Store>(e: &mut Engine<S>, at_ms: i64) {
    let row = row_of(e, SCHEDULE);
    let mut next = row.clone();
    next.cursor = Some(at_ms.to_string());
    next.revision += 1;
    write(
        e,
        vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        }],
    );
}

/// A finished schedule request at tick `at_ms` selecting `day`.
fn scheduled_request(at_ms: i64, selected: &str, outcome: RunOutcome) -> Mutation {
    let context = canonical(&json!({
        "automation": SCHEDULE,
        "key": flow_core::tick::key(at_ms / 1000),
        "partitions": {DAILY: {"keys": [selected]}},
    }));
    Mutation::InsertRequest(AutomationRequestRow {
        automation: SCHEDULE.into(),
        key: flow_core::tick::key(at_ms / 1000),
        flow: FLOW.into(),
        payload_digest: crate::context_digest(&context),
        context,
        evaluation: 1,
        member: None,
        created_at_ms: at_ms,
        state: RequestState::Dispatched,
        reason: None,
        not_before_ms: at_ms,
        run: Some(format!("{SCHEDULE}:{}", flow_core::tick::key(at_ms / 1000))),
        revision: Some("unused".into()),
        dispatched_at_ms: Some(at_ms),
        outcome: Some(outcome),
        finished_at_ms: Some(at_ms),
    })
}

/// AU-12: of the five days in the lookback, one has a record (a seed run),
/// one is missing because its scheduled run failed and one is being
/// produced. The policy stops before the one in progress, starts one
/// partition backfill of the two missing days before it with
/// `reprocess: missing`, then, once that run finishes and the backfill
/// completes, offers only what follows: each day once, the failed one
/// never.
fn necessity<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let t0 = clock(h, &mut e);
    apply(&mut e, &scheduled(t0));
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=5).rev().map(|n| day(t0 - n * DAY)).collect();
    // days[0] has a record; days[1] failed on schedule; days[3] in progress.
    let seed = |run: &str, key: &str| {
        RunRequest::with_context(
            Some(run.into()),
            plan::context_document(&json!({"partitions": {DAILY: {"keys": [key]}}})).unwrap(),
        )
    };
    e.submit_flow(FLOW, &seed("seed", &days[0])).unwrap();
    finish(&mut e, &worker, "seed", &|_| vec![days[0].clone()], true);
    write(
        &mut e,
        vec![
            scheduled_request(t0 - 3 * DAY, &days[1], RunOutcome::Failed),
            Mutation::InsertAutomation(policy_row(t0)),
        ],
    );
    e.submit_flow(FLOW, &seed("working", &days[3])).unwrap();
    evaluated_through(&mut e, t0);
    let policy = fill::name(SCHEDULE);
    e.evaluate_automations(16).unwrap();
    let cursor = fill::Cursor::parse(row_of(&mut e, &policy).cursor.as_deref()).unwrap();
    assert_eq!(cursor.domain.as_deref(), Some(DAILY));
    assert_eq!(
        cursor.slice.as_deref(),
        Some(days[2].as_str()),
        "stopped before days[3]"
    );
    let started = cursor.open.clone().unwrap();
    let backfill = definition(&row_of(&mut e, &started).document).unwrap();
    assert_eq!(backfill.reprocess, Reprocess::Missing);
    assert_eq!(backfill.started_by, format!("policy {policy}"));
    let crate::automation::backfill::Pinned::Partitions(filled) = &backfill.pinned else {
        panic!("a partition backfill");
    };
    assert_eq!(
        filled.selection,
        Selection::keys([days[2].clone()]),
        "neither the recorded nor the failed day"
    );
    e.dispatch_requests(16).unwrap();
    pass(h, &mut e);
    finish_members(&mut e, &worker, &started, DAILY);
    pass(h, &mut e);
    assert_eq!(row_of(&mut e, &started).state, AutomationState::Completed);
    // The working run finishes: what follows it is offered once.
    finish(&mut e, &worker, "working", &|_| vec![days[3].clone()], true);
    h.controls.advance(fill::RETRY_MS);
    e.evaluate_automations(16).unwrap();
    let cursor = fill::Cursor::parse(row_of(&mut e, &policy).cursor.as_deref()).unwrap();
    assert_eq!(cursor.slice.as_deref(), Some(days[4].as_str()));
    let second = cursor.open.clone().unwrap();
    assert_ne!(second, started);
    let backfill = definition(&row_of(&mut e, &second).document).unwrap();
    let crate::automation::backfill::Pinned::Partitions(filled) = &backfill.pinned else {
        panic!("a partition backfill");
    };
    assert_eq!(filled.selection, Selection::keys([days[4].clone()]));
    // Nothing is offered twice.
    e.dispatch_requests(16).unwrap();
    pass(h, &mut e);
    finish_members(&mut e, &worker, &second, DAILY);
    pass(h, &mut e);
    h.controls.advance(fill::RETRY_MS);
    e.evaluate_automations(16).unwrap();
    let cursor = fill::Cursor::parse(row_of(&mut e, &policy).cursor.as_deref()).unwrap();
    assert_eq!((cursor.started, cursor.open), (2, None));
    assert_eq!(status(&mut e, ORDERS, &days[1..2]), [Status::Missing]);
}
