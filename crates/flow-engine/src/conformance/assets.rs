//! Asset materializations and check verdicts on every backend (G-04): an
//! accepted success records one materialization per declared asset slot
//! and one verdict per declared check in its own transaction, a verdict
//! that contradicts the declaration is refused with nothing written, and
//! value retention keeps an asset's current value while a superseded one
//! follows the value rules.

use super::protected::asset;
use super::*;
use crate::assets::{CheckSpec, ReportedCheck, TaskAssets};
use crate::maintenance::MaintenanceSettings;
use crate::project::{Desired, DesiredResource, Value as Setting};
use flow_store_api::{CheckSeverity, CheckVerdict};
use serde_json::json;
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_accepted_success_records_its_materializations_and_verdicts",
            records,
        ),
        (
            "a_verdict_contradicting_the_declaration_is_refused_and_writes_nothing",
            contradictions,
        ),
        (
            "an_assets_current_value_is_kept_and_a_superseded_one_follows_value_rules",
            retention,
        ),
    ]
}

const DAY: i64 = 86_400_000;
const ORDERS: &str = "sales:orders";
const TOTALS: &str = "sales:totals";

fn slot(name: &str) -> SlotContract {
    SlotContract {
        slot: name.into(),
        codec_contract: codec(),
        required: true,
        keyed: false,
    }
}

fn check(asset: &str, severity: CheckSeverity) -> CheckSpec {
    CheckSpec {
        asset: asset.into(),
        severity,
    }
}

/// A plan whose task `loads` materializes `sales:orders` (slot `asset.0`)
/// and `sales:totals` (slot `asset.1`), with three checks, and a plain
/// task `report` after it.
fn plan() -> PlanSpec {
    let mut loads = task("loads");
    loads.outputs = vec![slot("asset.0"), slot("asset.1")];
    loads.writes = vec![asset(ORDERS, None), asset(TOTALS, None)];
    let mut plan = plan_of(vec![
        loads,
        after("report", TriggerRule::AllSuccess, &["loads"]),
    ]);
    plan.assets.insert(
        "loads".into(),
        TaskAssets {
            outputs: BTreeMap::from([
                (ORDERS.into(), "asset.0".into()),
                (TOTALS.into(), "asset.1".into()),
            ]),
            checks: BTreeMap::from([
                ("positive".into(), check(ORDERS, CheckSeverity::Error)),
                ("labelled".into(), check(ORDERS, CheckSeverity::Warn)),
                ("balanced".into(), check(TOTALS, CheckSeverity::Error)),
            ]),
            partitions: None,
        },
    );
    plan
}

fn reported(name: &str, verdict: CheckVerdict) -> ReportedCheck {
    ReportedCheck {
        name: name.into(),
        verdict,
        partition: None,
    }
}

fn loads_envelope(admission: &Admission, commit: &str, checks: Vec<ReportedCheck>) -> Envelope {
    let mut envelope = succeed(admission, commit);
    envelope.outputs = vec![
        Output::inline("asset.0", &codec(), *b"[1,2,3]"),
        Output::inline("asset.1", &codec(), *b"6"),
    ];
    envelope.checks = checks;
    envelope
}

fn claim_loads<S: Store>(e: &mut Engine<S>, worker: &str, run: &Submitted) -> Admission {
    admit(e, worker, &id(run, "loads"))
}

fn records<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan(), &request("assets")).unwrap();
    let admission = claim_loads(&mut e, &worker, &run);
    let envelope = loads_envelope(
        &admission,
        "assets-loads",
        vec![
            reported("positive", CheckVerdict::Pass),
            reported("labelled", CheckVerdict::Fail),
        ],
    );
    let receipt = e.complete(&envelope).unwrap();
    // A replay returns the same receipt and records nothing twice.
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    let (materializations, checks) = e.asset_records("assets-loads").unwrap();
    let found: Vec<_> = materializations
        .iter()
        .map(|m| {
            (
                m.asset.as_str(),
                m.partition.as_deref(),
                m.slot.as_str(),
                m.size,
                m.digest.clone(),
                m.task.as_str(),
                m.epoch,
                m.attempt == admission.fence.attempt,
            )
        })
        .collect();
    assert_eq!(
        found,
        [
            (
                ORDERS,
                None,
                "asset.0",
                7,
                blob_digest(b"[1,2,3]"),
                "loads",
                1,
                true
            ),
            (
                TOTALS,
                None,
                "asset.1",
                1,
                blob_digest(b"6"),
                "loads",
                1,
                true
            ),
        ]
    );
    let verdicts: Vec<_> = checks
        .iter()
        .map(|c| (c.check.as_str(), c.asset.as_str(), c.severity, c.verdict))
        .collect();
    // An unreported check over a materialized asset is `not_run`.
    assert_eq!(
        verdicts,
        [
            (
                "balanced",
                TOTALS,
                CheckSeverity::Error,
                CheckVerdict::NotRun
            ),
            ("labelled", ORDERS, CheckSeverity::Warn, CheckVerdict::Fail),
            ("positive", ORDERS, CheckSeverity::Error, CheckVerdict::Pass),
        ]
    );
    // A failed check never decides the outcome: dependants run.
    drain(&mut e);
    let report = admit(&mut e, &worker, &id(&run, "report"));
    e.complete(&succeed(&report, "assets-report")).unwrap();
    assert_eq!(
        e.asset_records("assets-report").unwrap(),
        (Vec::new(), Vec::new())
    );
}

fn contradictions<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    // A declaration naming an undeclared slot or check target is refused
    // at submission.
    let mut wrong = plan();
    wrong
        .assets
        .get_mut("loads")
        .unwrap()
        .outputs
        .insert("sales:x".into(), "nope".into());
    match e.submit(&wrong, &request("wrong")) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, "INVALID_TASK_ASSETS"),
        other => panic!("expected INVALID_TASK_ASSETS, got {other:?}"),
    }
    let run = e.submit(&plan(), &request("assets")).unwrap();
    let admission = claim_loads(&mut e, &worker, &run);
    for checks in [
        vec![reported("undeclared", CheckVerdict::Pass)],
        vec![
            reported("positive", CheckVerdict::Pass),
            reported("positive", CheckVerdict::Fail),
        ],
        vec![reported("positive", CheckVerdict::NotRun)],
    ] {
        let envelope = loads_envelope(&admission, "assets-loads", checks);
        assert!(e.complete(&envelope).is_err());
    }
    // A failure reports no verdicts.
    let mut failure = fail(&admission, "assets-loads", "boom");
    failure.checks = vec![reported("positive", CheckVerdict::Fail)];
    rejected(e.complete(&failure), Rejection::Conflict);
    assert_eq!(
        e.asset_records("assets-loads").unwrap(),
        (Vec::new(), Vec::new())
    );
    // The attempt is still running: the true completion is accepted.
    let envelope = loads_envelope(
        &admission,
        "assets-loads",
        vec![reported("balanced", CheckVerdict::Error)],
    );
    e.complete(&envelope).unwrap();
    let (materializations, checks) = e.asset_records("assets-loads").unwrap();
    assert_eq!(materializations.len(), 2);
    assert_eq!(
        checks
            .iter()
            .map(|c| (c.check.as_str(), c.verdict))
            .collect::<Vec<_>>(),
        [
            ("balanced", CheckVerdict::Error),
            ("labelled", CheckVerdict::NotRun),
            ("positive", CheckVerdict::NotRun),
        ]
    );
}

fn rule(path: &str, value: serde_json::Value) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow.yaml:9".into(),
    }
}

fn retention<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    e.set_maintenance(MaintenanceSettings {
        batch: 256,
        ..MaintenanceSettings::default()
    })
    .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    for name in ["r1", "r2"] {
        let run = e.submit(&plan(), &request(name)).unwrap();
        let admission = claim_loads(&mut e, &worker, &run);
        let commit = format!("{name}-loads");
        e.complete(&loads_envelope(&admission, &commit, Vec::new()))
            .unwrap();
        drain(&mut e);
        let report = admit(&mut e, &worker, &id(&run, "report"));
        e.complete(&succeed(&report, &format!("{name}-report")))
            .unwrap();
        drain(&mut e);
        h.controls.advance(SLACK);
    }
    let desired = Desired {
        project: "assets".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "values".into(),
            values: vec![rule("keep-for", json!("1d"))],
        }],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let applied = e.plan_project(&desired).unwrap();
    e.apply_project(&applied.document, Some("ci"), None)
        .unwrap();
    h.controls.advance(2 * DAY);
    let kind = MaintenanceKind::RetentionValues;
    h.controls
        .advance(e.maintenance_settings().interval_ms(kind));
    let mut items = Vec::new();
    while let Some(claim) = e.claim_maintenance(&worker, &[kind], LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        items.extend(step.items);
        if !step.more {
            break;
        }
    }
    items.sort();
    // r1's materializations were superseded by r2's: value rules let them
    // go. r2's are the assets' current values and stay; plain values go.
    assert_eq!(
        items,
        [
            "r1-loads:asset.0",
            "r1-loads:asset.1",
            "r1-report:return",
            "r2-report:return"
        ]
    );
    assert!(
        e.outputs("r2-loads")
            .unwrap()
            .iter()
            .all(|o| o.expired_at_ms.is_none())
    );
    // The materialization history outlives the expired value.
    assert_eq!(e.asset_records("r1-loads").unwrap().0.len(), 2);
}
