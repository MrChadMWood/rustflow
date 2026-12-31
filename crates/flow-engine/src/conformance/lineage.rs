//! The `lineage.emit` maintenance job on every backend: due only while an
//! applied project declares a lineage destination and emission resolves
//! on, claimed only by a worker whose roles hold the `lineage` family and
//! whose declared destinations list it, with the applied settings in the
//! claim; the external step is reported under its fence. While run events
//! are emitted, run retention keeps a finished run whose terminal event is
//! not acknowledged.

use super::*;
use crate::lineage::{DEFAULT_LINEAGE_INTERVAL_MS, LineageDestination, LineageEmit};
use crate::project::{Desired, DesiredResource, Value as Setting};
use crate::retention::{Decision, Reason};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "lineage_emit_is_due_only_with_a_destination_and_claimed_by_a_lineage_worker_that_may_write_it",
            due_and_claim,
        ),
        (
            "run_retention_keeps_a_run_whose_lineage_is_not_emitted_while_run_events_are_emitted",
            retention_guard,
        ),
    ]
}

const LINEAGE: &[MaintenanceKind] = &[MaintenanceKind::LineageEmit];

fn value(path: &str, value: Json, origin: &str) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: origin.into(),
        source: if origin == "default" {
            "builtin".into()
        } else {
            "rflow_project.yml:3".into()
        },
    }
}

/// Apply the `generation` resource and, when given, a run retention policy.
pub(super) fn apply<S: Store>(e: &mut Engine<S>, generation: Vec<Setting>, runs: Vec<Setting>) {
    let mut resources = vec![DesiredResource {
        kind: ResourceKind::Generation,
        name: crate::project::SINGLETON.into(),
        values: generation,
    }];
    if !runs.is_empty() {
        resources.push(DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: crate::retention::RUN_RETENTION.into(),
            values: runs,
        });
    }
    let desired = Desired {
        project: "sales".into(),
        target: "dev".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources,
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
}

fn without_destination() -> Vec<Setting> {
    vec![
        value("failure-text.export", json!("class"), "default"),
        value("lineage.emit", json!(false), "derived"),
        value(
            "lineage.events",
            json!(["run", "job", "dataset"]),
            "default",
        ),
    ]
}

pub(super) fn with_destination(events: Json) -> Vec<Setting> {
    vec![
        value("destinations.catalog.directory", json!("/srv/c"), "derived"),
        value("destinations.catalog.kind", json!("catalog"), "explicit"),
        value("destinations.catalog.location", json!("c"), "explicit"),
        value(
            "destinations.ol.directory",
            json!("/srv/lineage"),
            "derived",
        ),
        value("destinations.ol.kind", json!("lineage"), "explicit"),
        value("destinations.ol.location", json!("lineage"), "explicit"),
        value("failure-text.export", json!("message"), "explicit"),
        value("lineage.emit", json!(true), "derived"),
        value("lineage.events", events, "explicit"),
    ]
}

fn lineage_job<S: Store>(e: &mut Engine<S>) -> (MaintenanceStatus, MaintenanceJobRow) {
    let status = e.maintenance().unwrap();
    let job = status
        .jobs
        .iter()
        .find(|job| job.kind == MaintenanceKind::LineageEmit)
        .expect("a lineage.emit job")
        .clone();
    (status, job)
}

fn due_and_claim<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let register = |e: &mut E<B>, name: &str, document: Json| {
        e.register_worker_with(name, "h", &document.to_string())
            .unwrap()
    };
    let default = register(&mut e, "default", json!({}));
    let tasks = register(&mut e, "tasks", json!({"roles": ["tasks"]}));
    let catalog = register(&mut e, "catalog", json!({"roles": ["catalog"]}));
    let lineage = register(&mut e, "lineage", json!({"roles": ["lineage"]}));
    let writer = register(
        &mut e,
        "writer",
        json!({"roles": ["maintenance:lineage.emit"], "destinations": ["ol"]}),
    );
    let elsewhere = register(
        &mut e,
        "elsewhere",
        json!({"roles": ["all"], "destinations": ["catalog"]}),
    );
    let everyone = [&default, &tasks, &catalog, &lineage, &writer, &elsewhere];

    // No project, then a project without a lineage destination: never due,
    // nobody claims it.
    for generation in [None, Some(without_destination())] {
        if let Some(generation) = generation {
            apply(&mut e, generation, Vec::new());
        }
        let (status, job) = lineage_job(&mut e);
        assert_eq!(status.lineage, None);
        assert!(job.due_at_ms <= status.now_ms, "seeded due");
        assert!(!status.due(&job) && !status.claimable(&job));
        for worker in everyone {
            assert_eq!(e.claim_maintenance(worker, LINEAGE, LEASE).unwrap(), None);
            assert_eq!(
                e.claim_maintenance(worker, MaintenanceKind::ALL, LEASE)
                    .unwrap()
                    .map(|claim| claim.fence.kind)
                    .filter(|kind| *kind == MaintenanceKind::LineageEmit),
                None
            );
        }
        assert_eq!(job.epoch, 0);
    }

    // A lineage destination: due, with the applied settings in family
    // order.
    apply(&mut e, with_destination(json!(["job", "run"])), Vec::new());
    let expected = LineageEmit {
        destinations: vec![LineageDestination {
            name: "ol".into(),
            location: crate::destination::Location::Directory("/srv/lineage".into()),
        }],
        events: vec!["run".into(), "job".into()],
        failure_messages: true,
        include_evaluations: false,
        source: false,
        generation: 2,
    };
    let (status, job) = lineage_job(&mut e);
    assert_eq!(status.lineage.as_ref(), Some(&expected));
    assert!(status.claimable(&job));
    assert_eq!(
        expected.options(),
        ["--events", "run,job", "--failure-messages"]
    );
    // A tasks-only or catalog-only worker never claims it, nor one whose
    // declared destinations do not list it.
    for worker in [&tasks, &catalog, &elsewhere] {
        assert_eq!(e.claim_maintenance(worker, LINEAGE, LEASE).unwrap(), None);
    }
    let claim = e
        .claim_maintenance(&lineage, LINEAGE, LEASE)
        .unwrap()
        .expect("a lineage worker claims the due job");
    assert_eq!(claim.fence.kind, MaintenanceKind::LineageEmit);
    assert_eq!(claim.lineage.as_ref(), Some(&expected));
    assert_eq!(claim.catalog, None);
    for worker in [&default, &writer] {
        assert_eq!(e.claim_maintenance(worker, LINEAGE, LEASE).unwrap(), None);
    }
    assert!(matches!(
        e.complete_maintenance(&claim.fence),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let batch = format!("sha256:{}", "a".repeat(64));
    let step = e
        .complete_external_maintenance(&claim.fence, Ok(vec![batch.clone()]))
        .unwrap();
    assert_eq!(step.items, [batch]);
    let (status, job) = lineage_job(&mut e);
    assert!(status.claimable(&job), "the probe gates the next step");
    assert_eq!((job.last_items, job.total_items), (1, 1));

    // A lost lease passes on and the late report is refused.
    let lost = e
        .claim_maintenance(&writer, LINEAGE, LEASE)
        .unwrap()
        .expect("a worker that declares the destination claims it");
    h.controls.advance(i64::from(LEASE) + 1);
    let next = e
        .claim_maintenance(&default, LINEAGE, LEASE)
        .unwrap()
        .expect("an expired lease is claimed again");
    assert_eq!(next.fence.epoch, lost.fence.epoch + 1);
    assert!(matches!(
        e.complete_external_maintenance(&lost.fence, Ok(Vec::new())),
        Err(Error::Rejected(Rejection::Stale))
    ));
    // A failure is recorded and retried after the interval.
    e.complete_external_maintenance(&next.fence, Err("LINEAGE_DESTINATION_FAILED".into()))
        .unwrap();
    let (_, failed) = lineage_job(&mut e);
    assert_eq!(
        failed.last_error.as_deref(),
        Some("LINEAGE_DESTINATION_FAILED")
    );
    assert_eq!(e.claim_maintenance(&writer, LINEAGE, LEASE).unwrap(), None);
    h.controls.advance(DEFAULT_LINEAGE_INTERVAL_MS + 1);
    let retried = e
        .claim_maintenance(&writer, LINEAGE, LEASE)
        .unwrap()
        .expect("due after the interval");
    e.complete_external_maintenance(&retried.fence, Ok(Vec::new()))
        .unwrap();
    assert_eq!(lineage_job(&mut e).1.last_error, None);

    // Emission switched off with the destination still declared, then the
    // destination removed: not due, whatever the time.
    let mut off = with_destination(json!(["run"]));
    off.retain(|v| v.path != "lineage.emit");
    off.push(value("lineage.emit", json!(false), "explicit"));
    for generation in [off, without_destination()] {
        apply(&mut e, generation, Vec::new());
        h.controls.advance(DEFAULT_LINEAGE_INTERVAL_MS + 1);
        let (status, job) = lineage_job(&mut e);
        assert_eq!(status.lineage, None);
        assert!(!status.claimable(&job));
        for worker in everyone {
            assert_eq!(e.claim_maintenance(worker, LINEAGE, LEASE).unwrap(), None);
        }
    }
}

fn retention_guard<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e.submit(&plan_of(vec![task("a")]), &request("r1")).unwrap();
    drain(&mut e);
    let claimed = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    e.complete(&succeed(&claimed, "r1-a")).unwrap();
    drain(&mut e);
    let _ = run;
    let keep_none = || {
        vec![Setting {
            path: "keep-last".into(),
            value: json!(0),
            origin: "explicit".into(),
            source: "rflow.yaml:7".into(),
        }]
    };
    let reasons = |e: &mut E<B>| {
        let mut report = e.explain_retention(Some("r1"), None, 1).unwrap().unwrap();
        let run = report.runs.remove(0);
        match run.decision {
            Decision::Kept(reasons) => reasons,
            Decision::Due(_) => Vec::new(),
        }
    };
    // No lineage destination: nothing keeps the finished run.
    apply(&mut e, without_destination(), keep_none());
    assert!(!e.run_policy().unwrap().lineage_emit);
    assert_eq!(reasons(&mut e), Vec::<Reason>::new());
    // Run events emitted to a destination: kept until its terminal event
    // is acknowledged, which nothing has done here.
    apply(
        &mut e,
        with_destination(json!(["run", "job", "dataset"])),
        keep_none(),
    );
    assert!(e.run_policy().unwrap().lineage_emit);
    assert_eq!(reasons(&mut e), vec![Reason::UnemittedLineage]);
    // Without run events, the emitter never records a run: no guard.
    apply(
        &mut e,
        with_destination(json!(["job", "dataset"])),
        keep_none(),
    );
    assert!(!e.run_policy().unwrap().lineage_emit);
    assert_eq!(reasons(&mut e), Vec::<Reason>::new());
}
