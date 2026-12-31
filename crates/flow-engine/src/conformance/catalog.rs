//! The `catalog.export` maintenance job on every backend: due only while an
//! applied project declares a catalog destination, claimed only by a worker
//! whose roles hold the `catalog` family and whose declared destinations
//! list it, with the applied settings in the claim; the external step is
//! reported under its fence, and a stale fence is refused.

use super::*;
use crate::catalog::{CatalogDestination, CatalogExport, DEFAULT_CATALOG_INTERVAL_MS};
use crate::project::{Desired, DesiredResource, Value as Setting};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![(
        "catalog_export_is_due_only_with_a_destination_and_claimed_by_a_catalog_worker_that_may_write_it",
        due_and_claim,
    )]
}

const CATALOG: &[MaintenanceKind] = &[MaintenanceKind::CatalogExport];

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

/// Apply the `generation` resource (with `destinations`) and the catalog
/// retention resource.
fn apply<S: Store>(e: &mut Engine<S>, generation: Vec<Setting>, keep: Option<u32>) {
    let mut resources = vec![DesiredResource {
        kind: ResourceKind::Generation,
        name: crate::project::SINGLETON.into(),
        values: generation,
    }];
    if let Some(keep) = keep {
        resources.push(DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: crate::catalog::CATALOG_RETENTION.into(),
            values: vec![value("keep-generations", json!(keep), "explicit")],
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
        value("catalog.export", json!(false), "derived"),
        value("catalog.window.days", json!(30), "default"),
        value("catalog.window.runs-per-flow", json!(200), "default"),
        value("failure-text.export", json!("class"), "default"),
    ]
}

fn with_destination() -> Vec<Setting> {
    vec![
        value("catalog.export", json!(true), "derived"),
        value("catalog.window.days", json!(7), "explicit"),
        value("catalog.window.runs-per-flow", json!(20), "explicit"),
        value("destinations.history.kind", json!("history"), "explicit"),
        value(
            "destinations.history.location",
            json!("s3://b/h"),
            "explicit",
        ),
        value(
            "destinations.site.directory",
            json!("/srv/catalog"),
            "derived",
        ),
        value("destinations.site.kind", json!("catalog"), "explicit"),
        value("destinations.site.location", json!("catalog"), "explicit"),
        value("failure-text.export", json!("message"), "explicit"),
    ]
}

fn catalog_job<S: Store>(e: &mut Engine<S>) -> (MaintenanceStatus, MaintenanceJobRow) {
    let status = e.maintenance().unwrap();
    let job = status
        .jobs
        .iter()
        .find(|job| job.kind == MaintenanceKind::CatalogExport)
        .expect("a catalog.export job")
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
    let retention = register(&mut e, "retention", json!({"roles": ["retention"]}));
    let catalog = register(&mut e, "catalog", json!({"roles": ["catalog"]}));
    let writer = register(
        &mut e,
        "writer",
        json!({"roles": ["maintenance"], "destinations": ["site"]}),
    );
    let elsewhere = register(
        &mut e,
        "elsewhere",
        json!({"roles": ["all"], "destinations": ["history"]}),
    );
    let everyone = [&default, &tasks, &retention, &catalog, &writer, &elsewhere];

    // PC08-5: no project, then a project without a catalog destination:
    // the job is never due and nobody claims it.
    for generation in [None, Some(without_destination())] {
        if let Some(generation) = generation {
            apply(&mut e, generation, Some(2));
        }
        let (status, job) = catalog_job(&mut e);
        assert_eq!(status.catalog, None);
        assert!(job.due_at_ms <= status.now_ms, "seeded due");
        assert!(!status.due(&job) && !status.claimable(&job));
        for worker in everyone {
            assert_eq!(e.claim_maintenance(worker, CATALOG, LEASE).unwrap(), None);
            assert_eq!(
                e.claim_maintenance(worker, MaintenanceKind::ALL, LEASE)
                    .unwrap()
                    .map(|claim| claim.fence.kind)
                    .filter(|kind| *kind == MaintenanceKind::CatalogExport),
                None
            );
        }
        assert_eq!(job.epoch, 0);
    }

    // A catalog destination: due, with the applied settings.
    apply(&mut e, with_destination(), Some(2));
    let expected = CatalogExport {
        destinations: vec![CatalogDestination {
            name: "site".into(),
            directory: "/srv/catalog".into(),
        }],
        runs_per_flow: 20,
        days: 7,
        failure_messages: true,
        keep_generations: Some(2),
        source: false,
        generation: 2,
    };
    let (status, job) = catalog_job(&mut e);
    assert_eq!(status.catalog.as_ref(), Some(&expected));
    assert!(status.claimable(&job));
    assert_eq!(
        expected.options(),
        [
            "--runs-per-flow",
            "20",
            "--days",
            "7",
            "--failure-messages",
            "--keep-generations",
            "2"
        ]
    );
    // PC08-6: a tasks-only or retention-only worker never claims it, nor a
    // worker whose declared destinations do not list it.
    for worker in [&tasks, &retention, &elsewhere] {
        assert_eq!(e.claim_maintenance(worker, CATALOG, LEASE).unwrap(), None);
    }
    let claim = e
        .claim_maintenance(&catalog, CATALOG, LEASE)
        .unwrap()
        .expect("a catalog worker claims the due job");
    assert_eq!(claim.fence.kind, MaintenanceKind::CatalogExport);
    assert_eq!(claim.catalog.as_ref(), Some(&expected));
    // Leased: nobody else claims it, and it has no engine step.
    for worker in [&default, &writer] {
        assert_eq!(e.claim_maintenance(worker, CATALOG, LEASE).unwrap(), None);
    }
    assert!(matches!(
        e.complete_maintenance(&claim.fence),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let step = e
        .complete_external_maintenance(&claim.fence, Ok(vec!["native-0123".into()]))
        .unwrap();
    assert_eq!(step.items, ["native-0123"]);
    assert!(!step.more);
    // Due again at once: the worker's read-only probe gates the next step.
    let (status, job) = catalog_job(&mut e);
    // (A store clock may have moved on since the step.)
    assert!(step.due_at_ms <= status.now_ms);
    assert!(status.claimable(&job));
    assert_eq!(
        (job.cursor.as_deref(), job.last_items, job.total_items),
        (Some("native-0123"), 1, 1)
    );

    // A worker that declares the destination claims it; a lost lease
    // passes to the next claim and the late report is refused.
    let lost = e
        .claim_maintenance(&writer, CATALOG, LEASE)
        .unwrap()
        .expect("due after the interval");
    h.controls.advance(i64::from(LEASE) + 1);
    let next = e
        .claim_maintenance(&default, CATALOG, LEASE)
        .unwrap()
        .expect("an expired lease is claimed again");
    assert_eq!(next.fence.epoch, lost.fence.epoch + 1);
    assert!(matches!(
        e.complete_external_maintenance(&lost.fence, Ok(Vec::new())),
        Err(Error::Rejected(Rejection::Stale))
    ));
    // An unchanged export produces nothing; a failure is recorded.
    let unchanged = e
        .complete_external_maintenance(&next.fence, Ok(Vec::new()))
        .unwrap();
    assert!(unchanged.items.is_empty());
    let (_, after) = catalog_job(&mut e);
    assert_eq!(
        (after.cursor.as_deref(), after.last_items, after.total_items),
        (Some("native-0123"), 0, 1)
    );
    let failing = e
        .claim_maintenance(&catalog, CATALOG, LEASE)
        .unwrap()
        .unwrap();
    e.complete_external_maintenance(&failing.fence, Err("CATALOG_DESTINATION_FAILED".into()))
        .unwrap();
    let (_, failed) = catalog_job(&mut e);
    assert_eq!(
        failed.last_error.as_deref(),
        Some("CATALOG_DESTINATION_FAILED")
    );
    assert_eq!(failed.last_success_at_ms, after.last_success_at_ms);
    // A failed step is retried after the interval.
    assert_eq!(e.claim_maintenance(&writer, CATALOG, LEASE).unwrap(), None);
    h.controls.advance(DEFAULT_CATALOG_INTERVAL_MS + 1);
    let retried = e
        .claim_maintenance(&writer, CATALOG, LEASE)
        .unwrap()
        .expect("due after the interval");
    e.complete_external_maintenance(&retried.fence, Ok(Vec::new()))
        .unwrap();
    assert_eq!(catalog_job(&mut e).1.last_error, None);

    // The destination removed: not due, whatever the time.
    apply(&mut e, without_destination(), None);
    h.controls.advance(DEFAULT_CATALOG_INTERVAL_MS + 1);
    let (status, job) = catalog_job(&mut e);
    assert_eq!(status.catalog, None);
    assert!(!status.claimable(&job));
    for worker in everyone {
        assert_eq!(e.claim_maintenance(worker, CATALOG, LEASE).unwrap(), None);
    }
}
