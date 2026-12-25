//! The `history.export` maintenance job on every backend: due only while an
//! applied project declares a history destination and export resolves on,
//! claimed only by a worker whose roles hold the `history` family and whose
//! declared destinations list it, with the destination in the claim; the
//! external step is reported under its fence. While history is exported,
//! run retention keeps a finished run until an acknowledged batch holds its
//! manifest. The reservations themselves are reader cases
//! ([`super::reader`]).

use super::lineage::apply;
use super::*;
use crate::history::{DEFAULT_HISTORY_INTERVAL_MS, HistoryExport};
use crate::project::Value as Setting;
use crate::retention::{Decision, Reason};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "history_export_is_due_only_with_a_destination_and_claimed_by_a_history_worker_that_may_write_it",
            due_and_claim,
        ),
        (
            "run_retention_keeps_a_run_whose_history_is_not_archived_while_history_is_exported",
            retention_guard,
        ),
    ]
}

const HISTORY: &[MaintenanceKind] = &[MaintenanceKind::HistoryExport];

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

pub(super) fn without_destination() -> Vec<Setting> {
    vec![value("history.export", json!(false), "derived")]
}

/// A history destination `archive` beside a lineage one; export on.
pub(super) fn with_destination() -> Vec<Setting> {
    vec![
        value(
            "destinations.archive.directory",
            json!("/srv/history"),
            "derived",
        ),
        value("destinations.archive.kind", json!("history"), "explicit"),
        value(
            "destinations.archive.location",
            json!("history"),
            "explicit",
        ),
        value(
            "destinations.ol.directory",
            json!("/srv/lineage"),
            "derived",
        ),
        value("destinations.ol.kind", json!("lineage"), "explicit"),
        value("destinations.ol.location", json!("lineage"), "explicit"),
        value("history.export", json!(true), "derived"),
        value("lineage.emit", json!(false), "explicit"),
    ]
}

/// A run retention policy that would remove every finished run.
pub(super) fn keep_none() -> Vec<Setting> {
    vec![value("keep-last", json!(0), "explicit")]
}

fn history_job<S: Store>(e: &mut Engine<S>) -> (MaintenanceStatus, MaintenanceJobRow) {
    let status = e.maintenance().unwrap();
    let job = status
        .jobs
        .iter()
        .find(|job| job.kind == MaintenanceKind::HistoryExport)
        .expect("a history.export job")
        .clone();
    (status, job)
}

fn due_and_claim<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    assert!(MaintenanceKind::HistoryExport.implemented());
    assert!(MaintenanceKind::HistoryExport.external());
    assert!(!MaintenanceKind::HistoryExport.deletes());
    let register = |e: &mut E<B>, name: &str, document: Json| {
        e.register_worker_with(name, "h", &document.to_string())
            .unwrap()
    };
    let default = register(&mut e, "default", json!({}));
    let tasks = register(&mut e, "tasks", json!({"roles": ["tasks"]}));
    let lineage = register(&mut e, "lineage", json!({"roles": ["lineage"]}));
    let history = register(&mut e, "history", json!({"roles": ["history"]}));
    let writer = register(
        &mut e,
        "writer",
        json!({"roles": ["maintenance:history.export"], "destinations": ["archive"]}),
    );
    let elsewhere = register(
        &mut e,
        "elsewhere",
        json!({"roles": ["all"], "destinations": ["ol"]}),
    );
    let everyone = [&default, &tasks, &lineage, &history, &writer, &elsewhere];

    // No project, then a project without a history destination: never due,
    // nobody claims it.
    for generation in [None, Some(without_destination())] {
        if let Some(generation) = generation {
            apply(&mut e, generation, Vec::new());
        }
        let (status, job) = history_job(&mut e);
        assert_eq!(status.history, None);
        assert!(!status.due(&job) && !status.claimable(&job));
        for worker in everyone {
            assert_eq!(e.claim_maintenance(worker, HISTORY, LEASE).unwrap(), None);
            assert_eq!(
                e.claim_maintenance(worker, MaintenanceKind::ALL, LEASE)
                    .unwrap()
                    .map(|claim| claim.fence.kind)
                    .filter(|kind| *kind == MaintenanceKind::HistoryExport),
                None
            );
        }
        assert_eq!(job.epoch, 0);
    }

    // A history destination: due, with the destination in the claim.
    apply(&mut e, with_destination(), Vec::new());
    let expected = HistoryExport {
        destination: "archive".into(),
        directory: "/srv/history".into(),
        generation: 2,
    };
    let (status, job) = history_job(&mut e);
    assert_eq!(status.history.as_ref(), Some(&expected));
    assert!(status.claimable(&job));
    // A tasks-only or lineage-only worker never claims it, nor one whose
    // declared destinations do not list it.
    for worker in [&tasks, &lineage, &elsewhere] {
        assert_eq!(e.claim_maintenance(worker, HISTORY, LEASE).unwrap(), None);
    }
    let claim = e
        .claim_maintenance(&history, HISTORY, LEASE)
        .unwrap()
        .expect("a history worker claims the due job");
    assert_eq!(claim.fence.kind, MaintenanceKind::HistoryExport);
    assert_eq!(claim.history.as_ref(), Some(&expected));
    assert_eq!(
        (claim.lineage.as_ref(), claim.catalog.as_ref()),
        (None, None)
    );
    for worker in [&default, &writer] {
        assert_eq!(e.claim_maintenance(worker, HISTORY, LEASE).unwrap(), None);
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
    let (status, job) = history_job(&mut e);
    assert!(status.claimable(&job), "the probe gates the next step");

    // A lost lease passes on and the late report is refused.
    let lost = e
        .claim_maintenance(&writer, HISTORY, LEASE)
        .unwrap()
        .expect("a worker that declares the destination claims it");
    h.controls.advance(i64::from(LEASE) + 1);
    let next = e
        .claim_maintenance(&default, HISTORY, LEASE)
        .unwrap()
        .expect("an expired lease is claimed again");
    assert_eq!(next.fence.epoch, lost.fence.epoch + 1);
    assert!(matches!(
        e.complete_external_maintenance(&lost.fence, Ok(Vec::new())),
        Err(Error::Rejected(Rejection::Stale))
    ));
    // A failure is recorded and retried after the interval.
    e.complete_external_maintenance(&next.fence, Err("HISTORY_ARCHIVE_FAILED".into()))
        .unwrap();
    let (_, failed) = history_job(&mut e);
    assert_eq!(failed.last_error.as_deref(), Some("HISTORY_ARCHIVE_FAILED"));
    assert_eq!(e.claim_maintenance(&writer, HISTORY, LEASE).unwrap(), None);
    h.controls.advance(DEFAULT_HISTORY_INTERVAL_MS + 1);
    let retried = e
        .claim_maintenance(&writer, HISTORY, LEASE)
        .unwrap()
        .expect("due after the interval");
    e.complete_external_maintenance(&retried.fence, Ok(Vec::new()))
        .unwrap();
    assert_eq!(history_job(&mut e).1.last_error, None);

    // Export switched off with the destination still declared, then the
    // destination removed: not due, whatever the time.
    let mut off = with_destination();
    off.retain(|v| v.path != "history.export");
    off.push(value("history.export", json!(false), "explicit"));
    for generation in [off, without_destination()] {
        apply(&mut e, generation, Vec::new());
        h.controls.advance(DEFAULT_HISTORY_INTERVAL_MS + 1);
        let (status, job) = history_job(&mut e);
        assert_eq!(status.history, None);
        assert!(!status.claimable(&job));
        for worker in everyone {
            assert_eq!(e.claim_maintenance(worker, HISTORY, LEASE).unwrap(), None);
        }
    }
}

fn retention_guard<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    e.submit(&plan_of(vec![task("a")]), &request("r1")).unwrap();
    drain(&mut e);
    let claimed = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    e.complete(&succeed(&claimed, "r1-a")).unwrap();
    drain(&mut e);
    let reasons = |e: &mut E<B>| {
        let mut report = e.explain_retention(Some("r1"), None, 1).unwrap().unwrap();
        match report.runs.remove(0).decision {
            Decision::Kept(reasons) => reasons,
            Decision::Due(_) => Vec::new(),
        }
    };
    // History export off: nothing keeps the finished run, and it would be
    // removed with no archive batch.
    apply(&mut e, without_destination(), keep_none());
    assert!(!e.run_policy().unwrap().history_export);
    assert_eq!(reasons(&mut e), Vec::<Reason>::new());
    // A history destination: kept until an acknowledged batch holds its
    // manifest, which no exporter has written here.
    apply(&mut e, with_destination(), keep_none());
    assert!(e.run_policy().unwrap().history_export);
    assert_eq!(reasons(&mut e), vec![Reason::UnexportedHistory]);
    // Not removed by a retention pass either.
    h.controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::RetentionRuns),
    );
    let reaper = e.register_worker("retainer", "host").unwrap();
    while let Some(claim) = e
        .claim_maintenance(&reaper, &[MaintenanceKind::RetentionRuns], LEASE)
        .unwrap()
    {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        assert!(step.items.is_empty(), "removed {:?}", step.items);
        if !step.more {
            break;
        }
    }
    assert_eq!(e.tombstone("r1").unwrap(), None);
    // Switched off again: the run goes, its tombstone naming no batch.
    apply(&mut e, without_destination(), keep_none());
    assert_eq!(reasons(&mut e), Vec::<Reason>::new());
}
