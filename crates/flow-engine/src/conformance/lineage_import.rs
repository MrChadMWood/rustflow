//! The `lineage.import` maintenance job and its store (CAP-05) on every
//! backend: due only while an applied project declares `lineage.imports`,
//! claimed only by a worker whose roles hold the `lineage` family, with the
//! applied imports in the claim. On the SQL backends ([`reader_case`]) an
//! acknowledgement records raw occurrences and the object's progress once,
//! against the progress it read, and each is projected once; a duplicate
//! record is a second occurrence. Nothing imported is task state.

use super::*;
use crate::destination::Location;
use crate::lineage_import::{ImportSource, LineageImports};
use crate::project::Value as Setting;
use flow_store_api::lineage_import::{self as stored, Acknowledgement, NewOccurrence};
use flow_store_api::read::{self, Sessions};
use serde_json::json;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![(
        "lineage_import_is_due_only_with_an_applied_import_and_claimed_by_a_lineage_worker",
        due_and_claim,
    )]
}

const IMPORT: &[MaintenanceKind] = &[MaintenanceKind::LineageImport];

fn setting(path: &str, value: serde_json::Value) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

fn with_imports() -> Vec<Setting> {
    vec![
        setting("imports.vendor.location", json!("inbox")),
        setting("imports.vendor.directory", json!("/srv/inbox")),
        setting("imports.archive.location", json!("s3://ol-archive/events")),
        setting(
            "imports.archive.s3",
            json!({"bucket": "ol-archive", "prefix": "events",
                   "endpoint": "http://127.0.0.1:9000", "region": null,
                   "credentials": {"env": ["ID_VAR", "SECRET_VAR"]}}),
        ),
    ]
}

fn import_job<S: Store>(e: &mut Engine<S>) -> (MaintenanceStatus, MaintenanceJobRow) {
    let status = e.maintenance().unwrap();
    let job = status
        .jobs
        .iter()
        .find(|job| job.kind == MaintenanceKind::LineageImport)
        .expect("a lineage.import job")
        .clone();
    (status, job)
}

fn due_and_claim<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let register = |e: &mut E<B>, name: &str, document: serde_json::Value| {
        e.register_worker_with(name, "h", &document.to_string())
            .unwrap()
    };
    let default = register(&mut e, "default", json!({}));
    let tasks = register(&mut e, "tasks", json!({"roles": ["tasks"]}));
    let lineage = register(&mut e, "lineage", json!({"roles": ["lineage"]}));
    let named = register(
        &mut e,
        "named",
        json!({"roles": ["maintenance:lineage.import"]}),
    );

    // No import applied: never due, nobody claims it.
    let (status, job) = import_job(&mut e);
    assert_eq!(status.imports, None);
    assert!(!status.claimable(&job));
    for worker in [&default, &tasks, &lineage, &named] {
        assert_eq!(e.claim_maintenance(worker, IMPORT, LEASE).unwrap(), None);
    }

    super::lineage::apply(&mut e, with_imports(), Vec::new());
    let expected = LineageImports {
        imports: vec![
            ImportSource {
                name: "archive".into(),
                location: Location::S3(crate::destination::S3Location {
                    bucket: "ol-archive".into(),
                    prefix: "events".into(),
                    endpoint: "http://127.0.0.1:9000".into(),
                    region: None,
                    credentials: crate::destination::S3Credentials::Env {
                        access_key_id: "ID_VAR".into(),
                        secret_access_key: "SECRET_VAR".into(),
                    },
                }),
            },
            ImportSource {
                name: "vendor".into(),
                location: Location::Directory("/srv/inbox".into()),
            },
        ],
        generation: 1,
    };
    let (status, job) = import_job(&mut e);
    assert_eq!(status.imports.as_ref(), Some(&expected));
    assert!(status.claimable(&job));
    assert_eq!(e.claim_maintenance(&tasks, IMPORT, LEASE).unwrap(), None);
    let claim = e
        .claim_maintenance(&lineage, IMPORT, LEASE)
        .unwrap()
        .expect("a lineage worker claims the due job");
    assert_eq!(claim.fence.kind, MaintenanceKind::LineageImport);
    assert_eq!(claim.imports.as_ref(), Some(&expected));
    assert_eq!(
        (claim.lineage.as_ref(), claim.history.as_ref()),
        (None, None)
    );
    let step = e
        .complete_external_maintenance(&claim.fence, Ok(vec!["vendor:a.ndjson".into()]))
        .unwrap();
    assert_eq!(step.items, ["vendor:a.ndjson"]);
    let (_, job) = import_job(&mut e);
    assert_eq!((job.last_items, job.total_items), (1, 1));
    // Nothing imported is task state.
    assert!(e.runs(None, 10).unwrap().is_empty());

    // The imports removed: not due.
    super::lineage::apply(&mut e, Vec::new(), Vec::new());
    h.controls
        .advance(crate::lineage::DEFAULT_LINEAGE_INTERVAL_MS + 1);
    let (status, job) = import_job(&mut e);
    assert_eq!(status.imports, None);
    assert!(!status.claimable(&job));
    assert_eq!(e.claim_maintenance(&named, IMPORT, LEASE).unwrap(), None);
}

fn record(position: u64, raw: &str, kind: &'static str) -> NewOccurrence {
    NewOccurrence {
        position,
        length: raw.len() as u64,
        sha256: blob_digest(raw.as_bytes()),
        raw: Some(raw.as_bytes().to_vec()),
        kind,
        error: (kind == "invalid").then(|| "LINEAGE_IMPORT_INVALID_EVENT".to_owned()),
        event_type: (kind == "run").then(|| "COMPLETE".to_owned()),
        event_time: None,
        producer: None,
        run_id: None,
    }
}

/// The store of `lineage.import` on a SQL backend.
pub(super) fn reader_case<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    let mut store = h.connect();
    let line = r#"{"eventType":"COMPLETE"}"#;
    let bytes = format!("{line}\n{line}\n{{\"partial\n");
    let records = [
        record(0, line, "run"),
        record(line.len() as u64 + 1, line, "run"),
        record(2 * (line.len() as u64 + 1), "{\"partial", "invalid"),
    ];
    let through = 2 * (line.len() + 1) + "{\"partial".len() + 1;
    let prefix = blob_digest(&bytes.as_bytes()[..through]);
    let ack = |store: &mut B::Store, expect, location, records: &[NewOccurrence]| {
        let ack = Acknowledgement {
            import: "vendor",
            object: "a.ndjson",
            location,
            expect,
            consumed: through as u64,
            prefix_sha256: &prefix,
            records,
        };
        read::session(store, Intent::Write, |s| stored::acknowledge(s, &ack))
    };
    assert_eq!(
        (ack(&mut store, None, "/srv/inbox", &records)).ok(),
        Some(true)
    );
    // Another importer read the same bytes: its acknowledgement writes
    // nothing.
    assert_eq!(
        (ack(&mut store, None, "/srv/inbox", &records)).ok(),
        Some(false)
    );
    // An import reads one location.
    let relocated = Acknowledgement {
        import: "vendor",
        object: "b.ndjson",
        location: "/srv/elsewhere",
        expect: None,
        consumed: 0,
        prefix_sha256: &blob_digest(b""),
        records: &[],
    };
    assert!(matches!(
        read::session(&mut store, Intent::Write, |s| stored::acknowledge(
            s, &relocated
        )),
        Err(StoreError::Conflict(_))
    ));

    let read_all = |store: &mut B::Store| {
        read::session(store, Intent::Read, |s| {
            stored::occurrences(s, "vendor", None, 10, true)
        })
        .unwrap()
    };
    let found = read_all(&mut store);
    assert_eq!(found.len(), 3, "a duplicate record is its own occurrence");
    assert_eq!(
        found.iter().map(|o| o.id()).collect::<Vec<_>>(),
        [
            "vendor/a.ndjson@0".to_owned(),
            format!("vendor/a.ndjson@{}", line.len() + 1),
            format!("vendor/a.ndjson@{}", 2 * (line.len() + 1)),
        ]
    );
    assert_eq!(found[0].sha256, found[1].sha256);
    assert_eq!(found[0].raw.as_deref(), Some(line.as_bytes()));
    assert!(found.iter().all(|o| o.state == "raw"));
    assert_eq!(
        found.iter().map(|o| o.ordinal).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let progress =
        read::session(&mut store, Intent::Read, |s| stored::progress(s, "vendor")).unwrap();
    assert_eq!(
        (progress.len(), progress[0].consumed, progress[0].records),
        (1, through as u64, 3)
    );
    assert_eq!(progress[0].prefix_sha256, prefix);

    // Raw first, then projected once each.
    let pending = read::session(&mut store, Intent::Read, |s| {
        stored::pending_projection(s, 10)
    })
    .unwrap();
    assert_eq!(pending.len(), 3);
    for occurrence in &pending {
        let projection = (occurrence.kind != "invalid").then_some("{}");
        assert_eq!(
            (read::session(&mut store, Intent::Write, |s| stored::record_projection(
                s,
                occurrence.ordinal,
                projection
            )))
            .ok(),
            Some(true)
        );
        assert_eq!(
            (read::session(&mut store, Intent::Write, |s| stored::record_projection(
                s,
                occurrence.ordinal,
                projection
            )))
            .ok(),
            Some(false)
        );
    }
    let counts = read::session(&mut store, Intent::Read, stored::imports).unwrap();
    assert_eq!(
        counts,
        [stored::ImportCounts {
            import: "vendor".into(),
            location: "/srv/inbox".into(),
            objects: 1,
            consumed: through as i64,
            occurrences: 3,
            invalid: 1,
            raw: 0,
        }]
    );
    let page = read::session(&mut store, Intent::Read, |s| {
        stored::occurrences(s, "vendor", Some(1), 1, false)
    })
    .unwrap();
    assert_eq!(
        (page.len(), page[0].ordinal, page[0].raw.as_ref()),
        (1, 2, None)
    );

    // The next records continue from the progress read.
    let next = format!("{bytes}{line}\n");
    let later = [record(through as u64, line, "run")];
    let advanced = blob_digest(next.as_bytes());
    let continued = Acknowledgement {
        import: "vendor",
        object: "a.ndjson",
        location: "/srv/inbox",
        expect: Some((through as u64, &prefix)),
        consumed: next.len() as u64,
        prefix_sha256: &advanced,
        records: &later,
    };
    assert_eq!(
        (read::session(&mut store, Intent::Write, |s| stored::acknowledge(
            s, &continued
        )))
        .ok(),
        Some(true)
    );
    assert_eq!(read_all(&mut store).last().map(|o| o.ordinal), Some(4));
    assert_eq!(
        (read::session(&mut store, Intent::Read, stored::raw_count)).ok(),
        Some(1)
    );
    // Nothing imported is task state.
    let mut e = h.engine();
    assert!(e.runs(None, 10).unwrap().is_empty());
}
