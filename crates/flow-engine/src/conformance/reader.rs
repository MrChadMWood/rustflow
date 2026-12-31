//! Conformance of the shared v2 reader (`flow_store_api::read`): the same
//! engine run, read back through each backend's [`Sessions`], must give the
//! same snapshot, and history reservations must behave identically. A
//! backend runs [`reader_cases`] beside [`super::cases`].

use super::*;
use flow_model::native_history::ObjectPin;
use flow_model::native_history::OutcomeBatch;
use flow_store_api::read::{self, Scope, Sessions, Snapshot};

pub fn reader_cases<B: Backend>() -> Vec<Case<B>>
where
    B::Store: Sessions,
{
    vec![
        (
            "snapshot_reads_every_core_row_of_an_engine_run",
            snapshot_of_a_run,
        ),
        (
            "history_reservations_are_exact_resumable_and_acknowledged_once",
            history_reservations,
        ),
        (
            "history_packs_publish_acknowledged_batches_conditionally_and_keep_their_evidence",
            history_packs,
        ),
        (
            "lineage_reservations_resume_acknowledge_once_and_release_a_run_for_retention",
            lineage_reservations,
        ),
        (
            "history_run_batches_archive_finished_runs_and_their_tombstones_name_the_batch",
            history_run_batches,
        ),
        (
            "snapshot_shows_an_expiring_run_only_as_its_tombstone",
            super::retention::snapshot_of_an_expiring_run,
        ),
        (
            "history_evaluation_batches_export_behind_the_watermark_in_bounded_resumable_batches",
            history_evaluation_batches,
        ),
        (
            "ordered_runs_read_and_archive_with_their_stream_units_marks_and_decisions",
            ordered_reads,
        ),
        (
            "partitioned_runs_read_and_archive_their_selections_input_pins_and_slice_records",
            partitioned_reads,
        ),
        (
            "history_export_leaves_out_the_runs_of_a_flow_with_history_export_off",
            super::generation::history_leaves_out_a_flow_with_history_export_off,
        ),
        (
            "lineage_imports_acknowledge_raw_occurrences_once_then_project_each_once",
            super::lineage_import::reader_case,
        ),
        (
            "capture_reads_carry_sources_polls_consumers_applications_and_imported_lineage",
            capture_reads,
        ),
    ]
}

fn data(predecessor: &str, parameter: &str) -> EdgeSpec {
    EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some(parameter.into()),
        optional: false,
        binding: 0,
    }
}

/// The story both cases read: run `r-one` with a data chain, a retried
/// control predecessor, an accepted failure and an upstream failure; run
/// `r-two` with one success.
fn story<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut clean = task("clean");
    clean.after = vec![data("extract", "rows")];
    let mut audit = after("audit", TriggerRule::AllSuccess, &["extract"]);
    audit.retry = Some(RetryPolicy::fixed(1, 0));
    let mut report = task("report");
    report.after = vec![EdgeSpec::control("audit"), data("clean", "rows")];
    let notify = after("notify", TriggerRule::AllSuccess, &["report"]);
    let plan = plan_of(vec![task("extract"), clean, audit, report, notify]);
    let one = e.submit(&plan, &request("r-one")).unwrap();
    let worker = e.register_worker("reader-worker", "reader-host").unwrap();
    let at = |name: &str| id(&one, name);

    let a = admit(&mut e, &worker, &at("extract"));
    e.complete(&succeed(&a, "extract-1")).unwrap();
    drain(&mut e);
    let a = admit(&mut e, &worker, &at("clean"));
    let mut tagged = succeed(&a, "clean-1");
    tagged.outputs = vec![Output::inline("return", &codec(), NPY.to_vec())];
    e.complete(&tagged).unwrap();
    let a = admit(&mut e, &worker, &at("audit"));
    e.complete(&fail(&a, "audit-1", "error")).unwrap();
    assert_eq!(state(&mut e, &at("audit")), InvocationState::RetryWait);
    let a = admit(&mut e, &worker, &at("audit"));
    e.complete(&succeed(&a, "audit-2")).unwrap();
    drain(&mut e);
    let a = admit(&mut e, &worker, &at("report"));
    e.complete(&fail(&a, "report-1", "error")).unwrap();
    drain(&mut e);
    assert_eq!(
        state(&mut e, &at("notify")),
        InvocationState::UpstreamFailed
    );

    let two = e
        .submit(&plan_of(vec![task("extract")]), &request("r-two"))
        .unwrap();
    let a = admit(&mut e, &worker, &id(&two, "extract"));
    let mut tagged = succeed(&a, "two-extract-1");
    tagged.outputs = vec![Output::inline("return", &codec(), ARROW.to_vec())];
    e.complete(&tagged).unwrap();
}

/// Values that start with the default registry's binary tags; the reader
/// names their format without returning a byte of them.
const NPY: &[u8] = b"\0rustflow:npy/1\0rows";
const ARROW: &[u8] = b"\0rustflow:arrow/1\0";

fn snapshot<S: Sessions>(store: &mut S, scope: Scope<'_>) -> Snapshot {
    read::session(store, Intent::Read, |session| {
        read::snapshot(session, scope, 1_000)
    })
    .unwrap()
    .expect("within bounds")
}

fn snapshot_of_a_run<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    story(h);
    let mut store = h.connect();
    let s = snapshot(&mut store, Scope::Run("r-one"));
    assert_eq!(s.deployment.namespace, "deployment");
    assert!(s.read_at_ms > 0);
    assert_eq!(s.runs.len(), 1);
    assert_eq!(
        (s.runs[0].run.as_str(), s.runs[0].tasks, s.runs[0].sealed),
        ("r-one", 5, true)
    );
    let states: Vec<_> = s
        .invocations
        .iter()
        .map(|i| (i.id.task.as_str(), i.state, i.epoch, i.retries_used))
        .collect();
    assert_eq!(
        states,
        [
            ("audit", InvocationState::Succeeded, 2, 1),
            ("clean", InvocationState::Succeeded, 1, 0),
            ("extract", InvocationState::Succeeded, 1, 0),
            ("notify", InvocationState::UpstreamFailed, 0, 0),
            ("report", InvocationState::Failed, 1, 0),
        ]
    );
    let edges: Vec<_> = s
        .edges
        .iter()
        .map(|e| {
            (
                e.task.as_str(),
                e.predecessor.as_str(),
                e.kind,
                e.parameter.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            ("audit", "extract", EdgeKind::Control, None),
            ("clean", "extract", EdgeKind::Data, Some("rows")),
            ("notify", "report", EdgeKind::Control, None),
            ("report", "audit", EdgeKind::Control, None),
            ("report", "clean", EdgeKind::Data, Some("rows")),
        ]
    );
    let attempts: Vec<_> = s
        .attempts
        .iter()
        .map(|a| {
            (
                a.invocation.task.as_str(),
                a.epoch,
                a.state,
                a.commit.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        attempts,
        [
            ("audit", 1, AttemptState::Failed, Some("audit-1")),
            ("audit", 2, AttemptState::Succeeded, Some("audit-2")),
            ("clean", 1, AttemptState::Succeeded, Some("clean-1")),
            ("extract", 1, AttemptState::Succeeded, Some("extract-1")),
            ("report", 1, AttemptState::Failed, Some("report-1")),
        ]
    );
    assert!(
        s.attempts
            .iter()
            .all(|a| a.invocation.revision == s.runs[0].revision)
    );
    assert_eq!(s.attempts_of("r-one", "audit").len(), 2);
    let accepted: Vec<_> = s
        .acceptances
        .iter()
        .map(|a| (a.invocation.task.as_str(), a.commit.as_str(), a.status))
        .collect();
    assert_eq!(
        accepted,
        [
            ("audit", "audit-2", OutcomeStatus::Succeeded),
            ("clean", "clean-1", OutcomeStatus::Succeeded),
            ("extract", "extract-1", OutcomeStatus::Succeeded),
            ("report", "report-1", OutcomeStatus::Failed),
        ]
    );
    let outputs: Vec<_> = s
        .outputs
        .iter()
        .map(|o| {
            (
                o.commit.as_str(),
                o.slot.as_str(),
                o.size,
                o.format.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        outputs,
        [
            ("audit-2", "return", 4, None),
            ("clean-1", "return", NPY.len() as i64, Some("npy/1")),
            ("extract-1", "return", 4, None),
        ]
    );
    let mut events: Vec<_> = s
        .events
        .iter()
        .map(|e| (e.event.task.as_str(), e.event.kind))
        .collect();
    assert!(s.events.windows(2).all(|w| w[0].seq < w[1].seq));
    assert!(s.events.iter().all(|e| !e.exported && e.batch.is_none()));
    events.sort();
    assert_eq!(
        events,
        [
            ("audit", EventKind::Succeeded),
            ("audit", EventKind::RetryScheduled),
            ("clean", EventKind::Succeeded),
            ("extract", EventKind::Succeeded),
            ("notify", EventKind::UpstreamFailed),
            ("report", EventKind::Failed),
        ]
    );
    assert_eq!(s.workers.len(), 1);
    assert_eq!(s.workers[0].logical_id, "reader-worker");

    let all = snapshot(&mut store, Scope::Deployment);
    assert_eq!(
        all.runs.iter().map(|r| r.run.as_str()).collect::<Vec<_>>(),
        ["r-one", "r-two"]
    );
    assert_eq!(all.invocations.len(), 6);
    assert_eq!(all.acceptances.len(), 5);
    let two = all.outputs_of("two-extract-1");
    assert_eq!(two.len(), 1);
    assert_eq!(
        (two[0].size, two[0].format.as_deref()),
        (ARROW.len() as i64, Some("arrow/1"))
    );
    // A bound below the row count refuses instead of truncating.
    let refused = read::session(&mut store, Intent::Read, |session| {
        read::snapshot(session, Scope::Deployment, 3)
    })
    .unwrap();
    assert!(refused.is_none());
    let runs = read::session(&mut store, Intent::Read, |session| {
        read::runs(session, Some("r-one"), 10)
    })
    .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run, "r-two");
}

fn pin_of(batch: &OutcomeBatch, sha: char) -> ObjectPin {
    ObjectPin {
        path: OutcomeBatch::manifest_path(&batch.batch_id).unwrap(),
        sha256: format!("sha256:{}", sha.to_string().repeat(64)),
        size: 200,
    }
}

/// Compaction generations (`flow_store_api::history::packs`): only
/// acknowledged batches are packed, never the open reservation; a pack is
/// published only on the generation the compactor read and over unpacked
/// members with their acknowledged pins; an earlier generation keeps
/// naming the original batches; and no batch's identity, membership or
/// acknowledged pin changes.
fn history_packs<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use flow_model::native_history::BatchManifest;
    use flow_store_api::history::packs::{self, AcknowledgedBatch};
    story(h);
    let mut store = h.connect();
    let mut acked = Vec::new();
    for sha in ['1', '2', '3'] {
        let batch = read::session(&mut store, Intent::Write, |s| {
            read::reserve_history(s, 1, &[])
        })
        .unwrap()
        .unwrap();
        let mut published = batch.clone();
        published.manifest = Some(pin_of(&batch, sha));
        read::session(&mut store, Intent::Write, |s| {
            read::acknowledge_history(s, &published)
        })
        .unwrap();
        acked.push(published);
    }
    let open = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 1, &[])
    })
    .unwrap()
    .unwrap();
    let mut r = |body: &mut dyn FnMut(&mut dyn read::Session) -> StoreResult<()>| {
        read::session(&mut store, Intent::Read, |s| body(s)).unwrap()
    };
    let mut unpacked = Vec::new();
    r(&mut |s| {
        assert_eq!(packs::generation(s)?, 0);
        assert_eq!(
            packs::open_batch(s)?.as_deref(),
            Some(open.batch_id.as_str())
        );
        unpacked = packs::unpacked(s, 4)?;
        Ok(())
    });
    let mut ids: Vec<_> = unpacked.iter().map(|b| b.batch.clone()).collect();
    ids.sort();
    let mut expected: Vec<_> = acked.iter().map(|b| b.batch_id.clone()).collect();
    expected.sort();
    assert_eq!(
        ids, expected,
        "the open reservation is never a pack candidate"
    );
    for member in &unpacked {
        let batch = acked.iter().find(|b| b.batch_id == member.batch).unwrap();
        assert_eq!(Some(&member.manifest), batch.manifest.as_ref());
    }
    let layout = ObjectPin {
        path: packs::layout_file_name(&format!("sha256:{}", "c".repeat(64))).unwrap(),
        sha256: format!("sha256:{}", "c".repeat(64)),
        size: 300,
    };
    let parquet = ObjectPin {
        path: BatchManifest::parquet_path(&format!("sha256:{}", "d".repeat(64))).unwrap(),
        sha256: format!("sha256:{}", "d".repeat(64)),
        size: 900,
    };
    let publish = |store: &mut B::Store, expected: i64, members: &[AcknowledgedBatch]| {
        read::session(store, Intent::Write, |s| {
            packs::publish_pack(s, expected, &layout, &parquet, members)
        })
    };
    let conflict = |result: StoreResult<i64>| matches!(result, Err(StoreError::Conflict(_)));
    let mut store = h.connect();
    // The open reservation, or a pin other than the acknowledged one, is
    // refused; so is a generation other than the current one.
    let opened = AcknowledgedBatch {
        batch: open.batch_id.clone(),
        incarnation: unpacked[0].incarnation.clone(),
        reserved_at_ms: unpacked[0].reserved_at_ms,
        manifest: pin_of(&open, '4'),
    };
    assert!(conflict(publish(
        &mut store,
        0,
        &[unpacked[0].clone(), opened]
    )));
    let mut repinned = unpacked[1].clone();
    repinned.manifest = pin_of(&acked[0], 'f');
    repinned.manifest.path = unpacked[1].manifest.path.clone();
    assert!(conflict(publish(
        &mut store,
        0,
        &[unpacked[0].clone(), repinned]
    )));
    assert!(conflict(publish(&mut store, 1, &unpacked[..2])));
    assert_eq!(publish(&mut store, 0, &unpacked[..2]).unwrap(), 1);
    // A lost reply's retry finds the generation moved, and a packed batch
    // is never packed again.
    assert!(conflict(publish(&mut store, 0, &unpacked[..2])));
    assert!(conflict(publish(&mut store, 1, &unpacked[1..])));
    let mut store_r = h.connect();
    read::session(&mut store_r, Intent::Read, |s| {
        assert_eq!(packs::generation(s)?, 1);
        let first = &unpacked[0].batch;
        assert_eq!(
            packs::pack_of(s, first, 0)?,
            None,
            "generation 0 names the originals"
        );
        let pack = packs::pack_of(s, first, 1)?.unwrap();
        let mut members: Vec<_> = unpacked[..2].iter().map(|b| b.batch.clone()).collect();
        members.sort();
        assert_eq!(
            (pack.generation, &pack.layout, &pack.parquet, &pack.batches),
            (1, &layout, &parquet, &members)
        );
        assert_eq!(packs::pack_of(s, &unpacked[2].batch, 1)?, None);
        assert_eq!(
            packs::unpacked(s, 4)?
                .iter()
                .map(|b| &b.batch)
                .collect::<Vec<_>>(),
            [&unpacked[2].batch]
        );
        // Every batch keeps its identity, members and acknowledged pin.
        for batch in &acked {
            assert_eq!(
                read::history_batch(s, &batch.batch_id)?.as_ref(),
                Some(batch)
            );
        }
        let page = packs::acknowledged(s, None, 2)?;
        let rest = packs::acknowledged(s, Some(&page[1].batch), 2)?;
        let mut paged: Vec<_> = page.iter().chain(&rest).map(|b| b.batch.clone()).collect();
        let sorted = {
            let mut sorted = paged.clone();
            sorted.sort();
            sorted
        };
        assert_eq!(paged, sorted);
        paged.sort();
        assert_eq!(paged, expected);
        Ok(())
    })
    .unwrap();
    // The export recovery still resumes the same open reservation.
    let resumed = read::session(&mut store_r, Intent::Write, |s| {
        read::reserve_history(s, 3, &[])
    })
    .unwrap()
    .unwrap();
    assert_eq!(resumed, open);
}

fn history_reservations<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    story(h);
    let mut store = h.connect();
    let mut write =
        |body: &mut dyn FnMut(&mut dyn read::Session) -> StoreResult<Option<OutcomeBatch>>| {
            read::session(&mut store, Intent::Write, |session| body(session))
        };
    let pending = |store: &mut B::Store| {
        read::session(store, Intent::Read, |s| read::pending_history(s, &[])).unwrap()
    };
    let first = write(&mut |s| read::reserve_history(s, 3, &[]))
        .unwrap()
        .unwrap();
    // Outcome events in commit-id order; a retry-scheduled failure is not one.
    assert_eq!(
        first
            .events
            .iter()
            .map(|e| (
                e.event_id.as_str(),
                e.invocation.task.as_str(),
                e.epoch,
                e.succeeded
            ))
            .collect::<Vec<_>>(),
        [
            ("audit-2", "audit", 2, true),
            ("clean-1", "clean", 1, true),
            ("extract-1", "extract", 1, true),
        ]
    );
    assert!(first.manifest.is_none() && first.is_valid());
    // Acknowledgement lost: the same logical batch is reserved again.
    let again = write(&mut |s| read::reserve_history(s, 1, &[]))
        .unwrap()
        .unwrap();
    assert_eq!(again, first);
    let mut store = h.connect();
    assert_eq!(pending(&mut store), 2);
    let mut published = first.clone();
    published.manifest = Some(pin_of(&first, 'a'));
    let ack = |store: &mut B::Store, batch: &OutcomeBatch| {
        read::session(store, Intent::Write, |s| {
            read::acknowledge_history(s, batch)
        })
    };
    ack(&mut store, &published).unwrap();
    // Idempotent; a different pin for the same batch is refused.
    ack(&mut store, &published).unwrap();
    let mut other = first.clone();
    other.manifest = Some(pin_of(&first, 'b'));
    assert!(matches!(
        ack(&mut store, &other),
        Err(StoreError::Conflict(_))
    ));
    let stored = read::session(&mut store, Intent::Read, |s| {
        read::history_batch(s, &first.batch_id)
    })
    .unwrap()
    .unwrap();
    assert_eq!(stored, published);
    let s = snapshot(&mut store, Scope::Deployment);
    let exported: Vec<_> = s
        .events
        .iter()
        .filter(|e| e.exported)
        .map(|e| e.event.commit.as_deref().unwrap())
        .collect();
    assert_eq!(exported.len(), 3);
    assert!(
        s.events
            .iter()
            .all(|e| e.exported == (e.batch.as_deref() == Some(first.batch_id.as_str())))
    );

    let second = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &[])
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        second
            .events
            .iter()
            .map(|e| (e.event_id.as_str(), e.succeeded))
            .collect::<Vec<_>>(),
        [("report-1", false), ("two-extract-1", true)]
    );
    assert_ne!(second.batch_id, first.batch_id);
    let mut published = second.clone();
    published.manifest = Some(pin_of(&second, 'c'));
    ack(&mut store, &published).unwrap();
    assert_eq!(pending(&mut store), 0);
    let none = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &[])
    })
    .unwrap();
    assert!(none.is_none());
}

fn member(n: u8, run: Option<&str>, last: bool) -> flow_store_api::lineage::LineageMember {
    flow_store_api::lineage::LineageMember {
        event: format!("sha256:{}", format!("{n:02x}").repeat(32)),
        run: run.map(str::to_owned),
        last,
    }
}

fn lineage_reservations<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use crate::retention::{Decision, Reason};
    use flow_store_api::lineage::{self, LineagePin};
    story(h);
    let mut e = h.engine();
    // Run events emitted to a lineage destination, and a policy that would
    // remove every finished run.
    super::lineage::apply(
        &mut e,
        super::lineage::with_destination(serde_json::json!(["run", "job", "dataset"])),
        vec![crate::project::Value {
            path: "keep-last".into(),
            value: serde_json::json!(0),
            origin: "explicit".into(),
            source: "rflow.yaml:7".into(),
        }],
    );
    let guarded = |e: &mut E<B>, run: &str| {
        let mut report = e.explain_retention(Some(run), None, 1).unwrap().unwrap();
        match report.runs.remove(0).decision {
            Decision::Kept(reasons) => reasons.contains(&Reason::UnemittedLineage),
            Decision::Due(_) => false,
        }
    };
    assert!(guarded(&mut e, "r-one") && guarded(&mut e, "r-two"));

    let mut store = h.connect();
    let candidates = vec![
        member(3, Some("r-one"), false),
        member(1, Some("r-one"), false),
        member(1, Some("r-one"), false),
        member(2, Some("r-one"), true),
        member(4, None, false),
        member(5, Some("r-two"), false),
    ];
    let reserve = |store: &mut B::Store, candidates: &[_], limit| {
        read::session(store, Intent::Write, |s| {
            lineage::reserve_lineage(s, candidates, limit)
        })
    };
    let pending = |store: &mut B::Store, candidates: &[_]| {
        read::session(store, Intent::Read, |s| {
            lineage::pending_lineage(s, candidates)
        })
        .unwrap()
    };
    // The first three distinct candidates, in their order, held in
    // identity order.
    let first = reserve(&mut store, &candidates, 3).unwrap().unwrap();
    assert_eq!(
        first.members,
        [
            member(1, Some("r-one"), false),
            member(2, Some("r-one"), true),
            member(3, Some("r-one"), false),
        ]
    );
    assert!(first.manifest.is_none() && first.holds(&member(2, None, false).event));
    // Acknowledgement lost: the open batch is resumed whatever is offered.
    let again = reserve(&mut store, &candidates[4..], 1).unwrap().unwrap();
    assert_eq!(again, first);
    assert!(pending(&mut store, &[]));
    // Not acknowledged: the run whose terminal event it holds stays.
    assert!(guarded(&mut e, "r-one"));
    let ack = |store: &mut B::Store, batch: &str, sha: char| {
        let pin = LineagePin {
            sha256: format!("sha256:{}", sha.to_string().repeat(64)),
            size: 120,
        };
        read::session(store, Intent::Write, |s| {
            lineage::acknowledge_lineage(s, batch, &pin)
        })
    };
    ack(&mut store, &first.batch_id, 'a').unwrap();
    ack(&mut store, &first.batch_id, 'a').unwrap();
    assert!(matches!(
        ack(&mut store, &first.batch_id, 'b'),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        ack(&mut store, &format!("sha256:{}", "f".repeat(64)), 'a'),
        Err(StoreError::Corrupt(_))
    ));
    let stored = read::session(&mut store, Intent::Read, |s| {
        lineage::lineage_batch(s, &first.batch_id)
    })
    .unwrap()
    .unwrap();
    assert_eq!(stored.members, first.members);
    assert_eq!(stored.manifest.as_ref().map(|p| p.size), Some(120));
    // Acknowledged with its terminal event: r-one is released, r-two not.
    assert!(!guarded(&mut e, "r-one"));
    assert!(guarded(&mut e, "r-two"));

    // A new event of a finished run is not reserved; the rest are, once.
    let mut later = candidates.clone();
    later.push(member(6, Some("r-one"), false));
    assert!(pending(&mut store, &later));
    let second = reserve(&mut store, &later, 10).unwrap().unwrap();
    assert_eq!(
        second.members,
        [member(4, None, false), member(5, Some("r-two"), false)]
    );
    ack(&mut store, &second.batch_id, 'c').unwrap();
    assert!(!pending(&mut store, &later));
    assert_eq!(reserve(&mut store, &later, 10).unwrap(), None);
    let counts = read::session(&mut store, Intent::Read, lineage::lineage_counts).unwrap();
    assert_eq!(
        (
            counts.acknowledged_batches,
            counts.acknowledged_events,
            counts.open_batch
        ),
        (2, 5, None)
    );
    // r-two's terminal event is not acknowledged: retention removes r-one
    // with its lineage rows and keeps r-two and every batch.
    let worker = e.register_worker("retainer", "host").unwrap();
    h.controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::RetentionRuns),
    );
    let mut removed = Vec::new();
    while let Some(claim) = e
        .claim_maintenance(&worker, &[MaintenanceKind::RetentionRuns], LEASE)
        .unwrap()
    {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    assert_eq!(removed, ["r-one"]);
    assert!(guarded(&mut e, "r-two"));
    let rows = read::session(&mut store, Intent::Read, |s| {
        let statement = read::Statement {
            sql: read::render(
                &s.dialect(),
                "SELECT (SELECT count(*) FROM @lineage_event WHERE \"run\" = 'r-one'),
                    (SELECT count(*) FROM @lineage_event),
                    (SELECT count(*) FROM @lineage_batch)",
            ),
            columns: vec![
                flow_store_api::schema::Type::Int,
                flow_store_api::schema::Type::Int,
                flow_store_api::schema::Type::Int,
            ],
        };
        s.query(&statement, &[])
    })
    .unwrap();
    assert_eq!(
        rows,
        [vec![
            read::Cell::Int(0),
            read::Cell::Int(2),
            read::Cell::Int(2)
        ]]
    );
    // A snapshot after the removal no longer offers r-one's events; what
    // remains is acknowledged, so nothing is reserved. (A snapshot taken
    // before the removal could offer them again: delivery is at least
    // once, deduplicated by the consumer.)
    let surviving: Vec<_> = later
        .iter()
        .filter(|m| m.run.as_deref() != Some("r-one"))
        .cloned()
        .collect();
    assert!(!pending(&mut store, &surviving));
    assert_eq!(reserve(&mut store, &surviving, 10).unwrap(), None);
}

fn history_run_batches<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use crate::retention::{Decision, Reason};
    use flow_store_api::history::{self, HistoryRunsPin, RunsBatch};
    story(h);
    let mut e = h.engine();
    super::lineage::apply(
        &mut e,
        super::history::with_destination(),
        super::history::keep_none(),
    );
    let guarded = |e: &mut E<B>, run: &str| {
        let mut report = e.explain_retention(Some(run), None, 1).unwrap().unwrap();
        match report.runs.remove(0).decision {
            Decision::Kept(reasons) => reasons.contains(&Reason::UnexportedHistory),
            Decision::Due(_) => false,
        }
    };
    assert!(guarded(&mut e, "r-one") && guarded(&mut e, "r-two"));
    let mut store = h.connect();
    let reserve = |store: &mut B::Store| {
        read::session(store, Intent::Write, |s| {
            history::reserve_runs(s, history::MAX_RUNS_BATCH, &[])
        })
        .unwrap()
    };
    let pending = |store: &mut B::Store| {
        read::session(store, Intent::Read, |s| {
            Ok((
                history::pending_outcomes(s, &[])?,
                history::pending_runs(s, &[])?,
            ))
        })
        .unwrap()
    };
    // A run is archived only once every one of its outcomes is exported.
    assert_eq!(pending(&mut store), (true, false));
    assert_eq!(reserve(&mut store), None);
    let outcomes = |store: &mut B::Store, limit, sha| {
        let batch = read::session(store, Intent::Write, |s| {
            read::reserve_history(s, limit, &[])
        })
        .unwrap()
        .unwrap();
        let mut published = batch.clone();
        published.manifest = Some(pin_of(&batch, sha));
        read::session(store, Intent::Write, |s| {
            read::acknowledge_history(s, &published)
        })
        .unwrap();
        batch.batch_id
    };
    let first = outcomes(&mut store, 3, 'a');
    assert_eq!(
        reserve(&mut store),
        None,
        "report-1 and two-extract-1 are not"
    );
    let second = outcomes(&mut store, 10, 'b');
    assert_eq!(pending(&mut store), (false, true));

    let batch = reserve(&mut store).expect("both finished runs");
    assert_eq!(
        batch
            .members
            .iter()
            .map(|m| m.run.as_str())
            .collect::<Vec<_>>(),
        ["r-one", "r-two"]
    );
    assert_eq!(
        batch.batch_id,
        RunsBatch::identity(&batch.incarnation, &batch.members)
    );
    let manifests = read::session(&mut store, Intent::Read, |s| {
        history::batch_manifests(s, &batch)
    })
    .unwrap();
    let one = &manifests[0];
    assert_eq!((one.outcome, one.tasks), (RunOutcome::Failed, 5));
    assert_eq!(
        one.invocations
            .iter()
            .map(|i| (i.task.as_str(), i.state, i.epoch, i.retries_used))
            .collect::<Vec<_>>(),
        [
            ("audit", InvocationState::Succeeded, 2, 1),
            ("clean", InvocationState::Succeeded, 1, 0),
            ("extract", InvocationState::Succeeded, 1, 0),
            ("notify", InvocationState::UpstreamFailed, 0, 0),
            ("report", InvocationState::Failed, 1, 0),
        ]
    );
    assert_eq!(
        one.outcomes
            .iter()
            .map(|o| (o.event.as_str(), o.succeeded, o.batch.as_str()))
            .collect::<Vec<_>>(),
        [
            ("audit-2", true, first.as_str()),
            ("clean-1", true, first.as_str()),
            ("extract-1", true, first.as_str()),
            ("report-1", false, second.as_str()),
        ]
    );
    assert_eq!(manifests[1].outcome, RunOutcome::Succeeded);
    assert!(
        manifests
            .iter()
            .zip(&batch.members)
            .all(|(m, member)| m.digest() == member.digest)
    );
    // Acknowledgement lost: the open batch is resumed, and still guards.
    assert_eq!(reserve(&mut store).as_ref(), Some(&batch));
    assert!(guarded(&mut e, "r-one"));
    let ack = |store: &mut B::Store, batch: &str, sha: char| {
        let pin = HistoryRunsPin {
            sha256: format!("sha256:{}", sha.to_string().repeat(64)),
            size: 640,
        };
        read::session(store, Intent::Write, |s| {
            history::acknowledge_runs(s, batch, &pin)
        })
    };
    ack(&mut store, &batch.batch_id, 'c').unwrap();
    ack(&mut store, &batch.batch_id, 'c').unwrap();
    assert!(matches!(
        ack(&mut store, &batch.batch_id, 'd'),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        ack(&mut store, &format!("sha256:{}", "f".repeat(64)), 'c'),
        Err(StoreError::Corrupt(_))
    ));
    assert_eq!(pending(&mut store), (false, false));
    assert_eq!(reserve(&mut store), None);
    assert!(!guarded(&mut e, "r-one") && !guarded(&mut e, "r-two"));

    // Retention removes both; each tombstone names the batch, whose pin
    // answers after its members' rows are gone.
    let worker = e.register_worker("retainer", "host").unwrap();
    h.controls.advance(
        e.maintenance_settings()
            .interval_ms(MaintenanceKind::RetentionRuns),
    );
    let mut removed = Vec::new();
    while let Some(claim) = e
        .claim_maintenance(&worker, &[MaintenanceKind::RetentionRuns], LEASE)
        .unwrap()
    {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    assert_eq!(removed, ["r-one", "r-two"]);
    for run in ["r-one", "r-two"] {
        let tombstone = e.tombstone(run).unwrap().unwrap();
        assert_eq!(
            tombstone.archive_batch.as_deref(),
            Some(batch.batch_id.as_str())
        );
    }
    let (export, pin) = e.history_archive(&batch.batch_id).unwrap();
    assert_eq!(
        export.map(|x| x.location),
        Some(crate::destination::Location::Directory(
            "/srv/history".into()
        ))
    );
    assert_eq!(pin.map(|p| p.size), Some(640));
    let rows = read::session(&mut store, Intent::Read, |s| {
        let statement = read::Statement {
            sql: read::render(
                &s.dialect(),
                "SELECT (SELECT count(*) FROM @history_run),
                    (SELECT count(*) FROM @history_run_batch)",
            ),
            columns: vec![
                flow_store_api::schema::Type::Int,
                flow_store_api::schema::Type::Int,
            ],
        };
        s.query(&statement, &[])
    })
    .unwrap();
    assert_eq!(rows, [vec![read::Cell::Int(0), read::Cell::Int(1)]]);
    assert_eq!(pending(&mut store), (false, false));
}

/// The `automation_evaluations` dataset's reservations (PT-10b): a live
/// automation's batch waits until `limit` evaluations above its watermark
/// exist, an ended one's remainder goes in a last batch, an open batch is
/// resumed, and the acknowledgement records the pin and moves
/// `exported_evaluation` together, once.
fn history_evaluation_batches<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use super::automation::{automation, evaluation, write};
    use flow_store_api::history::{self, HistoryRunsPin};
    let _engine = h.engine();
    let mut store = h.connect();
    let mut live = automation("live", AutomationKind::Sensor);
    live.evaluation = 5;
    let mut ended = automation("ended", AutomationKind::Schedule);
    ended.state = AutomationState::Retired;
    ended.evaluation = 3;
    let mut rows = vec![
        Mutation::InsertAutomation(live),
        Mutation::InsertAutomation(ended),
    ];
    // `ended` lost evaluation 2 before any destination was applied.
    rows.extend((1..=5).map(|n| Mutation::InsertEvaluation(evaluation("live", n))));
    rows.extend([1, 3].map(|n| Mutation::InsertEvaluation(evaluation("ended", n))));
    write(&mut store, rows).unwrap();
    let reserve = |store: &mut B::Store, limit| {
        read::session(store, Intent::Write, |s| {
            history::reserve_evaluations(s, limit)
        })
        .unwrap()
    };
    let pending = |store: &mut B::Store, limit| {
        read::session(store, Intent::Read, |s| {
            history::pending_evaluations(s, limit)
        })
        .unwrap()
    };
    let ack = |store: &mut B::Store, batch: &str, sha: char| {
        let pin = HistoryRunsPin {
            sha256: format!("sha256:{}", sha.to_string().repeat(64)),
            size: 64,
        };
        read::session(store, Intent::Write, |s| {
            history::acknowledge_evaluations(s, batch, &pin)
        })
    };
    let watermark = |store: &mut B::Store, name: &str| {
        let mut tx = store.begin(Intent::Read).unwrap();
        tx.load_evaluation_export(name).unwrap().unwrap()
    };
    let rows_of = |store: &mut B::Store, batch| {
        read::session(store, Intent::Read, |s| {
            history::batch_evaluations(s, batch)
        })
        .unwrap()
        .into_iter()
        .map(|e| e.evaluation)
        .collect::<Vec<_>>()
    };
    assert!(matches!(
        read::session(&mut store, Intent::Write, |s| history::reserve_evaluations(
            s, 0
        )),
        Err(StoreError::Corrupt(_))
    ));
    // Limit 2: `ended` (by name first) takes (0, 2] holding only 1.
    assert!(pending(&mut store, 2));
    let first = reserve(&mut store, 2).unwrap();
    assert_eq!(
        (
            first.automation.as_str(),
            first.first_evaluation,
            first.last_evaluation
        ),
        ("ended", 0, 2)
    );
    assert_eq!(
        first.batch,
        history::evaluation_batch_identity(&first.incarnation, "ended", 0, 2)
    );
    assert_eq!(rows_of(&mut store, &first), [1]);
    // Acknowledgement lost: the open batch is resumed.
    assert_eq!(reserve(&mut store, 2).as_ref(), Some(&first));
    assert_eq!(watermark(&mut store, "ended").exported_evaluation, 0);
    ack(&mut store, &first.batch, 'a').unwrap();
    ack(&mut store, &first.batch, 'a').unwrap();
    assert!(matches!(
        ack(&mut store, &first.batch, 'b'),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        ack(&mut store, &format!("sha256:{}", "f".repeat(64)), 'a'),
        Err(StoreError::Corrupt(_))
    ));
    assert_eq!(watermark(&mut store, "ended").exported_evaluation, 2);
    let mut taken = vec![(first.automation.clone(), 0, 2)];
    while let Some(batch) = reserve(&mut store, 2) {
        assert!(batch.last_evaluation - batch.first_evaluation <= 2);
        ack(&mut store, &batch.batch, 'c').unwrap();
        taken.push((
            batch.automation,
            batch.first_evaluation,
            batch.last_evaluation,
        ));
    }
    // The ended remainder in one batch; the live automation in full
    // batches only: its fifth evaluation waits.
    assert_eq!(
        taken,
        [
            ("ended".to_owned(), 0, 2),
            ("ended".to_owned(), 2, 3),
            ("live".to_owned(), 0, 2),
            ("live".to_owned(), 2, 4),
        ]
    );
    assert_eq!(watermark(&mut store, "ended").exported_evaluation, 3);
    assert_eq!(watermark(&mut store, "live").exported_evaluation, 4);
    assert!(!pending(&mut store, 2));
    // Under a limit of 1 the live remainder is a full batch.
    assert!(!pending(&mut store, 256));
    assert!(pending(&mut store, 1));
    let last = reserve(&mut store, 1).unwrap();
    assert_eq!((last.first_evaluation, last.last_evaluation), (4, 5));
    assert_eq!(rows_of(&mut store, &last), [5]);
    ack(&mut store, &last.batch, 'd').unwrap();
    assert_eq!(watermark(&mut store, "live").exported_evaluation, 5);
    assert!(!pending(&mut store, 1));
}

/// The tick key of day `day` of January 2026.
fn tick(day: u32) -> String {
    format!("202601{day:02}T000000Z")
}

/// A daily schedule's run for `day` (its interval starts at the previous
/// day's tick).
fn daily(run: &str, day: u32) -> RunRequest {
    let at = |day: u32| format!("2026-01-{day:02}T00:00:00Z");
    let context = serde_json::json!({
        "automation": "daily",
        "kind": "schedule",
        "key": tick(day),
        "scheduled_at": at(day),
        "interval": {"start": at(day - 1), "end": at(day)},
    });
    RunRequest::with_context(Some(run.into()), crate::context_document(&context).unwrap())
}

/// Three days of one ordered task: day 2 is admitted after day 1's
/// success and fails, so day 3 settles `skipped` before execution. Every
/// ordering row reads back in one snapshot, scoped to a run when asked,
/// and each finished run's manifest carries its units and decisions.
fn ordered_reads<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use flow_store_api::history;
    use flow_store_api::orders::{OrderDecisionKind, OrderFact, OrderMarkAction, OrderMarkRow};
    let mut plan = plan_of(vec![task("load")]);
    plan.order.insert(
        "load".into(),
        serde_json::json!({"by": "interval", "after": "previous", "requires": "succeeded",
            "otherwise": "skip", "unit": "strict", "stream": "daily", "start": tick(2)}),
    );
    let mut e = h.engine();
    let worker = e.register_worker("reader-worker", "reader-host").unwrap();
    let one = e.submit(&plan, &daily("day1", 2)).unwrap();
    let a = admit(&mut e, &worker, &id(&one, "load"));
    e.complete(&succeed(&a, "day1-load")).unwrap();
    let two = e.submit(&plan, &daily("day2", 3)).unwrap();
    let a = admit(&mut e, &worker, &id(&two, "load"));
    e.complete(&fail(&a, "day2-load", "boom")).unwrap();
    let three = e.submit(&plan, &daily("day3", 4)).unwrap();
    assert!(claim(&mut e, &worker, &id(&three, "load")).is_none());
    assert_eq!(state(&mut e, &id(&three, "load")), InvocationState::Skipped);
    let mark = OrderMarkRow {
        stream: "daily".into(),
        position: tick(9),
        action: OrderMarkAction::Pass,
        value: None,
        actor: "ops".into(),
        explanation: "known gap".into(),
        record_digest: flow_model::identity::blob_digest(b"pass"),
        at_ms: 5,
    };
    let mut store = h.connect();
    super::automation::write(
        &mut store,
        vec![Mutation::Orders(
            flow_store_api::orders::OrderMutation::InsertOrderMark(mark.clone()),
        )],
    )
    .unwrap();

    let all = snapshot(&mut store, Scope::Deployment);
    assert_eq!(
        all.order_streams
            .iter()
            .map(|s| (s.stream.as_str(), s.start.clone()))
            .collect::<Vec<_>>(),
        [("daily", Some(tick(2)))]
    );
    assert_eq!(
        all.order_units
            .iter()
            .map(|u| (u.position.clone(), u.facts.clone(), u.run.as_deref()))
            .collect::<Vec<_>>(),
        [
            (tick(2), vec![OrderFact::Succeeded], Some("day1")),
            (tick(3), vec![], None),
            (tick(4), vec![], None),
        ]
    );
    assert_eq!(all.units_of("daily").len(), 3);
    assert_eq!(
        all.unit("daily", &tick(2)).unwrap().commit.as_deref(),
        Some("day1-load")
    );
    assert_eq!(all.order_marks, [mark]);
    assert_eq!(
        all.order_members
            .iter()
            .map(|m| (m.run.as_str(), m.position.clone()))
            .collect::<Vec<_>>(),
        [("day1", tick(2)), ("day2", tick(3)), ("day3", tick(4))]
    );
    let kinds = |s: &Snapshot, run: &str| -> Vec<(i64, OrderDecisionKind, serde_json::Value)> {
        s.decisions_of(run, "load")
            .iter()
            .map(|d| {
                let tree: serde_json::Value = serde_json::from_str(&d.gates).unwrap();
                (d.epoch, d.kind, tree["reason"].clone())
            })
            .collect()
    };
    assert_eq!(
        kinds(&all, "day1"),
        [(1, OrderDecisionKind::Admitted, "start_boundary".into())]
    );
    assert_eq!(
        kinds(&all, "day2"),
        [(1, OrderDecisionKind::Admitted, "satisfied".into())]
    );
    assert_eq!(
        kinds(&all, "day3"),
        [(0, OrderDecisionKind::Skipped, "unsatisfied".into())]
    );
    // A run scope holds the run's own rows and the units it occupies.
    let day2 = snapshot(&mut store, Scope::Run("day2"));
    assert_eq!(day2.order_streams.len(), 1);
    assert_eq!(
        day2.order_units
            .iter()
            .map(|u| u.position.clone())
            .collect::<Vec<_>>(),
        [tick(3)]
    );
    assert_eq!(day2.members_of("day2", "load").len(), 1);
    assert!(day2.members_of("day1", "load").is_empty());
    assert_eq!(kinds(&day2, "day2"), kinds(&all, "day2"));
    assert!(day2.decisions_of("day3", "load").is_empty());
    assert!(day2.order_marks.is_empty());
    let unordered = e
        .submit(&plan_of(vec![task("plain")]), &request("plain"))
        .unwrap();
    let plain = snapshot(&mut store, Scope::Run(&unordered.run));
    assert!(plain.order_streams.is_empty() && plain.order_units.is_empty());

    // A finished run's manifest carries the units it occupied and its
    // decisions, and a decision changes the digest (day 3 has no outcome
    // to export first).
    let manifest = |store: &mut B::Store, run: &str| {
        read::session(store, Intent::Read, |s| history::run_manifest(s, run))
            .unwrap()
            .unwrap()
    };
    let skipped = manifest(&mut store, "day3");
    assert_eq!(
        skipped
            .order_units
            .iter()
            .map(|u| (
                u.task.as_str(),
                u.stream.as_str(),
                u.position.clone(),
                u.label.clone()
            ))
            .collect::<Vec<_>>(),
        [(
            "load",
            "daily",
            tick(4),
            all.unit("daily", &tick(4)).unwrap().label.clone()
        )]
    );
    assert_eq!(
        skipped
            .gate_decisions
            .iter()
            .map(|g| (g.task.as_str(), g.epoch, g.kind, g.gates.as_str()))
            .collect::<Vec<_>>(),
        [(
            "load",
            0,
            OrderDecisionKind::Skipped,
            all.decisions_of("day3", "load")[0].gates.as_str()
        )]
    );
    let mut bare = skipped.clone();
    bare.gate_decisions.clear();
    assert_ne!(bare.digest(), skipped.digest());
}

/// R32-M4-01 PT-10 at the reader: a keyed producer run (`eu` a value with a
/// passing check, `us` accepted empty, the whole totals) and a consumer
/// run pinning both slices. A deployment snapshot reads every selection,
/// pin, domain and binding; a run scope its own selection and pins and
/// the domains and bindings they name; each finished run's manifest
/// carries its selection, pins and per-slice records with their verdicts,
/// and the batch file's domains the membership each selection pinned.
fn partitioned_reads<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use super::{admission, partition_completion as completion};
    use flow_store_api::history;
    use flow_store_api::partitions::{AssetInputState, Coverage, DomainKind};
    use flow_store_api::{CheckSeverity, CheckVerdict};
    const ORDERS: &str = "sales:orders";
    let mut e = h.engine();
    let worker = e.register_worker("reader-worker", "reader-host").unwrap();
    let producer = e
        .submit(&completion::plan(false), &completion::eu_and_us("slices"))
        .unwrap();
    let a = admit(&mut e, &worker, &id(&producer, "loads"));
    e.complete(&completion::loads_envelope(&a, "slices-loads"))
        .unwrap();
    // The consumer names the producer's domain definition.
    let mut reading = admission::consumer(crate::partition::Missing::Fail);
    reading.partitions.domains = completion::plan(false).partitions.domains;
    let consumer = e
        .submit(&reading, &admission::selecting("reads", &["eu", "us"]))
        .unwrap();
    let a = admit(&mut e, &worker, &id(&consumer, "report"));
    e.complete(&succeed(&a, "reads-report")).unwrap();

    let mut store = h.connect();
    let all = snapshot(&mut store, Scope::Deployment);
    let selections: Vec<(&str, &str, i64)> = all
        .run_partitions
        .iter()
        .map(|p| (p.run.as_str(), p.domain.as_str(), p.count))
        .collect();
    assert_eq!(
        selections,
        [("reads", "regions", 2), ("slices", "regions", 2)]
    );
    let pins: Vec<(&str, AssetInputState, Option<&str>)> = all
        .asset_inputs_of("reads", "report")
        .iter()
        .map(|i| (i.partition_key.as_str(), i.state, i.commit.as_deref()))
        .collect();
    assert_eq!(
        pins,
        [
            ("eu", AssetInputState::Bound, Some("slices-loads")),
            ("us", AssetInputState::Empty, Some("slices-loads")),
        ]
    );
    assert!(all.asset_inputs_of("slices", "loads").is_empty());
    assert_eq!(
        all.partition_domain("regions").map(|d| d.kind),
        Some(DomainKind::Static)
    );
    assert_eq!(
        all.asset_partition(ORDERS).map(|b| b.domain.as_str()),
        Some("regions")
    );
    assert!(all.asset_partition("sales:totals").is_none());
    let mut slices: Vec<(Option<&str>, Coverage)> = all
        .materializations
        .iter()
        .filter(|m| m.asset == ORDERS)
        .map(|m| (m.partition.as_deref(), m.coverage))
        .collect();
    slices.sort();
    assert_eq!(
        slices,
        [(Some("eu"), Coverage::Value), (Some("us"), Coverage::Empty)]
    );

    // A run scope: its own selection and pins, and what they name.
    let reads = snapshot(&mut store, Scope::Run("reads"));
    assert_eq!(reads.run_partitions.len(), 1);
    assert_eq!(reads.run_partitions_of("reads").len(), 1);
    assert!(reads.run_partitions_of("slices").is_empty());
    assert_eq!(reads.asset_inputs_of("reads", "report").len(), 2);
    assert_eq!(reads.partition_domains.len(), 1);
    assert_eq!(reads.asset_partitions.len(), 1);
    let plain = e
        .submit(&plan_of(vec![task("plain")]), &request("unkeyed"))
        .unwrap();
    let unkeyed = snapshot(&mut store, Scope::Run(&plain.run));
    assert!(unkeyed.run_partitions.is_empty() && unkeyed.asset_inputs.is_empty());
    assert!(unkeyed.partition_domains.is_empty() && unkeyed.asset_partitions.is_empty());

    // Finished manifests carry the selection, the pins and the records,
    // once their outcomes are exported.
    let batch = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &[])
    })
    .unwrap()
    .unwrap();
    let mut published = batch.clone();
    published.manifest = Some(pin_of(&batch, 'p'));
    read::session(&mut store, Intent::Write, |s| {
        read::acknowledge_history(s, &published)
    })
    .unwrap();
    let manifest = |store: &mut B::Store, run: &str| {
        read::session(store, Intent::Read, |s| history::run_manifest(s, run))
            .unwrap()
            .unwrap()
    };
    let produced = manifest(&mut store, "slices");
    assert_eq!(produced.partitions, all.run_partitions_of("slices"));
    assert!(produced.asset_inputs.is_empty());
    type Verdicts<'a> = Vec<(&'a str, CheckSeverity, CheckVerdict)>;
    let records: Vec<(&str, Option<&str>, Coverage, &str, Verdicts)> = produced
        .records
        .iter()
        .map(|r| {
            (
                r.asset.as_str(),
                r.partition.as_deref(),
                r.coverage,
                r.slot.as_str(),
                r.checks
                    .iter()
                    .map(|(c, s, v)| (c.as_str(), *s, *v))
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        records,
        [
            (
                ORDERS,
                Some("eu"),
                Coverage::Value,
                "asset.0@eu",
                vec![("positive", CheckSeverity::Error, CheckVerdict::Pass)]
            ),
            (ORDERS, Some("us"), Coverage::Empty, "", vec![]),
            (
                "sales:totals",
                None,
                Coverage::Value,
                "asset.1",
                vec![("balanced", CheckSeverity::Warn, CheckVerdict::NotRun)]
            ),
        ]
    );
    let consumed = manifest(&mut store, "reads");
    assert_eq!(
        consumed.asset_inputs,
        all.asset_inputs_of("reads", "report")
    );
    assert!(consumed.records.is_empty());
    let domains = read::session(&mut store, Intent::Read, |s| {
        history::batch_domains(s, &[produced.clone(), consumed.clone()])
    })
    .unwrap();
    assert_eq!(domains.len(), 1);
    assert_eq!(
        (domains[0].domain.as_str(), domains[0].kind),
        ("regions", DomainKind::Static)
    );
    let mut keys = domains[0].members.clone().unwrap();
    keys.sort();
    assert_eq!(keys, ["eu", "fr", "us"]);
}

/// CAP-06: the snapshot reads every capture record (a source and its poll,
/// a consumer with its applications and counts, an import with its
/// occurrences); a run scope holds its own polls and applications with what
/// they name and no imported lineage; and a finished run's manifest carries
/// its polls and its decided applications.
fn capture_reads<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    use super::{consumers, sources};
    use flow_store_api::consumers::ApplicationState;
    use flow_store_api::history;
    use flow_store_api::lineage_import::{self as stored, Acknowledgement, NewOccurrence};
    let mut e = h.engine();
    let worker = e.register_worker("reader-worker", "reader-host").unwrap();
    let polled = e.submit(&sources::plan(None), &request("poll-1")).unwrap();
    let a = admit(&mut e, &worker, &id(&polled, "extract"));
    e.complete(&sources::batch(&a, "poll-1-extract", "c1"))
        .unwrap();
    consumers::produce(&mut e, &worker, "load-1", "v1");
    consumers::produce(&mut e, &worker, "load-2", "v2");
    let plan = consumers::consumer(task("apply"), consumers::port(|_| {}));
    let applied = e.submit(&plan, &request("apply-1")).unwrap();
    let a = admit(&mut e, &worker, &id(&applied, "apply"));
    e.complete(&succeed(&a, "apply-1")).unwrap();

    let mut store = h.connect();
    let event = r#"{"eventType":"COMPLETE","eventTime":"2026-12-31T00:00:00Z","run":{"runId":"00000000-0000-4000-8000-000000000001"},"job":{"namespace":"vendor","name":"etl"},"inputs":[],"outputs":[{"namespace":"pg","name":"orders"}],"producer":"urn:producer","schemaURL":"https://openlineage.io/spec/2-0-2/OpenLineage.json"}"#;
    let line = format!("{event}\n");
    let digest = blob_digest(line.as_bytes());
    let classified = crate::lineage_import::classify(event.as_bytes());
    let records = [NewOccurrence {
        position: 0,
        length: event.len() as u64,
        sha256: blob_digest(event.as_bytes()),
        raw: Some(event.as_bytes().to_vec()),
        kind: classified.kind,
        error: classified.error,
        event_type: classified.event_type,
        event_time: classified.event_time,
        producer: classified.producer,
        run_id: classified.run_id,
    }];
    let ack = Acknowledgement {
        import: "vendor",
        object: "a.ndjson",
        location: "/srv/inbox",
        expect: None,
        consumed: line.len() as u64,
        prefix_sha256: &digest,
        records: &records,
    };
    read::session(&mut store, Intent::Write, |s| stored::acknowledge(s, &ack)).unwrap();
    let projection = crate::lineage_import::project(event.as_bytes()).unwrap();
    read::session(&mut store, Intent::Write, |s| {
        stored::record_projection(s, 1, Some(&projection))
    })
    .unwrap();

    let all = snapshot(&mut store, Scope::Deployment);
    let capture = &all.capture;
    assert_eq!(capture.sources.len(), 1);
    assert_eq!(capture.sources[0].name, "orders");
    let polls = capture.polls_of("orders");
    assert_eq!(polls.len(), 1);
    assert_eq!(
        (polls[0].run.as_deref(), polls[0].commit.as_deref()),
        (Some("poll-1"), Some("poll-1-extract"))
    );
    assert_eq!(capture.consumers.len(), 1);
    let (consumer, counts) = &capture.consumers[0];
    assert_eq!(consumer.name, consumers::NAME);
    assert_eq!((counts.pending, counts.confirmed), (0, 2));
    let decided: Vec<(&str, ApplicationState)> = capture
        .applications_of(consumers::NAME)
        .iter()
        .map(|a| (a.commit.as_str(), a.state))
        .collect();
    assert_eq!(
        decided,
        [
            ("v1", ApplicationState::Confirmed),
            ("v2", ApplicationState::Confirmed)
        ]
    );
    assert_eq!(capture.imports.len(), 1);
    assert_eq!(capture.occurrences.len(), 1);
    assert_eq!(
        capture.occurrences[0].raw.as_deref(),
        Some(event.as_bytes())
    );
    assert_eq!(capture.occurrences[0].state, "projected");

    // A run scope: its own applications and the consumer they name.
    let scoped = snapshot(&mut store, Scope::Run("apply-1"));
    assert_eq!(scoped.capture.applications.len(), 2);
    assert_eq!(scoped.capture.consumers.len(), 1);
    assert!(scoped.capture.polls.is_empty() && scoped.capture.sources.is_empty());
    assert!(scoped.capture.imports.is_empty() && scoped.capture.occurrences.is_empty());
    let scoped = snapshot(&mut store, Scope::Run("poll-1"));
    assert_eq!(
        (scoped.capture.polls.len(), scoped.capture.sources.len()),
        (1, 1)
    );
    assert!(scoped.capture.applications.is_empty());

    // Finished manifests carry their polls and decided applications.
    let batch = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &[])
    })
    .unwrap()
    .unwrap();
    let mut published = batch.clone();
    published.manifest = Some(pin_of(&batch, 'c'));
    read::session(&mut store, Intent::Write, |s| {
        read::acknowledge_history(s, &published)
    })
    .unwrap();
    let manifest = |store: &mut B::Store, run: &str| {
        read::session(store, Intent::Read, |s| history::run_manifest(s, run))
            .unwrap()
            .unwrap()
    };
    let poll = manifest(&mut store, "poll-1");
    assert_eq!(poll.polls, capture.polls_of("orders"));
    assert!(poll.applications.is_empty());
    let apply = manifest(&mut store, "apply-1");
    assert_eq!(apply.applications, capture.applications_of(consumers::NAME));
    assert!(apply.polls.is_empty());
    assert!(manifest(&mut store, "load-1").polls.is_empty());
}
