use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::native_consumption::{
    CombinedConsumptionContract, ConsumptionConfirmation, DestinationEvidence,
};
use flow_model::native_selection::CaptureSelectionRequest;
use flow_model::result_bundle::{EmptyOutputSlot, ProposedOutcome};
use flow_model::{artifact_ref::ArtifactRef, identity::blob_digest};
use std::{fs::Permissions, os::unix::fs::PermissionsExt, path::Path, time::Instant};

mod scope;
mod version_check_gate;

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const COMBINED_TASK: &str = "planned-combined";
const SUMMARY: &[u8] = b"summary";

#[derive(PartialEq, Eq)]
enum ConsumptionFixture {
    Ordinary,
    Protected,
    Combined,
}

#[test]
fn capture_batch_shares_checkpoint_history_with_empty_windows() {
    capture_and_consume(ConsumptionFixture::Ordinary);
}

#[test]
fn protected_consumption_pins_exact_inputs_through_acceptance_and_restore() {
    capture_and_consume(ConsumptionFixture::Protected);
}

#[test]
fn combined_consumption_requires_authorization_and_atomically_accepts_both_halves() {
    capture_and_consume(ConsumptionFixture::Combined);
}

fn capture_and_consume(fixture: ConsumptionFixture) {
    let protected = fixture != ConsumptionFixture::Ordinary;
    let scratch = Scratch::new("batch-checkpoint");
    let cas = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let path = scratch.path().join("coord");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let reference = cas.install(&b"batch"[..], 5, deadline()).unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "orders".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate.clone(),
                binding: slot.binding.clone(),
                coverage: Coverage::Materialized(reference),
            }],
        },
    )
    .unwrap();
    let mut capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let invocation = |task: &str, pin: String| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: pin,
        loss_policy: LossPolicy::Hold,
    };
    let batch = invocation("batch", contract.digest());
    let empty = invocation("empty", capture.contract_digest().unwrap());
    store
        .submit_capture_batch(&batch, &contract, &capture.source, 0)
        .unwrap();
    assert!(matches!(
        store.submit_materialized_outputs(&batch, &contract),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.submit(&empty).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let request = |permit: Admission, outcome: String| Completion {
        commit: permit.invocation.id.task.clone(),
        fence: permit.fence,
        status: OutcomeStatus::Succeeded,
        outcome,
    };
    let materialized = request(
        store.claim(&batch.id, &worker, 60_000).unwrap().unwrap(),
        capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
    );
    let stale_empty = request(
        peer.claim(&empty.id, &worker, 60_000).unwrap().unwrap(),
        capture.outcome_digest().unwrap(),
    );
    let mut ordinary = materialized.clone();
    ordinary.outcome = bundle.outcome_digest();
    assert!(matches!(
        store.complete_local_materializations(&ordinary, &bundle, &cas, 5, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_after_capture AFTER INSERT ON capture_landing_clock BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_local_capture_batch(&materialized, &bundle, &capture, &cas, 5, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(
        peer.checkpoint("orders").unwrap(),
        flow_model::native_task::Checkpoint::default()
    );
    assert!(peer.materializations("batch").unwrap().is_empty());
    assert!(peer.lookup("batch").unwrap().is_none());
    assert!(peer.pending_outcomes(10).unwrap().is_empty());
    let clock_count = |db: &Connection| {
        db.query_row("SELECT count(*) FROM capture_landing_clock", [], |row| {
            row.get::<_, u32>(0)
        })
        .unwrap()
    };
    assert_eq!(clock_count(&peer.conn), 0);
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_after_capture")
        .unwrap();
    let receipt = store
        .complete_local_capture_batch(&materialized, &bundle, &capture, &cas, 5, deadline())
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let landing = &peer.materializations("batch").unwrap()[0].id;
    let before = reader
        .read_capture_freshness("orders", 1, "batch", landing, 0, 1)
        .unwrap();
    assert_eq!(before.receipt, receipt);
    assert_eq!(before.accepted_ms + 1, before.fresh_until_ms);
    assert_eq!(clock_count(&peer.conn), 1);
    assert!(
        store
            .conn
            .execute(
                "UPDATE capture_landing_clock SET accepted_ms = accepted_ms + 1",
                []
            )
            .is_err()
    );
    assert!(matches!(
        peer.complete_empty_capture(&stale_empty, &capture),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(peer.materializations("batch").unwrap().len(), 1);
    assert_eq!(peer.pending_outcomes(10).unwrap(), ["batch"]);
    let original = capture.clone();
    capture.expected_revision = 1;
    let next = invocation("next", capture.contract_digest().unwrap());
    peer.submit(&next).unwrap();
    let next = request(
        peer.claim(&next.id, &worker, 60_000).unwrap().unwrap(),
        capture.outcome_digest().unwrap(),
    );
    peer.complete_empty_capture(&next, &capture).unwrap();
    assert_eq!(clock_count(&peer.conn), 1);
    assert_eq!(
        peer.complete_local_capture_batch(&materialized, &bundle, &original, &cas, 5, deadline())
            .unwrap(),
        receipt
    );
    assert_eq!(
        reader
            .read_capture_freshness("orders", 1, "batch", landing, 0, 1)
            .unwrap(),
        before
    );
    let cut = peer.checkpoint("orders").unwrap().revision;
    let first = peer.capture_batches("orders", cut, 0, 1).unwrap();
    assert_eq!(first.batches[0].capture, original);
    assert_eq!(
        first.batches[0].materializations,
        peer.materializations("batch").unwrap()
    );
    assert_eq!(first.next_after, None);
    assert!(
        peer.capture_batches("orders", 1, 1, 1)
            .unwrap()
            .batches
            .is_empty()
    );
    assert!(matches!(
        peer.capture_batches("orders", 3, 0, 1),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    capture.expected_revision = cut;
    capture.schema = blob_digest(b"new schema");
    let latest = invocation("later-batch", contract.digest());
    peer.submit_capture_batch(&latest, &contract, "orders", cut)
        .unwrap();
    let latest = request(
        peer.claim(&latest.id, &worker, 60_000).unwrap().unwrap(),
        capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
    );
    peer.complete_local_capture_batch(&latest, &bundle, &capture, &cas, 5, deadline())
        .unwrap();
    assert_eq!(peer.capture_batches("orders", cut, 0, 1).unwrap(), first);
    let page = peer.capture_batches("orders", 3, 0, 1).unwrap();
    assert_eq!(page.batches, first.batches);
    let last = peer
        .capture_batches("orders", 3, page.next_after.unwrap(), 1)
        .unwrap();
    assert_eq!(last.batches[0].capture, capture);
    assert_ne!(
        last.batches[0].materializations[0].id,
        first.batches[0].materializations[0].id
    );
    assert_eq!(last.next_after, None);
    let readers = [
        (original.schema.clone(), blob_digest(b"old reader")),
        (capture.schema.clone(), blob_digest(b"new reader")),
    ]
    .into();
    let policy = blob_digest(b"policy");
    let request = flow_model::native_selection::CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "target-v1",
        generation: std::num::NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 3,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    let pending = peer.plan_pending_capture_inputs(&request).unwrap();
    use crate::native_task::InputAvailability;
    let artifact = &pending.batches()[0].batch.materializations[0].artifact;
    let object = scratch
        .path()
        .join(WS)
        .join(artifact.local_blob_name().unwrap());
    let inspect = || {
        peer.inspect_pending_local_inputs(&request, &cas, 12, deadline())
            .unwrap()
    };
    assert_eq!(
        inspect()
            .observations
            .iter()
            .map(|o| o.1)
            .collect::<Vec<_>>(),
        [InputAvailability::Verified; 2]
    );
    assert!(matches!(
        peer.inspect_pending_local_inputs(&request, &cas, 11, deadline()),
        Err(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));
    std::fs::remove_file(&object).unwrap();
    let missing = inspect();
    let gap_ids = [missing.observations[0].0.clone()];
    let gap_request = flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&gap_ids),
        ..request
    };
    assert!(
        peer.retention_gap(pending.scope(), &gap_ids[0])
            .unwrap()
            .is_none()
    );
    assert_eq!(missing.selection, pending);
    assert_eq!(
        missing.observations.iter().map(|o| o.1).collect::<Vec<_>>(),
        [InputAvailability::Missing; 2]
    );
    assert!(
        peer.consumed_input(pending.scope(), &missing.observations[0].0)
            .unwrap()
            .is_none()
    );
    std::fs::write(&object, b"wrong").unwrap();
    std::fs::set_permissions(&object, Permissions::from_mode(0o400)).unwrap();
    assert_eq!(inspect().observations[0].1, InputAvailability::Unverified);
    std::fs::remove_file(&object).unwrap();
    assert_eq!(
        cas.install(&b"batch"[..], 5, deadline()).unwrap(),
        *artifact
    );
    let decision = crate::native_task::RetentionDecision {
        actor: "operator".into(),
        digest: blob_digest(b"authorized retention decision"),
    };
    assert!(matches!(
        peer.record_retention_gap(&gap_request, &decision, |_, _, _| false),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    peer.conn.execute_batch("CREATE TEMP TRIGGER fail_gap AFTER INSERT ON retention_gap BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(matches!(
        peer.record_retention_gap(&gap_request, &decision, |_, _, _| true),
        Err(CommandError::Sqlite(_))
    ));
    assert!(
        store
            .retention_gap(pending.scope(), &gap_ids[0])
            .unwrap()
            .is_none()
    );
    peer.conn.execute_batch("DROP TRIGGER fail_gap").unwrap();
    let gap = peer
        .record_retention_gap(&gap_request, &decision, |scope, exact, presented| {
            scope == pending.scope() && exact.id == gap_ids[0] && presented == &decision
        })
        .unwrap();
    assert_eq!(
        peer.retention_gap(pending.scope(), &gap_ids[0]).unwrap(),
        Some(gap.clone())
    );
    assert_eq!(peer.plan_pending_capture_inputs(&request).unwrap(), pending);
    let annotated = store.pending_capture_page(&request).unwrap();
    assert_eq!(annotated.selection, pending);
    assert_eq!(annotated.gaps.as_slice(), std::slice::from_ref(&gap));
    assert!(object.exists());
    assert_eq!(
        peer.record_retention_gap(&gap_request, &decision, |_, _, _| panic!(
            "exact replay needs no new decision"
        ))
        .unwrap(),
        gap
    );
    let ids: Vec<_> = pending
        .batches()
        .iter()
        .flat_map(|b| &b.batch.materializations)
        .map(|m| m.id.clone())
        .collect();
    let request = flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&ids),
        ..request
    };
    let plan = peer.plan_capture_inputs(&request).unwrap();
    use flow_model::native_consumption::{
        ProtectedConsumptionCommands, ProtectedConsumptionIntent, contract_digest,
    };
    let applied: Vec<_> = plan
        .batches()
        .iter()
        .flat_map(|batch| &batch.batch.materializations)
        .map(|m| m.id.clone())
        .collect();
    let destination_receipt = blob_digest(b"destination fixture receipt");
    let evidence = DestinationEvidence {
        scope: plan.scope(),
        operation: "load-1",
        selection_digest: plan.digest(),
        receipt_digest: &destination_receipt,
        applied: &applied,
        changed_rows: 0,
    };
    let confirmed = ConsumptionConfirmation::for_selection(&plan, &evidence).unwrap();
    if protected {
        let first = bundle.materialized_outputs().unwrap()[0].clone();
        let mut second = first.clone();
        second.coordinate = format!("asset_coordinate:sha256:{}", "c".repeat(64));
        second.binding = format!("asset_binding:sha256:{}", "d".repeat(64));
        second.coverage = Coverage::Materialized(
            ArtifactRef::local(WS, &blob_digest(SUMMARY), SUMMARY.len() as u64).unwrap(),
        );
        let outputs = MaterializedOutputContract::new(vec![
            slot.clone(),
            EmptyOutputSlot {
                coordinate: second.coordinate.clone(),
                binding: second.binding.clone(),
                asset: "summary".into(),
            },
        ])
        .unwrap();
        let full = outputs.writes(WS).unwrap();
        let partial = contract.writes(WS).unwrap();
        assert!(
            peer.plan_combined_consumption(&request, evidence.operation, &outputs, &partial)
                .is_err()
        );
        let combined = peer
            .plan_combined_consumption(&request, evidence.operation, &outputs, &full)
            .unwrap();
        assert_eq!(combined.intent().selection_digest(), plan.digest());
        assert_eq!(combined.writes(), &full);
        let changed_target = flow_model::native_selection::CaptureSelectionRequest {
            target_incarnation: "another-target-incarnation",
            ..request
        };
        assert_ne!(
            combined.digest(),
            peer.plan_combined_consumption(&changed_target, evidence.operation, &outputs, &full)
                .unwrap()
                .digest()
        );
        assert!(combined.outcome_digest(&confirmed, &bundle).is_err());
        let both = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![first, second],
            },
        )
        .unwrap();
        let outcome = combined.outcome_digest(&confirmed, &both).unwrap();
        assert_ne!(outcome, confirmed.outcome_digest());
        assert_ne!(outcome, both.outcome_digest());
        let different = ConsumptionConfirmation::for_selection(
            &plan,
            &DestinationEvidence {
                operation: "another-operation",
                ..evidence
            },
        )
        .unwrap();
        assert!(combined.outcome_digest(&different, &both).is_err());
        let (id, staged) = assert_combined_submission(
            &mut peer, &batch.id, &request, &outputs, &contract, &worker,
        );
        let not_exact = flow_model::native_selection::CaptureSelectionRequest {
            exact_inputs: None,
            ..request
        };
        assert!(
            peer.plan_combined_consumption(&not_exact, evidence.operation, &outputs, &full)
                .is_err()
        );
        assert_eq!(
            peer.consumed_input(plan.scope(), &applied[0]).unwrap(),
            None
        );
        if fixture == ConsumptionFixture::Combined {
            let confirmation = ConsumptionConfirmation::for_selection(
                &plan,
                &DestinationEvidence {
                    operation: staged.intent().operation(),
                    ..evidence
                },
            )
            .unwrap();
            assert_combined_acceptance(
                &path,
                &mut peer,
                &cas,
                &id,
                &request,
                &outputs,
                &both,
                &confirmation,
                &worker,
            );
            return;
        }
    }
    // A separate, durable destination transaction records its no-op receipt.
    // The read-only verifier runs against that record, not the native ledger.
    let destination = scratch.path().join("destination");
    let mut remote = rusqlite::Connection::open(&destination).unwrap();
    remote
        .execute_batch(
            "CREATE TABLE applied (operation TEXT PRIMARY KEY, evidence TEXT NOT NULL);
            CREATE TABLE target (id INTEGER PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO target VALUES (1, 'unchanged');",
        )
        .unwrap();
    let verify = |confirmation: &ConsumptionConfirmation| {
        let reject = |_| flow_model::Error("FIXTURE_DESTINATION_UNCONFIRMED");
        let connection = rusqlite::Connection::open_with_flags(
            &destination,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(reject)?;
        let saved: String = connection
            .query_row(
                "SELECT evidence FROM applied WHERE operation = ?1",
                [confirmation.operation()],
                |row| row.get(0),
            )
            .map_err(reject)?;
        if saved != confirmation.canonical_json() {
            return Err(flow_model::Error("FIXTURE_DESTINATION_MISMATCH"));
        }
        Ok(())
    };
    let writes = flow_model::protected_admission::WriteSet::new(
        flow_model::protected_admission::StableKey::new(WS).unwrap(),
        &[flow_model::protected_admission::WriteScope::Resource(
            flow_model::protected_admission::StableKey::new("warehouse").unwrap(),
        )],
    )
    .unwrap();
    let mut load = invocation("load", confirmed.contract_digest());
    load.inputs = plan.digest().into();
    let mut confirmation_only = None;
    let admission = if protected {
        let mut contender = load.clone();
        contender.id.task = "confirmation-only".into();
        let other = flow_model::protected_admission::WriteSet::new(
            writes.namespace().clone(),
            &[flow_model::protected_admission::WriteScope::Resource(
                flow_model::protected_admission::StableKey::new("other-anchor").unwrap(),
            )],
        )
        .unwrap();
        peer.submit_consumption(&contender, &request, evidence.operation, &other)
            .unwrap();
        confirmation_only = Some(
            peer.claim(&contender.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence,
        );
        let whole = flow_model::native_selection::CaptureSelectionRequest {
            exact_inputs: None,
            ..request
        };
        let whole_plan = peer.plan_capture_inputs(&whole).unwrap();
        let mut whole_load = invocation(
            "implicit-whole",
            contract_digest(&whole_plan, evidence.operation).unwrap(),
        );
        whole_load.inputs = whole_plan.digest().into();
        assert!(matches!(
            peer.submit_protected_consumption(&whole_load, &whole, evidence.operation, &writes),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        let admission = peer
            .submit_protected_consumption(&load, &request, evidence.operation, &writes)
            .unwrap();
        assert_eq!(
            admission.binding_pin(),
            confirmed.protected_binding_pin().unwrap()
        );
        assert!(!peer.ready(None, 256).unwrap().ready.contains(&load.id));
        assert!(peer.claim(&load.id, &worker, 60_000).unwrap().is_none());
        assert!(matches!(
            peer.submit_consumption(&load, &request, evidence.operation, &writes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let wrong =
            ProtectedConsumptionIntent::for_selection(&plan, "different-operation").unwrap();
        assert!(matches!(
            peer.claim_consumption(&load.id, &worker, 60_000, &admission, &wrong),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let intent = ProtectedConsumptionIntent::for_selection(&plan, evidence.operation).unwrap();
        Some(
            peer.claim_consumption(&load.id, &worker, 60_000, &admission, &intent)
                .unwrap()
                .unwrap(),
        )
    } else {
        peer.submit_consumption(&load, &request, evidence.operation, &writes)
            .unwrap();
        peer.claim(&load.id, &worker, 60_000).unwrap()
    };
    let cmd = Completion {
        fence: admission.unwrap().fence,
        commit: "load-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmed.outcome_digest(),
    };
    assert!(matches!(
        peer.complete(&cmd),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        peer.complete_consumption(&cmd, &request, &evidence, verify),
        Err(CommandError::Selection(flow_model::Error(
            "DESTINATION_CONFIRMATION_FAILED"
        )))
    ));
    let tx = remote.transaction().unwrap();
    assert_eq!(
        tx.execute(
            "UPDATE target SET value = 'unchanged' WHERE id = 1 AND value <> 'unchanged'",
            []
        )
        .unwrap(),
        0
    );
    tx.execute(
        "INSERT INTO applied VALUES (?1, ?2)",
        params![evidence.operation, confirmed.canonical_json()],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO applied VALUES (?1, ?2) ON CONFLICT DO NOTHING",
        params![evidence.operation, confirmed.canonical_json()],
    )
    .unwrap();
    tx.commit().unwrap();
    if let Some(fence) = confirmation_only {
        let competing = Completion {
            fence,
            commit: "confirmation-only-result".into(),
            ..cmd.clone()
        };
        assert!(matches!(
            peer.complete_consumption(&competing, &request, &evidence, verify),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(peer.lookup(&competing.commit).unwrap().is_none());
    }
    if protected {
        let altered = flow_model::native_consumption::protected_admission(
            &plan,
            "wrong-operation",
            writes.clone(),
        )
        .unwrap();
        peer.conn
            .execute(
                "UPDATE invocation SET protected_binding = ?1 WHERE task = 'load'",
                [altered.binding_pin()],
            )
            .unwrap();
        assert!(matches!(
            peer.complete_consumption(&cmd, &request, &evidence, verify),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(store.lookup(&cmd.commit).unwrap().is_none());
        peer.conn
            .execute(
                "UPDATE invocation SET protected_binding = ?1 WHERE task = 'load'",
                [confirmed.protected_binding_pin().unwrap()],
            )
            .unwrap();
    }
    peer.conn.execute_batch("CREATE TEMP TRIGGER fail_consume AFTER INSERT ON consumed_input BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(matches!(
        peer.complete_consumption(&cmd, &request, &evidence, verify),
        Err(CommandError::Sqlite(_))
    ));
    assert!(store.lookup(&cmd.commit).unwrap().is_none());
    assert!(!store.pending_outcomes(10).unwrap().contains(&cmd.commit));
    assert!(
        store
            .consumed_input(plan.scope(), &applied[0])
            .unwrap()
            .is_none()
    );
    peer.conn
        .execute_batch("DROP TRIGGER fail_consume")
        .unwrap();
    let load_receipt = peer
        .complete_consumption(&cmd, &request, &evidence, verify)
        .unwrap();
    if !protected {
        let mut replay = invocation(
            "prior-confirmed",
            contract_digest(&plan, "new-operation").unwrap(),
        );
        replay.inputs = plan.digest().into();
        let candidate = peer
            .submit_protected_consumption(&replay, &request, "new-operation", &writes)
            .unwrap();
        assert!(
            peer.claim_protected(&replay.id, &worker, 60_000, &candidate)
                .unwrap()
                .is_none()
        );
        let counts: (i64, i64, i64) = peer.conn.query_row("SELECT (SELECT count(*) FROM attempt WHERE task = 'prior-confirmed'), (SELECT count(*) FROM write_reservation WHERE task = 'prior-confirmed'), (SELECT count(*) FROM protected_key)", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(counts, (0, 0, 0));
        peer.conn.execute("UPDATE invocation SET protected_consumption = replace(protected_consumption, 'target-v1', 'target-v2') WHERE task = 'prior-confirmed'", []).unwrap();
        assert!(matches!(
            peer.claim_protected(&replay.id, &worker, 60_000, &candidate),
            Err(CommandError::Format)
        ));
        peer.conn.execute("UPDATE invocation SET protected_consumption = replace(protected_consumption, 'target-v2', 'target-v1') WHERE task = 'prior-confirmed'", []).unwrap();
    }
    if protected {
        let subset = flow_model::native_selection::CaptureSelectionRequest {
            exact_inputs: Some(&applied[..1]),
            target_incarnation: "replacement-target",
            ..request
        };
        let selection = peer.plan_capture_inputs(&subset).unwrap();
        let mut repeat = invocation(
            "repeat-load",
            contract_digest(&selection, "load-2").unwrap(),
        );
        repeat.inputs = selection.digest().into();
        let candidate = peer
            .submit_protected_consumption(&repeat, &subset, "load-2", &writes)
            .unwrap();
        assert!(
            peer.claim_protected(&repeat.id, &worker, 60_000, &candidate)
                .unwrap()
                .is_none()
        );
    }
    let consumed_request = flow_model::native_selection::CaptureSelectionRequest {
        exact_inputs: Some(&applied[1..]),
        ..request
    };
    assert!(matches!(
        peer.record_retention_gap(&consumed_request, &decision, |_, _, _| true),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let no_readers = Default::default();
    let scanned = flow_model::native_selection::CaptureSelectionRequest {
        limit: 1,
        readers: &no_readers,
        exact_inputs: None,
        ..request
    };
    let pending = peer.plan_pending_capture_inputs(&scanned).unwrap();
    assert!(pending.batches().is_empty());
    assert_eq!(pending.next_after(), Some(1));
    let annotated = store.pending_capture_page(&scanned).unwrap();
    assert_eq!(annotated.selection, pending);
    assert!(annotated.gaps.is_empty());
    let empty = peer
        .inspect_pending_local_inputs(&scanned, &cas, 0, deadline())
        .unwrap();
    assert!(empty.observations.is_empty());
    assert_eq!(empty.selection, pending);
    let continuation = flow_model::native_selection::CaptureSelectionRequest {
        after: pending.next_after().unwrap(),
        ..scanned
    };
    let pending = peer.plan_pending_capture_inputs(&continuation).unwrap();
    assert!(pending.batches().is_empty());
    assert_eq!(pending.next_after(), None);
    assert_eq!(
        peer.complete_consumption(&cmd, &request, &evidence, |_| panic!(
            "replay must not reread destination"
        ))
        .unwrap(),
        load_receipt
    );
    for id in &applied {
        assert_eq!(
            store.consumed_input(plan.scope(), id).unwrap().as_deref(),
            Some(cmd.commit.as_str())
        );
    }
    assert!(peer.materializations(&cmd.commit).unwrap().is_empty());
    assert_eq!(confirmed.applied(), applied);
    assert_eq!(confirmed.changed_rows(), 0);
    assert_eq!(
        confirmed,
        ConsumptionConfirmation::for_selection(&plan, &evidence).unwrap()
    );
    let mut reversed = applied.clone();
    reversed.reverse();
    assert!(
        ConsumptionConfirmation::for_selection(
            &plan,
            &DestinationEvidence {
                applied: &reversed,
                ..evidence
            }
        )
        .is_err()
    );
    assert!(
        ConsumptionConfirmation::for_selection(
            &plan,
            &DestinationEvidence {
                applied: &applied[..1],
                ..evidence
            }
        )
        .is_err()
    );
    let changed_receipt = blob_digest(b"different receipt");
    let amended = ConsumptionConfirmation::for_selection(
        &plan,
        &DestinationEvidence {
            receipt_digest: &changed_receipt,
            ..evidence
        },
    )
    .unwrap();
    assert_ne!(confirmed.outcome_digest(), amended.outcome_digest());
    let regrouped = peer
        .plan_capture_inputs(&flow_model::native_selection::CaptureSelectionRequest {
            limit: 1,
            exact_inputs: None,
            ..request
        })
        .unwrap();
    assert_ne!(
        contract_digest(&plan, "load-1").unwrap(),
        contract_digest(&regrouped, "load-2").unwrap()
    );
    assert_eq!(
        plan.scope().application_digest(&applied[0]).unwrap(),
        regrouped.scope().application_digest(&applied[0]).unwrap()
    );
    assert_eq!(plan.batches()[0].batch, first.batches[0]);
    assert_eq!(plan.batches()[1].batch, last.batches[0]);
    assert_ne!(plan.batches()[0].reader, plan.batches()[1].reader);
    assert_eq!(peer.plan_capture_inputs(&request).unwrap(), plan);
    let changed = flow_model::native_selection::CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..request
    };
    let replacement = peer.plan_capture_inputs(&changed).unwrap();
    let pending = peer
        .plan_pending_capture_inputs(&flow_model::native_selection::CaptureSelectionRequest {
            exact_inputs: None,
            ..changed
        })
        .unwrap();
    assert_eq!(pending.batches(), replacement.batches());
    assert_ne!(pending.digest(), replacement.digest());
    assert!(ConsumptionConfirmation::for_selection(&replacement, &evidence).is_err());
    assert_ne!(
        replacement.scope().application_digest(&applied[0]).unwrap(),
        plan.scope().application_digest(&applied[0]).unwrap()
    );
    assert_ne!(
        peer.plan_capture_inputs(&changed).unwrap().digest(),
        plan.digest()
    );
    assert_eq!(
        peer.complete_local_capture_batch(
            &materialized,
            &bundle,
            &original,
            &cas,
            0,
            Instant::now()
        )
        .unwrap(),
        receipt
    );
    let planned = invocation("planned-gated", blob_digest(b"unused"));
    let (id, definition) = (planned.id, planned.definition);
    let scope = plan.scope().digest();
    let recipe = store
        .submit_planned_gated_consumption(
            id.clone(),
            definition,
            &[],
            &request,
            "planned-op",
            &writes,
        )
        .unwrap();
    assert_eq!(
        peer.ready_planned_gated(None, 256)
            .unwrap()
            .ready
            .as_slice(),
        std::slice::from_ref(&id)
    );
    let raw = recipe.canonical_json();
    let wrong_policy = blob_digest(b"changed reader policy");
    let different = flow_model::native_selection::ExactCaptureRequest::from_request(
        &flow_model::native_selection::CaptureSelectionRequest {
            policy: &wrong_policy,
            ..request
        },
    )
    .unwrap()
    .canonical_json();
    let set_recipe = |store: &SqliteTaskStore, raw: &str| {
        assert_eq!(
            store
                .conn
                .execute(
                    "UPDATE invocation SET gated_recipe = ?1 WHERE task = 'planned-gated'",
                    [raw]
                )
                .unwrap(),
            1
        );
    };
    for corrupt in ["{}", different.as_str()] {
        set_recipe(&store, corrupt);
        assert!(matches!(
            peer.recover_planned_gated_consumption(&id, "planned-op", &scope, &writes),
            Err(CommandError::Format)
        ));
    }
    set_recipe(&store, &raw);
    assert_eq!(
        peer.recover_planned_gated_consumption(&id, "planned-op", &scope, &writes)
            .unwrap()
            .unwrap()
            .canonical_json(),
        raw
    );
    store.deactivate().unwrap();
    set_recipe(&store, &different);
    let invalid_recipe = scratch.path().join("invalid-recipe");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid_recipe),
        Err(CommandError::Format)
    ));
    assert!(!invalid_recipe.exists());
    set_recipe(&store, &raw);
    if protected {
        let replace_pin = |pin: &str| {
            assert_eq!(
                store
                    .conn
                    .execute(
                        "UPDATE invocation SET output_contract = ?1 WHERE task = ?2",
                        params![pin, COMBINED_TASK],
                    )
                    .unwrap(),
                1
            );
        };
        let original_pin: String = store
            .conn
            .query_row(
                "SELECT output_contract FROM invocation WHERE task = ?1",
                [COMBINED_TASK],
                |row| row.get(0),
            )
            .unwrap();
        replace_pin(&contract.digest());
        let invalid_combined = scratch.path().join("invalid-combined");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&path, &invalid_combined),
            Err(CommandError::Format)
        ));
        assert!(!invalid_combined.exists());
        replace_pin(&original_pin);
    }
    let copy_path = scratch.path().join("copy");
    let mut copy = SqliteTaskStore::restore_inactive(&path, &copy_path).unwrap();
    if protected {
        let state: (bool, String) = copy
            .conn
            .query_row(
                "SELECT active, state FROM deployment, invocation WHERE task = ?1",
                [COMBINED_TASK],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, (false, "ready".into()));
    }
    assert_eq!(copy.checkpoint("orders").unwrap().revision, 3);
    assert_eq!(copy.capture_batches("orders", 3, 0, 1).unwrap(), page);
    assert_eq!(copy.plan_capture_inputs(&request).unwrap(), plan);
    assert!(matches!(
        copy.recover_planned_gated_consumption(&id, "planned-op", &scope, &writes),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    copy.activate_restored().unwrap();
    assert!(matches!(
        copy.recover_planned_gated_consumption(&id, "planned-op", &scope, &writes),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let copy = SqliteTaskStore::open(&copy_path).unwrap();
    assert_eq!(
        copy.recover_planned_gated_consumption(&id, "planned-op", &scope, &writes)
            .unwrap()
            .unwrap()
            .canonical_json(),
        raw
    );
    if protected {
        let altered = flow_model::native_consumption::protected_admission(
            &plan,
            "forged-load",
            writes.clone(),
        )
        .unwrap();
        store
            .conn
            .execute(
                "UPDATE invocation SET protected_binding = ?1 WHERE task = 'load'",
                [altered.binding_pin()],
            )
            .unwrap();
        store.conn.execute("UPDATE protected_key SET key = 'forged-load' WHERE attempt = ?1 AND kind = 'operation'", [&cmd.fence.attempt]).unwrap();
        assert!(matches!(
            SqliteTaskStore::restore_inactive(
                &path,
                &scratch.path().join("mismatched-protected-confirmation")
            ),
            Err(CommandError::Format)
        ));
        store
            .conn
            .execute(
                "UPDATE invocation SET protected_binding = ?1 WHERE task = 'load'",
                [confirmed.protected_binding_pin().unwrap()],
            )
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE protected_key SET key = 'load-1' WHERE attempt = ?1 AND kind = 'operation'",
                [&cmd.fence.attempt],
            )
            .unwrap();
    }
    assert_eq!(
        copy.consumed_input(plan.scope(), &applied[0]).unwrap(),
        Some(cmd.commit)
    );
    let corrupt = scratch.path().join("corrupt-progress");
    assert_eq!(
        copy.retention_gap(plan.scope(), &gap_ids[0]).unwrap(),
        Some(gap)
    );
    store
        .conn
        .execute(
            "DELETE FROM consumed_input WHERE materialization = ?1",
            [&applied[0]],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &corrupt),
        Err(CommandError::Format)
    ));
    assert!(!corrupt.exists());
    store
        .conn
        .execute(
            "INSERT INTO consumed_input VALUES (?1, ?2, 'load-confirmed')",
            params![plan.scope().digest(), applied[0]],
        )
        .unwrap();
    assert_eq!(
        copy.materializations("batch").unwrap(),
        peer.materializations("batch").unwrap()
    );
    store
        .conn
        .execute(
            "UPDATE source_capture SET schema = ?1 WHERE commit_id = 'batch'",
            [blob_digest(b"altered schema")],
        )
        .unwrap();
    let invalid = scratch.path().join("invalid");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid),
        Err(CommandError::Format)
    ));
    assert!(!invalid.exists());
}

fn assert_combined_submission(
    store: &mut SqliteTaskStore,
    predecessor: &InvocationId,
    request: &flow_model::native_selection::CaptureSelectionRequest<'_>,
    outputs: &MaterializedOutputContract,
    subset: &MaterializedOutputContract,
    worker: &str,
) -> (InvocationId, CombinedConsumptionContract) {
    use flow_model::native_consumption::protected_admission;
    let id = InvocationId {
        task: COMBINED_TASK.into(),
        ..predecessor.clone()
    };
    let definition = blob_digest(b"combined definition");
    let predecessors = std::slice::from_ref(&predecessor.task);
    let operation = "combined-op";
    let writes = outputs.writes(WS).unwrap();
    let partial = subset.writes(WS).unwrap();
    let submit = |store: &mut SqliteTaskStore| {
        store.submit_planned_combined_consumption(
            id.clone(),
            definition.clone(),
            predecessors,
            request,
            operation,
            outputs,
            &writes,
        )
    };
    assert!(
        store
            .submit_planned_combined_consumption(
                id.clone(),
                definition.clone(),
                predecessors,
                request,
                operation,
                outputs,
                &partial,
            )
            .is_err()
    );
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_combined_writes BEFORE INSERT ON declared_write
         WHEN NEW.task = 'planned-combined' AND NEW.name = 'summary'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(submit(store), Err(CommandError::Sqlite(_))));
    let exists: bool = store
        .conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM invocation WHERE task = ?1)",
            [COMBINED_TASK],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!exists);
    store
        .conn
        .execute_batch("DROP TRIGGER fail_combined_writes")
        .unwrap();
    submit(store).unwrap();
    submit(store).unwrap();

    let changed_target = flow_model::native_selection::CaptureSelectionRequest {
        target_incarnation: "other-combined-target",
        ..*request
    };
    let changed_recipe = flow_model::native_selection::CaptureSelectionRequest {
        limit: request.limit + 1,
        ..*request
    };
    let plan = store.plan_capture_inputs(request).unwrap();
    assert_eq!(
        store.plan_capture_inputs(&changed_recipe).unwrap().digest(),
        plan.digest()
    );
    let mut slots: Vec<EmptyOutputSlot> = serde_json::from_str(&outputs.canonical_json()).unwrap();
    slots[0].binding = format!("asset_binding:sha256:{}", "e".repeat(64));
    let changed_outputs = MaterializedOutputContract::new(slots).unwrap();
    assert_eq!(changed_outputs.writes(WS).unwrap(), writes);
    let mut conflicts = |definition: &str,
                         predecessors: &[String],
                         request: &flow_model::native_selection::CaptureSelectionRequest<'_>,
                         operation: &str,
                         outputs: &MaterializedOutputContract| {
        assert!(matches!(
            store.submit_planned_combined_consumption(
                id.clone(),
                definition.into(),
                predecessors,
                request,
                operation,
                outputs,
                &writes,
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    };
    conflicts(
        &blob_digest(b"other definition"),
        predecessors,
        request,
        operation,
        outputs,
    );
    conflicts(&definition, &[], request, operation, outputs);
    conflicts(
        &definition,
        predecessors,
        &changed_target,
        operation,
        outputs,
    );
    conflicts(
        &definition,
        predecessors,
        &changed_recipe,
        operation,
        outputs,
    );
    conflicts(
        &definition,
        predecessors,
        request,
        "other-combined-op",
        outputs,
    );
    conflicts(
        &definition,
        predecessors,
        request,
        operation,
        &changed_outputs,
    );
    submit(store).unwrap();

    // These calls precede any consumption or competing claim and the upstream
    // batch has succeeded. No existing hold or unmet predecessor masks refusal.
    let combined = store
        .plan_combined_consumption(request, operation, outputs, &writes)
        .unwrap();
    let admission = protected_admission(&plan, operation, writes.clone()).unwrap();
    let pins: (String, String, String) = store
        .conn
        .query_row(
            "SELECT inputs, output_contract, predecessors FROM invocation WHERE task = ?1",
            [COMBINED_TASK],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        pins,
        (
            plan.digest().into(),
            combined.digest(),
            serde_json::to_string(predecessors).unwrap(),
        )
    );
    assert!(write_scope::matches_declaration(&store.conn, &id, Some(&writes)).unwrap());
    assert!(!store.ready(None, 256).unwrap().ready.contains(&id));
    assert_eq!(store.ready_planned_gated(None, 256).unwrap().scanned, 0);
    assert!(
        store
            .recover_planned_gated_consumption(&id, operation, &plan.scope().digest(), &writes)
            .unwrap()
            .is_none()
    );
    assert!(store.claim(&id, worker, 60_000).unwrap().is_none());
    assert!(
        store
            .claim_protected(&id, worker, 60_000, &admission)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_consumption(&id, worker, 60_000, &admission, combined.intent())
            .unwrap()
            .is_none()
    );
    let counts: (i64, i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM attempt WHERE task = ?1),
                (SELECT count(*) FROM write_reservation WHERE task = ?1),
                (SELECT count(*) FROM protected_key)",
            [COMBINED_TASK],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0, 0));
    (id, combined)
}

#[allow(clippy::too_many_arguments)]
fn assert_combined_acceptance(
    path: &Path,
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    id: &InvocationId,
    request: &CaptureSelectionRequest<'_>,
    outputs: &MaterializedOutputContract,
    bundle: &ResultBundle,
    confirmed: &ConsumptionConfirmation,
    worker: &str,
) {
    use flow_model::native_dispatch_gate::DispatchGate;

    let mut peer = SqliteTaskStore::open(path).unwrap();
    let observer = SqliteTaskStore::open(path).unwrap();
    let root = path.parent().unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let budget = bundle.artifacts().map(ArtifactRef::byte_count).sum();
    let writes = outputs.writes(WS).unwrap();
    let plan = store
        .plan_combined_consumption(request, confirmed.operation(), outputs, &writes)
        .unwrap();
    // The exact recipe is a separate pin even when a larger bound resolves to
    // the identical contract. And the same recipe and write scopes cannot
    // admit a different output binding.
    let wider = CaptureSelectionRequest {
        limit: request.limit + 1,
        ..*request
    };
    assert_eq!(
        store
            .plan_combined_consumption(&wider, confirmed.operation(), outputs, &writes)
            .unwrap()
            .digest(),
        plan.digest()
    );
    let mut slots: Vec<EmptyOutputSlot> = serde_json::from_str(&outputs.canonical_json()).unwrap();
    slots[0].binding = format!("asset_binding:sha256:{}", "e".repeat(64));
    let other_outputs = MaterializedOutputContract::new(slots).unwrap();
    let other_contract = store
        .plan_combined_consumption(request, confirmed.operation(), &other_outputs, &writes)
        .unwrap();
    assert_ne!(other_contract.digest(), plan.digest());
    let reservation_counts = |reader: &SqliteTaskStore| -> (i64, i64, i64) {
        reader
            .conn
            .query_row(
                "SELECT (SELECT count(*) FROM attempt WHERE task = ?1),
                        (SELECT count(*) FROM write_reservation WHERE task = ?1),
                        (SELECT count(*) FROM protected_key)",
                [COMBINED_TASK],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    };
    for (presented_request, contract) in [(&wider, &plan), (request, &other_contract)] {
        assert!(matches!(
            store.reserve_combined_consumption(id, worker, 60_000, presented_request, contract),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(reservation_counts(&observer), (0, 0, 0));
    }

    let fence = store
        .reserve_combined_consumption(id, worker, 60_000, request, &plan)
        .unwrap()
        .unwrap();
    let expected_counts = (1, 1, 1 + confirmed.applied().len() as i64);
    assert_eq!(reservation_counts(&observer), expected_counts);
    assert!(
        peer.reserve_combined_consumption(id, worker, 60_000, request, &plan)
            .unwrap()
            .is_none()
    );
    assert_eq!(reservation_counts(&observer), expected_counts);
    assert_eq!(
        crate::native_task::dispatch_gate::gate(&observer.conn, &fence.attempt).unwrap(),
        Some(DispatchGate::Reserved)
    );
    // A separate consumption-only claim on a disjoint resource can run,
    // but it cannot accept progress over the combined route's retained keys.
    let legacy = Invocation {
        id: InvocationId {
            task: "combined-legacy-contender".into(),
            ..id.clone()
        },
        definition: blob_digest(b"legacy-contender"),
        inputs: confirmed.selection_digest().into(),
        output_contract: confirmed.contract_digest(),
        loss_policy: LossPolicy::Hold,
    };
    let legacy_writes = flow_model::protected_admission::WriteSet::new(
        writes.namespace().clone(),
        &[flow_model::protected_admission::WriteScope::Resource(
            flow_model::protected_admission::StableKey::new("legacy-disjoint").unwrap(),
        )],
    )
    .unwrap();
    peer.submit_consumption(&legacy, request, confirmed.operation(), &legacy_writes)
        .unwrap();
    let legacy_completion = Completion {
        fence: peer
            .claim(&legacy.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "combined-legacy-contender".into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmed.outcome_digest(),
    };
    let legacy_evidence = flow_model::native_consumption::DestinationEvidence {
        scope: confirmed.scope(),
        operation: confirmed.operation(),
        selection_digest: confirmed.selection_digest(),
        receipt_digest: confirmed.receipt_digest(),
        applied: confirmed.applied(),
        changed_rows: confirmed.changed_rows(),
    };
    assert!(matches!(
        peer.complete_consumption(&legacy_completion, request, &legacy_evidence, |_| Ok(())),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        observer
            .lookup(&legacy_completion.commit)
            .unwrap()
            .is_none()
    );
    peer.cancel(&legacy.id).unwrap();
    let cmd = Completion {
        fence,
        commit: "combined-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: plan.outcome_digest(confirmed, bundle).unwrap(),
    };
    let reservation_released = |reader: &SqliteTaskStore| {
        reader
            .conn
            .query_row(
                "SELECT released FROM write_reservation WHERE task = ?1",
                [COMBINED_TASK],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
    };
    let assert_unpublished = || {
        assert_eq!(observer.lookup(&cmd.commit).unwrap(), None);
        assert!(observer.materializations(&cmd.commit).unwrap().is_empty());
        assert!(!observer.pending_outcomes(10).unwrap().contains(&cmd.commit));
        assert!(!reservation_released(&observer));
        for input in confirmed.applied() {
            assert_eq!(
                observer.consumed_input(confirmed.scope(), input).unwrap(),
                None
            );
        }
    };
    let destination = rusqlite::Connection::open(root.join("combined-destination")).unwrap();
    destination
        .execute_batch("CREATE TABLE receipt (evidence TEXT NOT NULL)")
        .unwrap();
    let verify = |presented: &ConsumptionConfirmation| {
        // An immediate transaction on a separate connection proves the
        // destination verifier does not run under the native writer lock.
        observer
            .conn
            .execute_batch("BEGIN IMMEDIATE; ROLLBACK")
            .unwrap();
        let saved: String = destination
            .query_row("SELECT evidence FROM receipt", [], |r| r.get(0))
            .map_err(|_| flow_model::Error("FIXTURE_DESTINATION_UNCONFIRMED"))?;
        if saved != presented.canonical_json() {
            return Err(flow_model::Error("FIXTURE_DESTINATION_MISMATCH"));
        }
        Ok(())
    };
    let complete = |store: &mut SqliteTaskStore, byte_limit| {
        store.complete_local_combined_consumption(
            &cmd,
            bundle,
            confirmed,
            verify,
            cas,
            byte_limit,
            deadline(),
        )
    };

    let summary = cas.install(SUMMARY, budget, deadline()).unwrap();
    assert!(bundle.artifacts().any(|reference| reference == &summary));
    destination
        .execute(
            "INSERT INTO receipt VALUES (?1)",
            [confirmed.canonical_json()],
        )
        .unwrap();
    assert!(matches!(
        complete(store, budget),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_unpublished();
    assert!(store.authorize_gated_dispatch(&cmd.fence).unwrap());
    assert!(!peer.authorize_gated_dispatch(&cmd.fence).unwrap());

    let partial = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: bundle.materialized_outputs().unwrap()[..1].to_vec(),
        },
    )
    .unwrap();
    assert!(matches!(
        store.complete_local_combined_consumption(
            &cmd,
            &partial,
            confirmed,
            verify,
            cas,
            budget,
            deadline(),
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    destination
        .execute("UPDATE receipt SET evidence = '{}'", [])
        .unwrap();
    assert!(matches!(
        complete(store, budget),
        Err(CommandError::Selection(_))
    ));
    assert_unpublished();
    destination
        .execute(
            "UPDATE receipt SET evidence = ?1",
            [confirmed.canonical_json()],
        )
        .unwrap();
    assert!(matches!(
        complete(store, budget - 1),
        Err(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));
    let object = root.join(WS).join(summary.local_blob_name().unwrap());
    std::fs::remove_file(&object).unwrap();
    assert!(matches!(
        complete(store, budget),
        Err(CommandError::Artifact(_))
    ));
    assert_unpublished();
    assert_eq!(cas.install(SUMMARY, budget, deadline()).unwrap(), summary);

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_combined_accept AFTER UPDATE OF state ON invocation
         WHEN NEW.task = 'planned-combined' AND NEW.state = 'accepted'
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        complete(store, budget),
        Err(CommandError::Sqlite(_))
    ));
    assert_unpublished();
    assert_eq!(
        observer
            .conn
            .query_row(
                "SELECT state FROM attempt WHERE id = ?1",
                [&cmd.fence.attempt],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "dispatch"
    );
    store
        .conn
        .execute_batch("DROP TRIGGER fail_combined_accept")
        .unwrap();

    let receipt = complete(store, budget).unwrap();
    assert_eq!(receipt.completion, cmd);
    assert_eq!(observer.lookup(&cmd.commit).unwrap(), Some(receipt.clone()));
    let published = observer.materializations(&cmd.commit).unwrap();
    assert_eq!(published.len(), 2);
    assert!(observer.pending_outcomes(10).unwrap().contains(&cmd.commit));
    assert!(reservation_released(&observer));
    assert!(
        peer.reserve_combined_consumption(id, worker, 60_000, request, &plan)
            .unwrap()
            .is_none()
    );
    assert_eq!(reservation_counts(&observer), expected_counts);
    for input in confirmed.applied() {
        assert_eq!(
            observer
                .consumed_input(confirmed.scope(), input)
                .unwrap()
                .as_deref(),
            Some(cmd.commit.as_str())
        );
    }
    // Exact retry requires neither a fresh destination read nor artifact I/O.
    // Keep the source batch and remove only the newly produced object.
    std::fs::remove_file(&object).unwrap();
    let replay = |store: &mut SqliteTaskStore,
                  bundle: &ResultBundle,
                  confirmation: &ConsumptionConfirmation| {
        store.complete_local_combined_consumption(
            &cmd,
            bundle,
            confirmation,
            |_| panic!("replay must not reread destination"),
            cas,
            0,
            Instant::now(),
        )
    };
    assert_eq!(replay(store, bundle, confirmed).unwrap(), receipt);
    let altered = ConsumptionConfirmation::for_intent(
        plan.intent(),
        &blob_digest(b"another destination receipt"),
        confirmed.changed_rows(),
    )
    .unwrap();
    assert!(matches!(
        replay(store, bundle, &altered),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        replay(store, &partial, confirmed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(observer.lookup(&cmd.commit).unwrap(), Some(receipt.clone()));

    store.deactivate().unwrap();
    let copy = SqliteTaskStore::restore_inactive(path, &root.join("combined-copy")).unwrap();
    assert!(
        !copy
            .conn
            .query_row("SELECT active FROM deployment", [], |r| r.get::<_, bool>(0))
            .unwrap()
    );
    assert_eq!(copy.lookup(&cmd.commit).unwrap(), Some(receipt));
    assert_eq!(copy.materializations(&cmd.commit).unwrap(), published);
    assert!(reservation_released(&copy));
    for input in confirmed.applied() {
        assert_eq!(
            copy.consumed_input(confirmed.scope(), input)
                .unwrap()
                .as_deref(),
            Some(cmd.commit.as_str())
        );
    }
    store
        .conn
        .execute(
            "DELETE FROM consumed_input WHERE commit_id = ?1 AND materialization = ?2",
            params![cmd.commit, confirmed.applied()[0]],
        )
        .unwrap();
    let damaged = root.join("combined-incomplete-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(path, &damaged),
        Err(CommandError::Format)
    ));
    assert!(!damaged.exists());
}

#[test]
fn required_local_materializations_publish_atomically_and_replay() {
    let scratch = Scratch::new("native-materialization");
    let root = scratch.path().join("cas");
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    let cas = LocalArtifacts::initialize(&root, WS).unwrap();
    let path = scratch.path().join("tasks");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let slots = ['a', 'b'].map(|key| {
        let digest = key.to_string().repeat(64);
        EmptyOutputSlot {
            coordinate: format!("asset_coordinate:sha256:{digest}"),
            binding: format!("asset_binding:sha256:{digest}"),
            asset: key.to_string(),
        }
    });
    let contract = MaterializedOutputContract::new(slots.to_vec()).unwrap();
    let inv = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "producer".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store.submit_materialized_outputs(&inv, &contract).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let permit = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let content = [b"alpha".as_slice(), b"beta".as_slice()];
    let refs = content
        .map(|bytes| ArtifactRef::local(WS, &blob_digest(bytes), bytes.len() as u64).unwrap());
    let outputs: Vec<_> = slots
        .iter()
        .zip(&refs)
        .map(|(slot, reference)| OutputEvidence {
            binding: slot.binding.clone(),
            coordinate: slot.coordinate.clone(),
            coverage: Coverage::Materialized(reference.clone()),
        })
        .collect();
    let bundle_with = |outputs| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs,
            },
        )
        .unwrap()
    };
    let bundle = bundle_with(outputs.clone());
    let command = |b: &ResultBundle| Completion {
        fence: permit.fence.clone(),
        commit: "materialized".into(),
        status: OutcomeStatus::Succeeded,
        outcome: b.outcome_digest(),
    };
    let request = command(&bundle);
    let mut fresh = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(cas.install(content[0], 10, deadline()).unwrap(), refs[0]);
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 10, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert!(fresh.materializations(&request.commit).unwrap().is_empty());
    assert_eq!(cas.install(content[1], 10, deadline()).unwrap(), refs[1]);
    let partial = bundle_with(outputs[..1].to_vec());
    assert!(matches!(
        store.complete_local_materializations(&command(&partial), &partial, &cas, 10, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 8, deadline()),
        Err(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));

    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_fail AFTER UPDATE OF state ON invocation WHEN NEW.state = 'accepted' BEGIN
        SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 10, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    assert!(fresh.lookup(&request.commit).unwrap().is_none());
    assert!(fresh.materializations(&request.commit).unwrap().is_empty());
    assert!(fresh.pending_outcomes(8).unwrap().is_empty());
    assert!(
        !store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_fail")
        .unwrap();
    let receipt = store
        .complete_local_materializations(&request, &bundle, &cas, 10, deadline())
        .unwrap();
    let published = fresh.materializations(&request.commit).unwrap();
    assert_eq!(published.len(), 2);
    assert_ne!(published[0].id, published[1].id);
    for ((record, reference), bytes) in published.iter().zip(refs).zip(content) {
        assert_eq!(record.artifact, reference);
        assert_eq!(
            cas.read_verified(&record.artifact, 10, deadline()).unwrap(),
            bytes
        );
    }
    assert_eq!(
        fresh.pending_outcomes(8).unwrap(),
        [request.commit.as_str()]
    );
    assert!(fresh.acknowledge_outcome(&request.commit).unwrap());
    assert_eq!(
        fresh
            .complete_local_materializations(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(8).unwrap().is_empty());
    store.deactivate().unwrap();
    let copy = SqliteTaskStore::restore_inactive(&path, &scratch.path().join("copy")).unwrap();
    assert_eq!(copy.materializations(&request.commit).unwrap(), published);
}

#[test]
fn required_checked_materializations_publish_atomically_and_replay() {
    use flow_model::{check::Verdict, result_bundle::CheckSlot};

    let scratch = Scratch::new("native-checked-materialization");
    let root = scratch.path();
    let cas = LocalArtifacts::initialize(root, WS).unwrap();
    let path = root.join("tasks");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let mut reader = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let slot = |key: char| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", key.to_string().repeat(64)),
        binding: format!("asset_binding:sha256:{}", key.to_string().repeat(64)),
        asset: key.to_string(),
    };
    let invocation = |task: &str, output_contract| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let evidence = |slot: &EmptyOutputSlot, reference| OutputEvidence {
        coordinate: slot.coordinate.clone(),
        binding: slot.binding.clone(),
        coverage: Coverage::Materialized(reference),
    };
    let make_bundle = |outputs, checks| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks,
            },
        )
        .unwrap()
    };
    let command = |fence: &Fence, commit: &str, bundle: &ResultBundle| Completion {
        fence: fence.clone(),
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };

    let prior = slot('a');
    let prior_contract = MaterializedOutputContract::new(vec![prior.clone()]).unwrap();
    let subject_inv = invocation("subject", prior_contract.digest());
    store
        .submit_materialized_outputs(&subject_inv, &prior_contract)
        .unwrap();
    let subject_fence = store
        .claim(&subject_inv.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let subject_ref = cas.install(&b"prior"[..], 32, deadline()).unwrap();
    let subject_bundle = make_bundle(vec![evidence(&prior, subject_ref.clone())], vec![]);
    let subject_command = command(&subject_fence, "subject-commit", &subject_bundle);
    store
        .complete_local_materializations(&subject_command, &subject_bundle, &cas, 32, deadline())
        .unwrap();
    assert!(store.acknowledge_outcome(&subject_command.commit).unwrap());
    let subject = store.materializations(&subject_command.commit).unwrap()[0].check_subject();
    let check_slot = CheckSlot {
        contract: format!("contract:sha256:{}", "a".repeat(64)),
        subject_commit: subject_command.commit.clone(),
        subject,
    };
    let check = ProposedCheck {
        contract: check_slot.contract.clone(),
        subject: check_slot.subject.clone(),
        verdict: Verdict::Fail,
    };
    let new = slot('b');
    let outputs = MaterializedOutputContract::new(vec![new.clone()]).unwrap();
    let pin_for = |slot| CheckedOutputContract::new(outputs.clone(), vec![slot]).unwrap();
    let pin = pin_for(check_slot.clone());
    let mut retry = invocation("retry", pin.digest());
    retry.loss_policy = LossPolicy::RetrySafe;
    assert!(matches!(
        store.submit_checked_outputs(&retry, &pin),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut wrong_pair = check_slot.clone();
    wrong_pair.subject.result_id = format!("result:sha256:{}", "f".repeat(64));
    let mut missing_subject = check_slot.clone();
    missing_subject.subject_commit = "no-such-acceptance".into();
    for invalid_pin in [pin_for(wrong_pair), pin_for(missing_subject)] {
        let inv = invocation("checked", invalid_pin.digest());
        assert!(matches!(
            store.submit_checked_outputs(&inv, &invalid_pin),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(reader.claim(&inv.id, &worker, 60_000).unwrap().is_none());
    }

    // A subject is accepted metadata, not a new CAS input to this publication.
    std::fs::remove_file(root.join(WS).join(subject_ref.local_blob_name().unwrap())).unwrap();
    let inv = invocation("checked", pin.digest());
    store.submit_checked_outputs(&inv, &pin).unwrap();
    let fence = store
        .claim(&inv.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let next_ref = cas.install(&b"new data"[..], 32, deadline()).unwrap();
    let output = evidence(&new, next_ref.clone());
    let bundle = make_bundle(vec![output.clone()], vec![check.clone()]);
    let request = command(&fence, "checked-commit", &bundle);
    let unpinned = invocation("ordinary", pin.digest());
    store.submit(&unpinned).unwrap();
    let ordinary = store.claim(&unpinned.id, &worker, 60_000).unwrap().unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &command(&ordinary.fence, "ordinary-with-check", &bundle),
            &bundle,
            &cas,
            32,
            deadline(),
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_check = check.clone();
    wrong_check.contract = format!("contract:sha256:{}", "b".repeat(64));
    let mut wrong_subject = check.clone();
    wrong_subject.subject.result_id = format!("result:sha256:{}", "f".repeat(64));
    for wrong_bundle in [
        make_bundle(vec![output.clone()], vec![]),
        make_bundle(vec![output.clone()], vec![wrong_check.clone()]),
        make_bundle(vec![output.clone()], vec![wrong_subject]),
        make_bundle(vec![output.clone()], vec![check.clone(), wrong_check]),
        make_bundle(
            vec![evidence(&prior, next_ref.clone())],
            vec![check.clone()],
        ),
        make_bundle(
            vec![output, evidence(&prior, next_ref.clone())],
            vec![check.clone()],
        ),
    ] {
        assert!(matches!(
            store.complete_local_materializations(
                &command(&fence, &request.commit, &wrong_bundle),
                &wrong_bundle,
                &cas,
                32,
                deadline(),
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }

    // Abort after the accepted/outbox writes and scope transition have staged.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_checked_accept AFTER UPDATE OF state ON invocation
        WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 32, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    assert!(reader.lookup(&request.commit).unwrap().is_none());
    assert!(reader.checks(&request.commit).unwrap().is_empty());
    assert!(reader.materializations(&request.commit).unwrap().is_empty());
    assert!(reader.pending_outcomes(10).unwrap().is_empty());
    let peer = invocation("overlapping", outputs.digest());
    reader.submit_materialized_outputs(&peer, &outputs).unwrap();
    assert!(reader.claim(&peer.id, &worker, 60_000).unwrap().is_none());
    store
        .conn
        .execute_batch("DROP TRIGGER fail_checked_accept")
        .unwrap();

    let receipt = store
        .complete_local_materializations(&request, &bundle, &cas, 32, deadline())
        .unwrap();
    assert_eq!(
        reader.lookup_bundle(&request.commit).unwrap(),
        Some(bundle.clone())
    );
    assert_eq!(
        reader.checks(&request.commit).unwrap(),
        std::slice::from_ref(&check)
    );
    let materializations = reader.materializations(&request.commit).unwrap();
    assert_eq!(materializations.len(), 1);
    assert_eq!(materializations[0].artifact, next_ref);
    assert_eq!(
        reader.pending_outcomes(10).unwrap(),
        [request.commit.as_str()]
    );
    assert!(reader.acknowledge_outcome(&request.commit).unwrap());
    std::fs::remove_file(root.join(WS).join(next_ref.local_blob_name().unwrap())).unwrap();
    assert_eq!(
        reader
            .complete_local_materializations(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    let changed = make_bundle(
        vec![evidence(&new, next_ref)],
        vec![ProposedCheck {
            verdict: Verdict::Pass,
            ..check.clone()
        }],
    );
    assert!(matches!(
        reader.complete_local_materializations(
            &command(&fence, &request.commit, &changed),
            &changed,
            &cas,
            0,
            Instant::now(),
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(reader.pending_outcomes(10).unwrap().is_empty());

    let lost = invocation("lost-check", pin.digest());
    store.submit_checked_outputs(&lost, &pin).unwrap();
    let lost_fence = store
        .claim(&lost.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 1 WHERE id = ?1",
            [&lost_fence.attempt],
        )
        .unwrap();
    assert_eq!(reader.recover_expired(&lost.id).unwrap(), Recovery::Held);
    assert!(reader.claim(&lost.id, &worker, 60_000).unwrap().is_none());
    cas.install(&b"new data"[..], 32, deadline()).unwrap();
    let lost_request = command(&lost_fence, "lost-check-commit", &changed);
    assert!(matches!(
        store.complete_local_materializations(&lost_request, &changed, &cas, 32, deadline()),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(reader.checks(&lost_request.commit).unwrap().is_empty());
    assert!(reader.pending_outcomes(10).unwrap().is_empty());

    store.deactivate().unwrap();
    let copy = SqliteTaskStore::restore_inactive(&path, &root.join("copy")).unwrap();
    assert_eq!(copy.lookup(&request.commit).unwrap(), Some(receipt));
    assert_eq!(copy.checks(&request.commit).unwrap(), [check]);
    assert_eq!(
        copy.materializations(&request.commit).unwrap(),
        materializations
    );
    assert!(copy.pending_outcomes(10).unwrap().is_empty());

    // A canonical, digest-matched pin with a dangling subject cannot restore.
    let damaged = pin_for(CheckSlot {
        subject_commit: "unretained".into(),
        ..check_slot
    });
    store.conn.execute("UPDATE invocation SET required_outputs = ?1, output_contract = ?2 WHERE task = 'checked'",
        params![damaged.canonical_json(), damaged.digest()]).unwrap();
    let invalid_copy = root.join("invalid-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid_copy),
        Err(CommandError::Format)
    ));
    assert!(!invalid_copy.exists());
}
