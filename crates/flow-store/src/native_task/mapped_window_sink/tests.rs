use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    protected_admission::{OperationBinding, ProtectedAdmission},
    result_bundle::{OutputEvidence, ProposedOutcome, ReturnValue},
};
use std::{fmt::Write, os::unix::fs::DirBuilderExt};

fn request() -> MappedWindowSink {
    let tzif =
        include_bytes!("../../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");
    let mut tzif_hex = String::new();
    for byte in tzif {
        write!(tzif_hex, "{byte:02x}").unwrap();
    }
    MappedWindowSink {
        graph_revision: blob_digest(b"graph"),
        window_pin: blob_digest(b"November and both folds"),
        exact_input_pin: Some(blob_digest(b"unpartitioned side")),
        sink: "total".into(),
        inputs: BTreeMap::from([
            ("first".into(), "early_fold".into()),
            ("second".into(), "late_fold".into()),
            ("reference".into(), "side".into()),
        ]),
        asset: "daily:total".into(),
        anchor_local_seconds: 1730419200,
        day_start_local_seconds: 1730592000,
        tzif_hex,
        horizon_start_utc: 1672531200,
        horizon_end_utc: 1735689600,
    }
}

fn counts(store: &SqliteTaskStore) -> (i64, i64, bool, i64, i64) {
    store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM declared_write),
                ordinary_inputs_sealed, (SELECT count(*) FROM attempt),
                (SELECT highwater FROM write_generation) FROM deployment",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap()
}

#[test]
fn exact_day_claim_and_verified_bytes_publish_only_on_the_original_fence() {
    let scratch = Scratch::new("mapped-window-sink");
    let source = scratch.path().join("source.sqlite");
    let mut writer = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&source).unwrap();
    let incarnation = reader.deployment().incarnation.clone();
    let request = request();
    let plan = request.prepare().unwrap();
    assert!(plan.contract.is_sliced());

    // Roll back at the last write, after all rows and the scope were inserted.
    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_pin BEFORE UPDATE OF ordinary_inputs_sealed ON deployment
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        writer.submit_mapped_window_sink(&request),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(counts(&reader), (0, 0, false, 0, 0));
    writer.conn.execute_batch("DROP TRIGGER fail_pin").unwrap();

    let pin = writer.submit_mapped_window_sink(&request).unwrap();
    // The retained v1 native revision and contract from the admitted cut.
    assert_eq!(
        pin.invocation.revision,
        "sha256:84ad006a7e8baa36f4dfd35e1685bed918c300a8c674b96855340cd5249594c1"
    );
    assert_eq!(
        pin.output_contract,
        "sha256:56cc61dc60629ef3f87e66bc87c916dd8a36c5051e425a2b1949e423c992d002"
    );
    assert_eq!(counts(&reader), (4, 1, true, 0, 0));
    assert_eq!(pin.inputs, request.inputs);
    assert_eq!(
        pin.utc_intervals,
        [
            OffsetInterval {
                start_utc: 1730606400,
                end_utc: 1730613600,
                offset_seconds: -14400
            },
            OffsetInterval {
                start_utc: 1730613600,
                end_utc: 1730696400,
                offset_seconds: -18000
            },
        ]
    );
    let partition = pin.coordinate.partition.as_ref().unwrap();
    assert_eq!(
        partition.values["day_start_local"],
        json!({"tag": "int", "decimal": "1730592000"})
    );
    assert_eq!(pin.slot.coordinate, pin.coordinate.id(LIMITS).unwrap());
    assert_eq!(
        pin.slot.scope.partition.as_ref().unwrap().as_str(),
        "civil-day:1730592000"
    );
    let revision = &pin.invocation.revision;
    let evidence = || {
        reader
            .read_mapped_window_sink_evidence(&incarnation, revision)
            .unwrap()
    };
    assert_eq!(
        reader
            .read_mapped_window_sink_pin(&incarnation, revision)
            .unwrap(),
        pin
    );
    assert!(
        reader
            .read_mapped_window_sink_pin("other", revision)
            .is_err()
    );
    assert!(
        reader
            .read_mapped_window_sink_pin(&incarnation, &blob_digest(b"other"))
            .is_err()
    );
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    let mut unrelated = plan.roots[0].clone();
    unrelated.id.task = "unrelated".into();
    assert!(matches!(
        writer.submit_after(&unrelated, None, &[]),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(ordinary_inputs::read(&reader.conn).is_err());
    assert_eq!(counts(&reader), (4, 1, true, 0, 0));

    let worker = writer.register_worker("fixture").unwrap();
    let ready = || reader.ready(None, READY_PAGE).unwrap().ready;
    assert_eq!(ready().len(), 3);
    let mut root_completions = Vec::new();
    for (n, root) in plan.roots.iter().enumerate() {
        assert!(!ready().contains(&pin.invocation));
        assert!(
            writer
                .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        let fence = writer
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(n as i64 + 19)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            commit: format!("commit:{}", fence.attempt),
            fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        writer.complete_bundle(&completion, &bundle).unwrap();
        root_completions.push((completion, bundle));
    }
    assert_eq!(ready().as_slice(), std::slice::from_ref(&pin.invocation));
    assert!(
        writer
            .claim(&pin.invocation, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let mut crossed_request = request;
    crossed_request.day_start_local_seconds += 86400;
    let crossed = crossed_request.prepare().unwrap().pin;
    let mut crossed = MappedWindowSinkPin {
        invocation: pin.invocation.clone(),
        ..crossed
    };
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &crossed, &worker, MAX_LEASE_MS)
            .is_err()
    );
    crossed.slot = pin.slot.clone();
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &crossed, &worker, MAX_LEASE_MS)
            .is_err()
    );
    assert!(
        writer
            .claim_mapped_window_sink("other", &pin, &worker, MAX_LEASE_MS)
            .is_err()
    );

    let (parent, parent_bundle) = &root_completions[0];
    writer
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![blob_digest(b"crossed scalar digest"), parent.commit],
        )
        .unwrap();
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
            .is_err()
    );
    writer
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![parent.outcome, parent.commit],
        )
        .unwrap();
    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_claim BEFORE INSERT ON mapped_window_sink_claim
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        writer.claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(counts(&reader), (4, 1, true, 3, 0));
    writer
        .conn
        .execute_batch("DROP TRIGGER fail_claim")
        .unwrap();
    let before = evidence();
    assert_eq!(before.requested_coverage, pin);
    assert!(before.accepted_coverage.is_none());
    eprintln!(
        "before acceptance: {}",
        json!({"requested": before.requested_coverage, "accepted": []})
    );

    let admission = writer
        .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    for (p, (c, _)) in admission.predecessors.iter().zip(&root_completions) {
        assert_eq!(
            (&p.task, &p.commit, &p.outcome),
            (&c.fence.invocation.task, &c.commit, &c.outcome)
        );
    }
    assert_eq!(admission.predecessors.len(), 3);
    assert_eq!(counts(&reader), (4, 1, true, 4, 1));
    assert_eq!(reservation(&reader), (1, false));
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    drop(writer);
    let mut writer = SqliteTaskStore::open(&source).unwrap();
    let cas_path = scratch.path().join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_path)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let values = admission
        .predecessors
        .iter()
        .map(
            |p| match writer.lookup_bundle(&p.commit).unwrap().unwrap().proposal() {
                ProposedOutcome::Succeeded {
                    returned: Some(ReturnValue::Integer(n)),
                    ..
                } => *n,
                _ => panic!("expected retained inline integer"),
            },
        )
        .sum::<i64>();
    let bytes = format!("{values}\n");
    assert_eq!(bytes, "60\n");
    let reference = cas
        .install(bytes.as_bytes(), MAX_OUTPUT_BYTES, deadline)
        .unwrap();
    let make_output = |slot: &ScopedOutputSlot, reference| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage: Coverage::Materialized(reference),
                }],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let output = make_output(&pin.slot, reference.clone());
    let completion = Completion {
        commit: format!("commit:{}", admission.fence.attempt),
        fence: admission.fence,
        status: OutcomeStatus::Succeeded,
        outcome: output.outcome_digest(),
    };
    let accept = |store: &mut SqliteTaskStore, cmd: &Completion, bundle: &ResultBundle| {
        store.complete_local_materializations(cmd, bundle, &cas, MAX_OUTPUT_BYTES * 2, deadline)
    };
    let mut wrong_slot = pin.slot.clone();
    wrong_slot.binding = blob_digest(b"foreign").replacen("sha256:", "asset_binding:sha256:", 1);
    let wrong = make_output(&wrong_slot, reference.clone());
    assert!(
        accept(
            &mut writer,
            &Completion {
                outcome: wrong.outcome_digest(),
                ..completion.clone()
            },
            &wrong
        )
        .is_err()
    );
    let too_big = cas
        .install(
            vec![0; MAX_OUTPUT_BYTES as usize + 1].as_slice(),
            MAX_OUTPUT_BYTES * 2,
            deadline,
        )
        .unwrap();
    let too_big = make_output(&pin.slot, too_big);
    assert!(matches!(
        accept(
            &mut writer,
            &Completion {
                outcome: too_big.outcome_digest(),
                ..completion.clone()
            },
            &too_big
        ),
        Err(CommandError::Artifact(_))
    ));
    assert!(writer.complete(&completion).is_err());

    // The current DATA row still looks like a valid ordinary receipt, but
    // its value has changed since the actual admission.
    let changed_parent = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(-1)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let replace_data = |writer: &SqliteTaskStore, b: &ResultBundle| {
        writer
            .conn
            .execute(
                "UPDATE accepted SET bundle = ?1, digest = ?2 WHERE commit_id = ?3",
                params![b.canonical_bytes(), b.outcome_digest(), parent.commit],
            )
            .unwrap();
    };
    replace_data(&writer, &changed_parent);
    assert!(accept(&mut writer, &completion, &output).is_err());
    replace_data(&writer, parent_bundle);

    // A different valid retained civil request is refused independently of
    // both the predecessor and the still-live original scope.
    let replace_pin = |writer: &SqliteTaskStore, req: &MappedWindowSink| {
        let raw = serde_json::to_vec(&Retained {
            mapped_window_sink_v1: req,
        })
        .unwrap();
        writer
            .conn
            .execute("UPDATE deployment SET ordinary_input_bindings = ?1", [raw])
            .unwrap();
    };
    let pin_trigger: String = writer
        .conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name = 'ordinary_input_bindings_immutable'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    writer
        .conn
        .execute_batch("DROP TRIGGER ordinary_input_bindings_immutable")
        .unwrap();
    replace_pin(&writer, &crossed_request);
    assert!(accept(&mut writer, &completion, &output).is_err());
    let mut original = crossed_request;
    original.day_start_local_seconds -= 86400;
    replace_pin(&writer, &original);
    writer.conn.execute_batch(&pin_trigger).unwrap();
    let different = writer.register_worker("different").unwrap();
    assert!(matches!(
        accept(
            &mut writer,
            &Completion {
                fence: Fence {
                    worker_incarnation: different,
                    ..completion.fence.clone()
                },
                ..completion.clone()
            },
            &output
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let stale_incarnation = Completion {
        fence: Fence {
            deployment: Deployment {
                incarnation: "other".into(),
                namespace: NAMESPACE.into(),
            },
            ..completion.fence.clone()
        },
        ..completion.clone()
    };
    assert!(matches!(
        accept(&mut writer, &stale_incarnation, &output),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    writer
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&completion.fence.attempt],
        )
        .unwrap();
    assert!(matches!(
        accept(&mut writer, &completion, &output),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    writer
        .conn
        .execute(
            "UPDATE attempt SET deadline = ?1 WHERE id = ?2",
            params![admission.lease_until_ms, completion.fence.attempt],
        )
        .unwrap();

    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_accept BEFORE INSERT ON outcome_outbox
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        accept(&mut writer, &completion, &output),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(reservation(&reader), (1, false));
    assert!(reader.lookup(&completion.commit).unwrap().is_none());
    assert_eq!(evidence(), before);
    writer
        .conn
        .execute_batch("DROP TRIGGER fail_accept")
        .unwrap();
    let receipt = accept(&mut writer, &completion, &output).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(reservation(&reader), (1, true));
    assert_eq!(
        reader.lookup_bundle(&completion.commit).unwrap(),
        Some(output.clone())
    );
    assert_eq!(
        cas.read_verified(&reference, MAX_OUTPUT_BYTES, deadline)
            .unwrap(),
        b"60\n"
    );
    std::fs::rename(
        cas_path
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap()),
        scratch.path().join("offline-output"),
    )
    .unwrap();
    assert!(
        cas.read_verified(&reference, MAX_OUTPUT_BYTES, deadline)
            .is_err()
    );
    std::fs::rename(&cas_path, scratch.path().join("offline-cas")).unwrap();
    assert_eq!(accept(&mut writer, &completion, &output).unwrap(), receipt);
    let outbox: i64 = reader
        .conn
        .query_row(
            "SELECT count(*) FROM outcome_outbox WHERE commit_id = ?1",
            [&completion.commit],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(outbox, 1);
    let stopped = SqliteTaskStore::open_read_only(&source).unwrap();
    let after = stopped
        .read_mapped_window_sink_evidence(&incarnation, revision)
        .unwrap();
    assert_eq!(after.requested_coverage, pin);
    let accepted = after.accepted_coverage.as_ref().unwrap();
    assert_eq!(accepted.receipt, receipt);
    assert_eq!(accepted.materialization.artifact, reference);
    assert_eq!(
        accepted.materialization.artifact.blob_digest(),
        blob_digest(b"60\n")
    );
    assert_eq!(accepted.materialization.coordinate, pin.slot.coordinate);
    assert_eq!(accepted.materialization.binding, pin.slot.binding);
    assert_eq!(after, evidence());
    eprintln!(
        "after acceptance: {}",
        json!({"requested_coordinate": after.requested_coverage.slot.coordinate,
        "accepted": {"receipt": accepted.receipt, "coordinate": accepted.materialization.coordinate,
            "binding": accepted.materialization.binding, "id": accepted.materialization.id,
            "artifact": accepted.materialization.artifact.to_value()}, "generation": 1})
    );
    writer.deactivate().unwrap();
    let restored = scratch.path().join("restored.sqlite");
    assert!(SqliteTaskStore::restore_inactive(&source, &restored).is_err());
    assert!(!restored.exists());
    assert!(writer.activate_restored().is_err());
}

fn reservation(store: &SqliteTaskStore) -> (i64, bool) {
    store
        .conn
        .query_row(
            "SELECT generation,released FROM write_reservation",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[test]
fn exact_mixed_bundle_rejects_missing_crossed_and_stale_reports() {
    let scratch = Scratch::new("mapped-window-mixed");
    let source = scratch.path().join("source.sqlite");
    let mut writer = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&source).unwrap();
    let incarnation = reader.deployment().incarnation.clone();
    let request = MappedWindowMixedSink {
        civil: request(),
        unpartitioned_asset: "summary:total".into(),
    };
    let plan = request.prepare().unwrap();
    let pin = writer.submit_mapped_window_mixed_sink(&request).unwrap();
    // v2 envelope and ordered scoped contract from the admitted encoding.
    assert_eq!(
        pin.invocation.revision,
        "sha256:5ba94ad78c38d77c90911c1ee03da2c281407930d1340e2c961c22b3ec21187f"
    );
    assert_eq!(
        pin.output_contract,
        "sha256:0cb6693ebb0260066771e0a70bf4aae5f98cd9601b2eb48f6d65573e3d850afc"
    );
    assert_eq!(counts(&reader), (4, 2, true, 0, 0));
    assert_ne!(
        pin.invocation.revision,
        request.civil.requested_pin().unwrap().invocation.revision
    );
    let sibling = pin.mixed.as_ref().unwrap();
    assert!(sibling.coordinate.partition.is_none() && sibling.slot.scope.partition.is_none());
    let worker = writer.register_worker("worker").unwrap();
    let mut receipts = Vec::new();
    for root in &plan.roots {
        let admission = writer
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap();
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            commit: format!("commit:{}", admission.fence.attempt),
            fence: admission.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        receipts.push(
            writer
                .complete_bundle(&completion, &bundle)
                .unwrap()
                .completion,
        );
    }
    assert!(
        writer
            .claim(&pin.invocation, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let mut crossed = request.requested_pin().unwrap();
    crossed.mixed.as_mut().unwrap().unpartitioned_asset = "other:total".into();
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &crossed, &worker, MAX_LEASE_MS)
            .is_err()
    );
    let claim = writer
        .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(reservation(&reader), (1, false));
    assert_eq!(claim.predecessors.len(), receipts.len());
    for (data, completion) in claim.predecessors.iter().zip(&receipts) {
        assert_eq!(data.task, completion.fence.invocation.task);
        assert_eq!(data.commit, completion.commit);
        assert_eq!(data.outcome, completion.outcome);
    }
    let cas_path = scratch.path().join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_path)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let output = |slot: &ScopedOutputSlot, bytes: &[u8]| OutputEvidence {
        coordinate: slot.coordinate.clone(),
        binding: slot.binding.clone(),
        coverage: Coverage::Materialized(cas.install(bytes, MAX_OUTPUT_BYTES, deadline).unwrap()),
    };
    let day = output(&pin.slot, b"day");
    let whole = output(&sibling.slot, b"whole");
    let bundle = |outputs| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .unwrap()
    };
    let exact = bundle(vec![day.clone(), whole.clone()]);
    let commit = format!("commit:{}", claim.fence.attempt);
    let complete = |writer: &mut SqliteTaskStore, bundle: &ResultBundle, fence: Fence| {
        writer.complete_local_materializations(
            &Completion {
                commit: commit.clone(),
                fence,
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            bundle,
            &cas,
            MAX_OUTPUT_BYTES,
            deadline,
        )
    };
    let stale = Fence {
        worker_incarnation: writer.register_worker("other").unwrap(),
        ..claim.fence.clone()
    };
    assert!(matches!(
        complete(&mut writer, &exact, stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    for partial in [
        bundle(vec![day.clone()]),
        bundle(vec![whole.clone()]),
        bundle(vec![
            day.clone(),
            OutputEvidence {
                binding: day.binding.clone(),
                ..whole.clone()
            },
        ]),
    ] {
        assert!(complete(&mut writer, &partial, claim.fence.clone()).is_err());
    }
    let evidence = || {
        reader
            .read_mapped_window_sink_evidence(&incarnation, &pin.invocation.revision)
            .unwrap()
    };
    let before = evidence();
    assert_eq!(before.requested_coverage, pin);
    assert!(before.accepted_coverage.is_none());
    assert_eq!(reservation(&reader), (1, false));
    assert_eq!(counts(&reader), (4, 2, true, 4, 1));
    assert!(
        writer
            .claim_mapped_window_sink(&incarnation, &pin, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let receipt = complete(&mut writer, &exact, claim.fence.clone()).unwrap();
    std::fs::rename(cas_path, scratch.path().join("offline-cas")).unwrap();
    assert_eq!(complete(&mut writer, &exact, claim.fence).unwrap(), receipt);
    let after = evidence();
    assert_eq!(after.inputs, before.inputs);
    assert_eq!(after.requested_coverage, before.requested_coverage);
    let accepted = after.accepted_coverage.unwrap();
    assert_eq!(accepted.receipt, receipt);
    assert_eq!(accepted.materialization.coordinate, day.coordinate);
    assert_eq!(accepted.unpartitioned.unwrap().coordinate, whole.coordinate);
    assert_eq!(reservation(&reader), (1, true));
}

#[test]
fn crossed_coordinates_and_generic_sliced_admission_stay_closed() {
    let scratch = Scratch::new("mapped-window-sink-crossed");
    let mut writer =
        SqliteTaskStore::initialize(&scratch.path().join("source"), NAMESPACE).unwrap();
    let mut request = request();
    let original = request.prepare().unwrap();
    let protection = ProtectedAdmission::new(
        OperationBinding {
            namespace: StableKey::new(NAMESPACE).unwrap(),
            operation: StableKey::new("original").unwrap(),
        },
        &[],
        original.writes.clone(),
    )
    .unwrap();
    assert!(matches!(
        writer.submit_protected_materialized_outputs(
            &original.sink,
            &original.contract,
            &protection
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        writer.submit_materialized_outputs(&original.sink, &original.contract),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    request.day_start_local_seconds += 86400;
    let next = request.prepare().unwrap();
    assert_ne!(next.pin.slot.coordinate, original.pin.slot.coordinate);
    assert_ne!(
        next.pin.slot.scope.partition,
        original.pin.slot.scope.partition
    );
    request.day_start_local_seconds -= 86400;
    request.window_pin = blob_digest(b"new window same day");
    let moved = request.prepare().unwrap();
    assert_eq!(moved.pin.slot.coordinate, original.pin.slot.coordinate);
    assert_eq!(moved.pin.slot.scope, original.pin.slot.scope);
    assert_ne!(moved.pin.slot.binding, original.pin.slot.binding);
    request.day_start_local_seconds += 1;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    request.day_start_local_seconds = 1730592000 + 40 * 86400;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    request.day_start_local_seconds = 1730592000;
    request.horizon_end_utc = 1730696399;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    assert_eq!(counts(&writer), (0, 0, false, 0, 0));
}

const NOV_5: i64 = 1730764800;

fn two_day_request() -> MappedWindowTwoDaySink {
    MappedWindowTwoDaySink {
        civil: request(),
        second_day_start_local_seconds: NOV_5,
        further_day_start_local_seconds: vec![],
        unpartitioned_asset: "summary:total".into(),
    }
}

const NOV_1: i64 = 1730419200;
const NOV_4: i64 = 1730678400;
const NOV_30: i64 = 1732924800;

/// Nov 1, 3 (25 hours), 4, 5 and 30 of the civil asset plus the sibling.
fn several_day_request() -> MappedWindowTwoDaySink {
    MappedWindowTwoDaySink {
        civil: MappedWindowSink {
            day_start_local_seconds: NOV_1,
            ..request()
        },
        second_day_start_local_seconds: 1730592000,
        further_day_start_local_seconds: vec![NOV_4, NOV_5, NOV_30],
        unpartitioned_asset: "summary:total".into(),
    }
}

#[test]
fn two_day_plan_requires_two_ordered_proven_days_and_one_distinct_whole_asset() {
    let scratch = Scratch::new("mapped-window-invalid-two-day");
    let mut writer = SqliteTaskStore::initialize(&scratch.path().join("db"), NAMESPACE).unwrap();
    let mut v3 = two_day_request();
    for invalid_date in [
        v3.civil.day_start_local_seconds,
        v3.civil.day_start_local_seconds - 86400,
        NOV_5 + 1,
        NOV_5 + 30 * 86400,
    ] {
        v3.second_day_start_local_seconds = invalid_date;
        assert!(writer.submit_mapped_window_two_day_sink(&v3).is_err());
    }
    v3.second_day_start_local_seconds = NOV_5;
    v3.civil.horizon_end_utc = 1730869199;
    assert!(writer.submit_mapped_window_two_day_sink(&v3).is_err());
    v3 = two_day_request();
    v3.unpartitioned_asset = v3.civil.asset.clone();
    assert!(writer.submit_mapped_window_two_day_sink(&v3).is_err());
    v3 = two_day_request();
    v3.civil.exact_input_pin = None;
    assert!(writer.submit_mapped_window_two_day_sink(&v3).is_err());
    assert_eq!(counts(&writer), (0, 0, false, 0, 0));
}

struct TwoDayFixture {
    scratch: Scratch,
    writer: SqliteTaskStore,
    reader: SqliteTaskStore,
    worker: String,
    pin: MappedWindowTwoDayPin,
    data: BTreeMap<String, Option<Completion>>,
    cas: LocalArtifacts,
    deadline: std::time::Instant,
}

impl TwoDayFixture {
    fn new(label: &str) -> Self {
        Self::with(label, &two_day_request())
    }

    fn with(label: &str, request: &MappedWindowTwoDaySink) -> Self {
        let scratch = Scratch::new(label);
        let source = scratch.path().join("db");
        let mut writer = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
        let reader = SqliteTaskStore::open_read_only(&source).unwrap();
        let pin = writer.submit_mapped_window_two_day_sink(request).unwrap();
        assert_eq!(counts(&reader), (4, pin.days.len() as i64 + 1, true, 0, 0));
        let worker = writer.register_worker("v3_worker").unwrap();
        let mut data = BTreeMap::new();
        for (name, producer) in &pin.inputs {
            assert!(
                writer
                    .claim_mapped_window_two_day_sink(
                        &reader.deployment.incarnation,
                        &pin,
                        &worker,
                        MAX_LEASE_MS,
                    )
                    .unwrap()
                    .is_none()
            );
            let invocation = InvocationId {
                task: producer.clone(),
                ..pin.invocation.clone()
            };
            let fence = writer
                .claim(&invocation, &worker, MAX_LEASE_MS)
                .unwrap()
                .unwrap()
                .fence;
            let bundle = ResultBundle::new(
                NAMESPACE,
                ProposedOutcome::Succeeded {
                    returned: Some(ReturnValue::Integer(data.len() as i64 + 1)),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .unwrap();
            let completion = Completion {
                commit: format!("commit:{}", fence.attempt),
                fence,
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            };
            assert_eq!(
                writer
                    .complete_bundle(&completion, &bundle)
                    .unwrap()
                    .completion,
                completion
            );
            data.insert(name.clone(), Some(completion));
        }
        let cas_path = scratch.path().join("cas");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&cas_path)
            .unwrap();
        let cas = LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
        Self {
            scratch,
            writer,
            reader,
            worker,
            pin,
            data,
            cas,
            deadline: std::time::Instant::now() + Duration::from_secs(60),
        }
    }

    fn claim(&mut self) -> Option<Admission> {
        self.writer
            .claim_mapped_window_two_day_sink(
                &self.reader.deployment.incarnation,
                &self.pin,
                &self.worker,
                MAX_LEASE_MS,
            )
            .unwrap()
    }

    fn evidence(&self) -> MappedWindowTwoDayEvidence {
        self.reader
            .read_mapped_window_two_day_sink_evidence(
                &self.reader.deployment.incarnation,
                &self.pin.invocation.revision,
            )
            .unwrap()
    }

    fn outputs(&self) -> [OutputEvidence; 3] {
        let output = |slot: &ScopedOutputSlot, bytes: &[u8]| OutputEvidence {
            coordinate: slot.coordinate.clone(),
            binding: slot.binding.clone(),
            coverage: Coverage::Materialized(
                self.cas
                    .install(bytes, MAX_OUTPUT_BYTES, self.deadline)
                    .unwrap(),
            ),
        };
        [
            output(&self.pin.days[0].slot, b"Nov 3, 25 hours"),
            output(&self.pin.days[1].slot, b"Nov 5, 24 hours"),
            output(&self.pin.unpartitioned_slot, b"unpartitioned summary"),
        ]
    }

    fn complete(&mut self, fence: &Fence, bundle: &ResultBundle) -> Result<Receipt> {
        self.writer.complete_local_materializations(
            &Completion {
                commit: format!("commit:{}", fence.attempt),
                fence: fence.clone(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            bundle,
            &self.cas,
            MAX_OUTPUT_BYTES,
            self.deadline,
        )
    }

    fn settlement_counts(&self) -> (i64, i64, i64, i64) {
        let id = &self.pin.invocation;
        self.reader
            .conn
            .query_row(
                "SELECT
                (SELECT count(*) FROM accepted WHERE (run,revision,task) = (?1,?2,?3)),
                (SELECT count(*) FROM outcome_outbox JOIN accepted USING (commit_id)
                    WHERE (run,revision,task) = (?1,?2,?3)),
                (SELECT count(*) FROM mapped_window_sink_claim),
                (SELECT count(*) FROM deliberate_repeat)",
                params![id.run, id.revision, id.task],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap()
    }
}

fn three_slot_bundle(
    outputs: Vec<OutputEvidence>,
) -> std::result::Result<ResultBundle, flow_model::Error> {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks: vec![],
        },
    )
}

#[test]
fn two_day_bundle_uses_one_original_fence_and_reads_exact_days_without_cas() {
    let mut f = TwoDayFixture::new("mapped-window-two-day");
    let before = f.evidence();
    assert_eq!(before.requested_coverage, f.pin);
    assert!(before.accepted_coverage.is_none());
    assert_eq!(before.inputs, f.data);

    let [first, second] = f.pin.days.as_slice() else {
        panic!("v3 two-day pin has exactly two days");
    };
    for (day, start) in [(first, 1730592000), (second, NOV_5)] {
        assert_eq!(day.day_start_local_seconds, start);
        let partition = day.coordinate.partition.as_ref().unwrap();
        assert_eq!(
            partition.values["day_start_local"],
            json!({"tag": "int", "decimal": start.to_string()})
        );
        assert_eq!(day.slot.coordinate, day.coordinate.id(LIMITS).unwrap());
        assert_eq!(
            day.slot.scope.partition.as_ref().unwrap().as_str(),
            format!("civil-day:{start}")
        );
    }
    assert_eq!(first.slot.scope.asset, second.slot.scope.asset);
    assert_ne!(first.slot.coordinate, second.slot.coordinate);
    assert_ne!(first.slot.binding, second.slot.binding);
    assert_eq!(
        first.utc_intervals.last().unwrap().end_utc - first.utc_intervals[0].start_utc,
        25 * 3600
    );
    assert_eq!(
        second.utc_intervals,
        [OffsetInterval {
            start_utc: 1730782800,
            end_utc: 1730869200,
            offset_seconds: -18000,
        }]
    );
    assert!(f.pin.unpartitioned_coordinate.partition.is_none());
    assert!(f.pin.unpartitioned_slot.scope.partition.is_none());
    assert_ne!(first.slot.scope.asset, f.pin.unpartitioned_slot.scope.asset);

    let incarnation = f.reader.deployment.incarnation.clone();
    let revision = f.pin.invocation.revision.clone();
    assert_eq!(
        f.reader
            .read_mapped_window_two_day_sink_pin(&incarnation, &revision)
            .unwrap(),
        f.pin
    );
    assert!(
        f.reader
            .read_mapped_window_sink_pin(&incarnation, &revision)
            .is_err()
    );
    assert!(
        f.reader
            .read_mapped_window_sink_evidence(&incarnation, &revision)
            .is_err()
    );
    let retained = two_day_request().prepare().unwrap();
    assert!(
        f.writer
            .claim_mapped_window_sink(&incarnation, &retained.pin, &f.worker, MAX_LEASE_MS,)
            .is_err()
    );
    assert!(
        f.writer
            .claim(&f.pin.invocation, &f.worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let mut crossed = two_day_request().requested_pin().unwrap();
    crossed.days.swap(0, 1);
    assert!(
        f.writer
            .claim_mapped_window_two_day_sink(&incarnation, &crossed, &f.worker, MAX_LEASE_MS,)
            .is_err()
    );
    assert!(
        f.reader
            .mapped_window_two_day_sink_has_work(&f.pin)
            .unwrap()
    );

    let admission = f.claim().unwrap();
    assert_eq!(admission.fence.epoch, 1);
    assert_eq!(admission.predecessors.len(), f.data.len());
    for input in f.data.values().flatten() {
        assert!(admission.predecessors.iter().any(|receipt| {
            receipt.task == input.fence.invocation.task
                && receipt.commit == input.commit
                && receipt.outcome == input.outcome
        }));
    }
    assert_eq!(reservation(&f.reader), (1, false));
    assert_eq!(f.settlement_counts(), (0, 0, 1, 0));
    let [first, second, whole] = f.outputs();
    let exact = three_slot_bundle(vec![whole.clone(), second.clone(), first.clone()]).unwrap();
    assert!(
        f.writer
            .complete_bundle(
                &Completion {
                    commit: format!("commit:{}", admission.fence.attempt),
                    fence: admission.fence.clone(),
                    status: OutcomeStatus::Succeeded,
                    outcome: exact.outcome_digest(),
                },
                &exact,
            )
            .is_err()
    );
    assert_eq!(
        three_slot_bundle(vec![first.clone(), first.clone(), whole.clone()]).unwrap_err(),
        flow_model::Error("DUPLICATE_RESULT_EVIDENCE")
    );
    for missing in [
        vec![second.clone(), whole.clone()],
        vec![first.clone(), whole.clone()],
        vec![first.clone(), second.clone()],
    ] {
        assert!(
            f.complete(&admission.fence, &three_slot_bundle(missing).unwrap())
                .is_err()
        );
    }
    let crossed = three_slot_bundle(vec![
        OutputEvidence {
            binding: second.binding.clone(),
            ..first.clone()
        },
        OutputEvidence {
            binding: first.binding.clone(),
            ..second.clone()
        },
        whole.clone(),
    ])
    .unwrap();
    assert!(f.complete(&admission.fence, &crossed).is_err());
    let v2 = MappedWindowMixedSink {
        civil: request(),
        unpartitioned_asset: "summary:total".into(),
    }
    .requested_pin()
    .unwrap();
    let relabelled = three_slot_bundle(vec![
        OutputEvidence {
            binding: v2.slot.binding,
            ..first.clone()
        },
        second.clone(),
        whole.clone(),
    ])
    .unwrap();
    assert!(f.complete(&admission.fence, &relabelled).is_err());
    let stale = Fence {
        worker_incarnation: f.writer.register_worker("stale_worker").unwrap(),
        ..admission.fence.clone()
    };
    assert!(matches!(
        f.complete(&stale, &exact),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(f.evidence(), before);
    assert_eq!(f.settlement_counts(), (0, 0, 1, 0));
    assert_eq!(counts(&f.reader), (4, 3, true, 4, 1));
    assert!(f.claim().is_none());
    eprintln!(
        "v3 pending: {}",
        json!({
            "requested_coverage": before.requested_coverage, "accepted_coverage": [],
            "data_receipts": before.inputs, "fence": admission.fence, "generation": 1,
            "rejected": ["missing each slot", "duplicate coordinate", "crossed day bindings", "legacy relabel", "stale worker"]
        })
    );

    let receipt = f.complete(&admission.fence, &exact).unwrap();
    assert_eq!(receipt.completion.fence, admission.fence);
    assert_eq!(f.settlement_counts(), (1, 1, 1, 0));
    assert_eq!(reservation(&f.reader), (1, true));
    assert!(
        !f.reader
            .mapped_window_two_day_sink_has_work(&f.pin)
            .unwrap()
    );
    assert!(f.claim().is_none());
    std::fs::rename(
        f.scratch.path().join("cas"),
        f.scratch.path().join("offline-cas"),
    )
    .unwrap();
    assert_eq!(f.complete(&admission.fence, &exact).unwrap(), receipt);
    let swapped_bytes = three_slot_bundle(vec![
        OutputEvidence {
            coverage: second.coverage.clone(),
            ..first.clone()
        },
        OutputEvidence {
            coverage: first.coverage.clone(),
            ..second.clone()
        },
        whole.clone(),
    ])
    .unwrap();
    assert!(f.complete(&admission.fence, &swapped_bytes).is_err());
    drop(f.writer);
    let after = f
        .reader
        .read_mapped_window_two_day_sink_evidence(&incarnation, &revision)
        .unwrap();
    assert_eq!(after.requested_coverage, before.requested_coverage);
    assert_eq!(after.inputs, before.inputs);
    let accepted = after.accepted_coverage.unwrap();
    assert_eq!(accepted.receipt, receipt);
    let rows = [
        &accepted.days[0],
        &accepted.days[1],
        &accepted.unpartitioned,
    ];
    for (row, output) in rows.into_iter().zip([first, second, whole]) {
        assert_eq!(row.commit, receipt.completion.commit);
        assert_eq!(row.coordinate, output.coordinate);
        assert_eq!(row.binding, output.binding);
        assert_eq!(
            Coverage::Materialized(row.artifact.clone()),
            output.coverage
        );
    }
    assert_eq!(
        rows.iter()
            .map(|row| &row.id)
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    assert_eq!(
        rows.iter()
            .map(|row| row.artifact.blob_digest())
            .collect::<BTreeSet<_>>()
            .len(),
        3
    );
    eprintln!(
        "v3 settled: {}",
        json!({
            "accepted_receipt": receipt, "generation": 1, "reservation_released": true,
            "accepted_coverage": rows.map(|row| json!({
                "coordinate": row.coordinate, "binding": row.binding,
                "materialization_id": row.id, "artifact": row.artifact.to_value(),
            })),
        })
    );
}

#[test]
fn incomplete_two_day_report_expires_into_the_original_hold_without_repeat() {
    let mut f = TwoDayFixture::new("mapped-window-two-day-hold");
    let admission = f.claim().unwrap();
    let [first, second, whole] = f.outputs();
    let incomplete = three_slot_bundle(vec![first.clone(), whole.clone()]).unwrap();
    assert!(f.complete(&admission.fence, &incomplete).is_err());
    f.writer
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&admission.fence.attempt],
        )
        .unwrap();
    let exact = three_slot_bundle(vec![first, second, whole]).unwrap();
    assert!(matches!(
        f.complete(&admission.fence, &exact),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        f.writer.recover_expired(&f.pin.invocation).unwrap(),
        Recovery::Held
    );
    assert_eq!(
        f.writer.recover_expired(&f.pin.invocation).unwrap(),
        Recovery::Held
    );
    let hold = f.reader.inspect_hold(&f.pin.invocation).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, admission.fence.attempt);
    assert_eq!(hold.summary.generation, 1);
    assert_eq!(hold.writes.scopes().len(), 3);
    assert!(f.claim().is_none());
    assert!(
        !f.reader
            .mapped_window_two_day_sink_has_work(&f.pin)
            .unwrap()
    );
    assert_eq!(counts(&f.reader), (4, 3, true, 4, 1));
    assert_eq!(f.settlement_counts(), (0, 0, 1, 0));
    assert_eq!(reservation(&f.reader), (1, false));
    assert!(f.evidence().accepted_coverage.is_none());
    eprintln!(
        "v3 held: {}",
        json!({
            "fence": admission.fence, "generation": hold.summary.generation,
            "held_scopes": 3, "accepted_coverage": [], "new_claim": false,
        })
    );
}

#[test]
fn several_day_plan_keeps_the_two_day_encoding_and_refuses_unordered_days() {
    // An empty extension is omitted, so a two-day request keeps its exact
    // retained envelope and native plan revision.
    let two_day = two_day_request();
    let encoded = serde_json::to_string(&two_day).unwrap();
    assert!(!encoded.contains("further_day_start_local_seconds"));
    let parsed: MappedWindowTwoDaySink = serde_json::from_str(&encoded).unwrap();
    assert_eq!(
        parsed.requested_pin().unwrap(),
        two_day.requested_pin().unwrap()
    );

    let scratch = Scratch::new("mapped-window-invalid-several-day");
    let mut writer = SqliteTaskStore::initialize(&scratch.path().join("db"), NAMESPACE).unwrap();
    for further in [
        vec![NOV_5, NOV_4],                           // out of order
        vec![NOV_4, NOV_4],                           // duplicate
        vec![1730592000],                             // repeats the second day
        vec![NOV_4, NOV_4 + 3600],                    // not a local midnight
        vec![NOV_4, NOV_30 + 86400],                  // December, outside the month
        (1..40).map(|n| NOV_5 + n * 86400).collect(), // more days than a month
    ] {
        let mut v3 = several_day_request();
        v3.further_day_start_local_seconds = further;
        assert!(v3.requested_pin().is_err());
        assert!(writer.submit_mapped_window_two_day_sink(&v3).is_err());
    }
    assert_eq!(counts(&writer), (0, 0, false, 0, 0));
}

#[test]
fn several_day_bundle_requires_every_requested_day_and_reads_them_in_order() {
    let request = several_day_request();
    let mut f = TwoDayFixture::with("mapped-window-several-day", &request);
    let starts = [NOV_1, 1730592000, NOV_4, NOV_5, NOV_30];
    assert_eq!(
        f.pin
            .days
            .iter()
            .map(|day| day.day_start_local_seconds)
            .collect::<Vec<_>>(),
        starts
    );
    let hours: Vec<i64> = f
        .pin
        .days
        .iter()
        .map(|day| {
            (day.utc_intervals.last().unwrap().end_utc - day.utc_intervals[0].start_utc) / 3600
        })
        .collect();
    assert_eq!(hours, [24, 25, 24, 24, 24]);
    for (day, start) in f.pin.days.iter().zip(starts) {
        assert_eq!(day.slot.scope.asset, f.pin.days[0].slot.scope.asset);
        assert_eq!(
            day.slot.scope.partition.as_ref().unwrap().as_str(),
            format!("civil-day:{start}")
        );
    }
    // Each day keeps the coordinate and logical slice it has in a two-day plan.
    let two_day = two_day_request().requested_pin().unwrap();
    assert_eq!(f.pin.days[1].coordinate, two_day.days[0].coordinate);
    assert_eq!(f.pin.days[3].slot.scope, two_day.days[1].slot.scope);
    assert_ne!(f.pin.days[3].slot.binding, two_day.days[1].slot.binding);

    let before = f.evidence();
    assert_eq!(before.requested_coverage, f.pin);
    assert!(before.accepted_coverage.is_none());
    let admission = f.claim().unwrap();
    let outputs: Vec<OutputEvidence> = f
        .pin
        .days
        .iter()
        .map(|day| &day.slot)
        .chain([&f.pin.unpartitioned_slot])
        .enumerate()
        .map(|(index, slot)| OutputEvidence {
            coordinate: slot.coordinate.clone(),
            binding: slot.binding.clone(),
            coverage: Coverage::Materialized(
                f.cas
                    .install(
                        format!("slot {index}").as_bytes(),
                        MAX_OUTPUT_BYTES,
                        f.deadline,
                    )
                    .unwrap(),
            ),
        })
        .collect();
    // A successful report of only some requested days is not acceptance.
    for skipped in 0..outputs.len() {
        let mut partial = outputs.clone();
        partial.remove(skipped);
        assert!(
            f.complete(&admission.fence, &three_slot_bundle(partial).unwrap())
                .is_err()
        );
    }
    assert_eq!(f.evidence(), before);
    assert_eq!(f.settlement_counts(), (0, 0, 1, 0));

    let mut reversed = outputs.clone();
    reversed.reverse();
    let receipt = f
        .complete(&admission.fence, &three_slot_bundle(reversed).unwrap())
        .unwrap();
    let after = f.evidence();
    assert_eq!(after.requested_coverage, before.requested_coverage);
    let accepted = after.accepted_coverage.unwrap();
    assert_eq!(accepted.receipt, receipt);
    assert_eq!(accepted.days.len(), starts.len());
    for (row, output) in accepted
        .days
        .iter()
        .chain([&accepted.unpartitioned])
        .zip(&outputs)
    {
        assert_eq!(row.commit, receipt.completion.commit);
        assert_eq!(
            (&row.coordinate, &row.binding),
            (&output.coordinate, &output.binding)
        );
        assert_eq!(
            Coverage::Materialized(row.artifact.clone()),
            output.coverage
        );
    }
    assert_eq!(reservation(&f.reader), (1, true));
}
