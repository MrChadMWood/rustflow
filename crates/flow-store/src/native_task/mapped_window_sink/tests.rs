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
    let ready = || reader.ready(None, MAX_TASKS).unwrap().ready;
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
