//! End-to-end consumer of the checked stopped prepared-Python source fixture.

use super::*;
use custody::{Custody, Disposition};
use flow_model::native_task::Rejection;

#[test]
#[ignore = "requires the stopped workspaces from event_time_freshness_journey.py"]
fn native_freshness_attachment_survives_uncertain_reply() {
    let fixtures = std::path::PathBuf::from(std::env::var_os("FRESHNESS_RUN").unwrap());
    let selectors: Value =
        serde_json::from_slice(&fs::read(fixtures.join("native-source-selectors.json")).unwrap())
            .unwrap();
    let source_path = fixtures.join("qualified/workspace");
    let selected = &selectors["accepted"];
    let prefix = SourcePrefix::reopen(&source_path, selected)
        .unwrap()
        .unwrap();
    let coverage =
        CoverageRequest::parse(&selected["coverage"], crate::storage_format::limits()).unwrap();
    let source = SourceRef::from_authenticated(coverage, &prefix).unwrap();

    let scratch = Scratch::new("native-freshness-acceptance");
    let root = scratch.path();
    let directory = |name: &str| {
        let path = root.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    };
    let db = root.join("native.sqlite");
    let open = |read_only| SqliteTaskStore::open_freshness_fixture(&db, read_only).unwrap();
    let mut writer = SqliteTaskStore::initialize_freshness_fixture(&db, WS).unwrap();
    let worker = writer.register_worker("freshness-producer").unwrap();
    let cas_dir = directory("cas");
    let cas = LocalArtifacts::initialize(&cas_dir, WS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let slot = EmptyOutputSlot {
        coordinate: COORDINATE.into(),
        binding: format!("asset_binding:{}", blob_digest(b"covered")),
        asset: "covered".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let ordinary_bundle = |payload: &[u8]| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: slot.binding.clone(),
                    coordinate: slot.coordinate.clone(),
                    coverage: Coverage::Materialized(
                        cas.install(payload, 2048, deadline()).unwrap(),
                    ),
                }],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let bundle = ordinary_bundle(b"ordinary payload");
    let other_bundle = ordinary_bundle(b"substituted payload");
    let submit = |writer: &mut SqliteTaskStore, commit: &str| {
        let invocation = Invocation {
            id: InvocationId {
                run: "freshness".into(),
                revision: "ordinary-r1".into(),
                task: commit.into(),
            },
            definition: blob_digest(b"ordinary producer"),
            inputs: blob_digest(b"ordinary inputs"),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        writer
            .submit_materialized_outputs(&invocation, &contract)
            .unwrap();
        invocation.id
    };
    let claim = |writer: &mut SqliteTaskStore, id: &InvocationId, commit: &str| Completion {
        fence: writer.claim(id, &worker, 60_000).unwrap().unwrap().fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    // Source selectors were authenticated above. Policy is independently
    // pinned here, not inferred from the source's verdict or worker output.
    let stage = |cmd: &Completion, output: &NativeMaterialization, hold_root, evaluated_at| {
        let policy_bytes = encode(&Policy {
            format: POLICY.into(),
            deployment: cmd.fence.deployment.clone(),
            producer: cmd.fence.invocation.clone(),
            coordinate: slot.coordinate.clone(),
            binding: slot.binding.clone(),
            snapshot: SNAPSHOT.into(),
            observed_at: OBSERVED_AT,
            required_before: REQUIRED_BEFORE,
            expires_at: EXPIRES_AT,
            evaluated_at,
        })
        .unwrap();
        let digest = blob_digest(&policy_bytes);
        let reference = Reference {
            format: REFERENCE.into(),
            accepted: cmd.clone(),
            coordinate: output.coordinate.clone(),
            binding: output.binding.clone(),
            subject: output.check_subject(),
            source: source.clone(),
            policy_digest: digest.clone(),
        };
        (
            Custody::stage(
                hold_root,
                &db,
                &source_path,
                &encode(&reference).unwrap(),
                &policy_bytes,
                output,
            )
            .unwrap(),
            digest,
        )
    };
    let original_id = submit(&mut writer, "attached");
    let cmd = claim(&mut writer, &original_id, "attached");
    let ordinary_id = submit(&mut writer, "ordinary");
    let original_output =
        NativeMaterialization::from_accepted_bundle(&cmd.commit, &bundle).remove(0);
    let original_root = directory("original-holds");
    let (staged, policy_pin) = stage(&cmd, &original_output, &original_root, EVALUATED_AT);
    let prepare = || {
        staged
            .prepare_native(&policy_pin, &original_output)
            .unwrap()
    };
    let commitment = staged.attachment().unwrap().commitment().to_owned();
    assert!(matches!(
        staged.prepare_native(&blob_digest(b"another policy"), &original_output),
        Err(NOT_BOUND)
    ));
    let mut wrong_output = original_output.clone();
    wrong_output.id = format!("materialization:{}", blob_digest(b"other output"));
    assert!(matches!(
        staged.prepare_native(&policy_pin, &wrong_output),
        Err(NOT_BOUND)
    ));
    let prepared = prepare();
    let reopen = || Custody::open(&original_root, &db, &cmd.fence.deployment, &cmd.commit).unwrap();
    assert_eq!(reopen().reconcile_native(), Ok(Disposition::Retain));
    let conflict = |reply| matches!(reply, Err(CommandError::Rejected(Rejection::Conflict)));
    assert!(conflict(writer.replay_freshness(
        &cmd,
        &bundle,
        prepared.attachment()
    )));
    let mut wrong_fence = cmd.clone();
    wrong_fence.fence.worker_incarnation.push_str("-other");
    assert!(conflict(writer.complete_freshness(
        &wrong_fence,
        &bundle,
        &prepared,
        &cas,
        2048,
        deadline()
    )));
    // Even a checked attachment tied to this wrong Completion does not
    // authorize it: the native active fence must match the original attempt.
    let wrong_root = directory("wrong-fence-holds");
    let (wrong, wrong_pin) = stage(&wrong_fence, &original_output, &wrong_root, EVALUATED_AT);
    let wrong_prepared = wrong.prepare_native(&wrong_pin, &original_output).unwrap();
    assert!(matches!(
        writer.complete_freshness(
            &wrong_fence,
            &bundle,
            &wrong_prepared,
            &cas,
            2048,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    writer.inject_freshness_rollback().unwrap();
    let attempted = writer.complete_freshness(&cmd, &bundle, &prepared, &cas, 2048, deadline());
    assert!(matches!(
        attempted,
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(ref message))))
            if message == "freshness fixture: after accepted insert"
    ));
    drop(writer); // TEMP failure injection is gone, leaving exact format 76.
    let reader = open(true);
    assert!(reader.lookup(&cmd.commit).unwrap().is_none());
    assert!(reader.lookup_freshness(&cmd.commit).unwrap().is_none());
    assert!(reader.pending_outcomes(2).unwrap().is_empty());
    assert_eq!(reopen().reconcile_native(), Ok(Disposition::Retain));
    let expected = object!({"status":"FRESH","reaches_horizon":true});
    assert_eq!(reopen().reopen(&original_output), Ok(expected.clone()));
    drop(reader);

    let mut writer = open(false);
    assert!(writer.reserve_history(1).unwrap().is_none());
    writer.renew(&cmd.fence, 60_000).unwrap(); // no durable terminal transition
    assert!(
        writer
            .claim(&ordinary_id, &worker, 60_000)
            .unwrap()
            .is_none()
    ); // no reservation release
    let complete = |writer: &mut SqliteTaskStore, prepared: &Prepared| {
        writer.complete_freshness(&cmd, &bundle, prepared, &cas, 2048, deadline())
    };
    // Withhold the reply (including all receipt/attachment data) from
    // recovery. The only recovery inputs are owner roots and original key.
    drop(complete(&mut writer, &prepared).unwrap());
    drop(prepared);
    drop(writer);
    let reader = open(true);
    let attached = reader.lookup_freshness(&cmd.commit).unwrap().unwrap();
    assert_eq!(attached.receipt.completion, cmd);
    assert_eq!(attached.attachment.commitment(), commitment);
    assert_eq!(attached.output, original_output);
    assert_eq!(reader.pending_outcomes(2).unwrap(), [cmd.commit.as_str()]);
    assert_eq!(reopen().reconcile_native(), Ok(Disposition::Transfer));
    assert_eq!(reopen().reopen(&attached.output), Ok(expected.clone()));
    assert_eq!(
        fs::read_dir(original_root.join("receiver"))
            .unwrap()
            .count(),
        0
    );

    let mut writer = open(false);
    assert!(matches!(
        writer.renew(&cmd.fence, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let archive_dir = directory("archive");
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let batch = writer.reserve_history(1).unwrap().unwrap();
    assert_eq!(batch.events.len(), 1);
    let event = &batch.events[0];
    assert_eq!(event.event_id, cmd.commit);
    assert_eq!(event.invocation, cmd.fence.invocation);
    assert_eq!(event.epoch, cmd.fence.epoch);
    assert_eq!(event.outcome_digest, cmd.outcome);
    assert!(event.succeeded);
    writer
        .acknowledge_history(&archive.publish(&batch).unwrap())
        .unwrap();
    let pins = archive.read_batch_references(&batch).unwrap().unwrap();

    // An independently authenticated different policy is not replay of the
    // same Completion, even though it changes only evidence identity.
    let changed_root = directory("changed-holds");
    let (changed, changed_pin) = stage(&cmd, &original_output, &changed_root, EXPIRES_AT);
    let alternate = changed
        .prepare_native(&changed_pin, &original_output)
        .unwrap();
    assert_eq!(
        changed.reopen(&original_output),
        Ok(object!({"status":"EXPIRED","reaches_horizon":true}))
    );
    assert!(conflict(complete(&mut writer, &alternate)));
    assert_eq!(changed.reconcile_native(), Err(NOT_BOUND));

    let bare = claim(&mut writer, &ordinary_id, "ordinary"); // original reservation released
    let ordinary_output =
        NativeMaterialization::from_accepted_bundle(&bare.commit, &bundle).remove(0);
    let ordinary_root = directory("ordinary-holds");
    let (ordinary, ordinary_pin) = stage(&bare, &ordinary_output, &ordinary_root, EVALUATED_AT);
    let prepared = ordinary
        .prepare_native(&ordinary_pin, &ordinary_output)
        .unwrap();
    let omit = |writer: &mut SqliteTaskStore, cmd: &Completion| {
        writer.complete_local_materializations(cmd, &bundle, &cas, 2048, deadline())
    };
    let bare_receipt = omit(&mut writer, &bare).unwrap();
    assert!(reader.lookup_freshness(&bare.commit).unwrap().is_none());
    assert_eq!(ordinary.reconcile_native(), Ok(Disposition::Retain));
    assert!(conflict(writer.complete_freshness(
        &bare,
        &bundle,
        &prepared,
        &cas,
        2048,
        deadline()
    )));

    // Lose the CAS and temporarily unmount both recorded operand roots.
    // Exact replay still works; custody satisfaction does not.
    fs::remove_dir_all(&cas_dir).unwrap();
    let original = reopen();
    let source_hold = original.source_path();
    let policy_hold = original.policy_path();
    let moved_source = root.join("unmounted-source");
    let moved_policy = root.join("unmounted-policy");
    fs::rename(&source_hold, &moved_source).unwrap();
    assert!(reopen().reconcile_native().is_err());
    fs::rename(&moved_source, &source_hold).unwrap();
    fs::rename(&policy_hold, &moved_policy).unwrap();
    assert!(reopen().reconcile_native().is_err());
    fs::rename(&source_hold, &moved_source).unwrap();
    let identity = reopen().attachment().unwrap();
    let replay = writer.replay_freshness(&cmd, &bundle, &identity).unwrap();
    assert_eq!(replay.receipt, attached.receipt);
    assert_eq!(replay.commitment, commitment);
    assert!(conflict(writer.replay_freshness(
        &cmd,
        &bundle,
        alternate.attachment()
    )));
    assert!(
        writer
            .replay_freshness(&cmd, &other_bundle, &identity)
            .is_err()
    );
    assert!(matches!(
        omit(&mut writer, &cmd),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(omit(&mut writer, &bare).unwrap(), bare_receipt);
    fs::rename(&moved_source, &source_hold).unwrap();
    fs::rename(&moved_policy, &policy_hold).unwrap();

    drop(writer);
    let reader = open(true);
    let reopened_batch = reader.history_batch(&batch.batch_id).unwrap().unwrap();
    assert_eq!(reopened_batch.events, batch.events);
    assert_eq!(
        archive.read_batch_references(&reopened_batch).unwrap(),
        Some(pins)
    );
    assert_eq!(reopen().reconcile_native(), Ok(Disposition::Transfer));
    assert_eq!(reopen().reopen(&original_output), Ok(expected));
    let final_receipt = reader.lookup_freshness(&cmd.commit).unwrap().unwrap();
    assert_eq!(final_receipt.receipt, attached.receipt);
    assert!(final_receipt.attachment.same_as(&identity));
    assert_eq!(
        reader.pending_outcomes(3).unwrap(),
        ["attached", "ordinary"]
    );
    println!(
        "format 76 original_commit={} closure={commitment}: after-insert rollback absent, lost reply recovered, exact metadata replay; both owner holds rechecked; history ACK is ordinary index only",
        cmd.commit
    );
}
