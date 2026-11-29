use super::*;
use flow_model::result_bundle::{
    Coverage, OutputEvidence, ProposedOutcome, ResultBundle, ReturnValue,
};

const WORKSPACE: &str = "workspace:r128:00000000000000000000000000000001";
const OTHER_WORKSPACE: &str = "workspace:r128:00000000000000000000000000000002";

fn inline(workspace: &str, value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        workspace,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn bound(admission: Admission, commit: &str, bundle: &ResultBundle) -> Completion {
    Completion {
        fence: admission.fence,
        commit: commit.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    }
}

#[test]
fn false_and_null_are_durable_successes_and_only_exact_requests_replay() {
    let scratch = Scratch::new("native-bundle-replay");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let false_task = submit(&mut writer, "false", LossPolicy::Hold);
    let null_task = submit(&mut writer, "null", LossPolicy::Hold);
    let worker = writer.register_worker("worker").unwrap();
    let false_bundle = inline(WORKSPACE, ReturnValue::Bool(false));
    let null_bundle = inline(WORKSPACE, ReturnValue::Null);
    let false_request = bound(
        writer
            .claim(&false_task.id, &worker, 60_000)
            .unwrap()
            .unwrap(),
        "false",
        &false_bundle,
    );
    let null_request = bound(
        writer
            .claim(&null_task.id, &worker, 60_000)
            .unwrap()
            .unwrap(),
        "null",
        &null_bundle,
    );
    assert_ne!(false_request.outcome, null_request.outcome);
    writer
        .complete_bundle(&false_request, &false_bundle)
        .unwrap();
    writer.complete_bundle(&null_request, &null_bundle).unwrap();
    drop(writer); // Simulate loss of both acknowledgements.

    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(reopened.pending_outcomes(2).unwrap(), ["false", "null"]);
    for (request, bundle) in [
        (&false_request, &false_bundle),
        (&null_request, &null_bundle),
    ] {
        let receipt = reopened.lookup(&request.commit).unwrap().unwrap();
        assert_eq!(&receipt.completion, request);
        assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
        assert_eq!(
            reopened.lookup_bundle(&request.commit).unwrap().as_ref(),
            Some(bundle)
        );
        assert!(reopened.acknowledge_outcome(&request.commit).unwrap());
        assert_eq!(reopened.complete_bundle(request, bundle).unwrap(), receipt);
        assert!(matches!(
            reopened.complete(request),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let mut changed = false_request.clone();
    changed.outcome = null_bundle.outcome_digest();
    assert!(matches!(
        reopened.complete_bundle(&changed, &null_bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_fence = false_request.clone();
    wrong_fence.fence.epoch += 1;
    assert!(matches!(
        reopened.complete_bundle(&wrong_fence, &false_bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut new_commit = false_request;
    new_commit.commit = "new-commit".into();
    assert!(matches!(
        reopened.complete_bundle(&new_commit, &false_bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(reopened.pending_outcomes(2).unwrap().is_empty());
}

#[test]
fn commit_failure_rolls_back_bundle_receipt_and_outbox_without_blocking_other_work() {
    let scratch = Scratch::new("native-bundle-commit-fault");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let fragile = submit(&mut writer, "fragile", LossPolicy::Hold);
    let other = submit(&mut writer, "other", LossPolicy::Hold);
    let worker = writer.register_worker("worker").unwrap();
    let bundle = inline(WORKSPACE, ReturnValue::Null);
    let request = bound(
        writer.claim(&fragile.id, &worker, 60_000).unwrap().unwrap(),
        "fragile",
        &bundle,
    );

    // Inject a *deferred* FK violation only after the attempt, bundle and event
    // are all written. The statements succeed; SQLite rejects the outer COMMIT.
    writer.conn.execute_batch(
        "CREATE TEMP TABLE fault_parent (id INTEGER PRIMARY KEY);
         CREATE TEMP TABLE fault_child (id INTEGER REFERENCES fault_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TEMP TRIGGER fail_bundle_commit AFTER UPDATE ON main.invocation
         WHEN NEW.task = 'fragile' AND NEW.state = 'accepted' AND EXISTS (
             SELECT 1 FROM main.accepted a JOIN main.outcome_outbox o USING (commit_id)
             JOIN main.attempt t USING (run, revision, task, epoch)
             WHERE a.commit_id = 'fragile' AND a.bundle IS NOT NULL AND o.pending = 1 AND t.state = 'accepted'
         ) BEGIN INSERT INTO fault_child VALUES (1); END;",
    ).unwrap();
    let failure = writer.complete_bundle(&request, &bundle).unwrap_err();
    assert!(
        matches!(failure, CommandError::Sqlite(rusqlite::Error::SqliteFailure(code, _))
        if code.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
    );

    let mut independent = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(independent.lookup("fragile").unwrap(), None);
    assert_eq!(independent.lookup_bundle("fragile").unwrap(), None);
    assert!(independent.pending_outcomes(2).unwrap().is_empty());
    let worker = independent.register_worker("independent").unwrap();
    let ordinary = bound(
        independent
            .claim(&other.id, &worker, 60_000)
            .unwrap()
            .unwrap(),
        "other",
        &bundle,
    );
    let receipt = independent.complete(&ordinary).unwrap();
    assert_eq!(independent.complete(&ordinary).unwrap(), receipt);
    assert!(matches!(
        independent.complete_bundle(&ordinary, &bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(independent.lookup_bundle("other").unwrap(), None);
    assert_eq!(independent.pending_outcomes(2).unwrap(), ["other"]);

    writer.renew(&request.fence, 60_000).unwrap();
    writer
        .conn
        .execute_batch("DROP TRIGGER fail_bundle_commit")
        .unwrap();
    writer.complete_bundle(&request, &bundle).unwrap();
    assert_eq!(independent.lookup_bundle("fragile").unwrap(), Some(bundle));
    assert_eq!(
        independent.pending_outcomes(2).unwrap(),
        ["fragile", "other"]
    );
}

#[test]
fn typed_and_digest_only_completions_race_without_merging_requests() {
    let scratch = Scratch::new("native-bundle-race");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let task = submit(&mut writer, "contended", LossPolicy::Hold);
    let worker = writer.register_worker("worker").unwrap();
    let bundle = inline(WORKSPACE, ReturnValue::Bool(false));
    let request = bound(
        writer.claim(&task.id, &worker, 60_000).unwrap().unwrap(),
        "contended",
        &bundle,
    );

    let mut competitor = SqliteTaskStore::open(&path).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let (typed, digest_only) = std::thread::scope(|scope| {
        let typed = scope.spawn(|| {
            barrier.wait();
            competitor.complete_bundle(&request, &bundle)
        });
        barrier.wait();
        let digest_only = writer.complete(&request);
        (typed.join().unwrap(), digest_only)
    });
    let stored = writer.lookup_bundle(&request.commit).unwrap();
    let receipt = match (typed, digest_only) {
        (Ok(receipt), Err(CommandError::Rejected(Rejection::Conflict))) => {
            assert_eq!(stored, Some(bundle));
            receipt
        }
        (Err(CommandError::Rejected(Rejection::Conflict)), Ok(receipt)) => {
            assert_eq!(stored, None);
            receipt
        }
        unexpected => panic!("expected one acceptance and one conflict, got {unexpected:?}"),
    };
    assert_eq!(writer.lookup(&request.commit).unwrap(), Some(receipt));
    assert_eq!(writer.pending_outcomes(2).unwrap(), ["contended"]);
}

#[test]
fn wrong_workspace_mismatched_envelope_and_semantic_proposals_do_not_accept() {
    let scratch = Scratch::new("native-bundle-admission");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let invocation = submit(&mut store, "plain", LossPolicy::Hold);
    let worker = store.register_worker("worker").unwrap();
    let admitted = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let ordinary = inline(WORKSPACE, ReturnValue::Null);
    let foreign = inline(OTHER_WORKSPACE, ReturnValue::Null);
    let semantic = ResultBundle::new(
        WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![OutputEvidence {
                binding: format!("asset_binding:{}", blob_digest(b"binding")),
                coordinate: format!("asset_coordinate:{}", blob_digest(b"coordinate")),
                coverage: Coverage::CompletedEmpty,
            }],
            checks: vec![],
        },
    )
    .unwrap();
    let valid = bound(admitted.clone(), "commit", &ordinary);
    let mut wrong_status = valid.clone();
    wrong_status.status = OutcomeStatus::Failed;
    let mut wrong_digest = valid.clone();
    wrong_digest.outcome = blob_digest(b"another outcome");
    for (request, bundle) in [
        (bound(admitted.clone(), "commit", &foreign), &foreign),
        (bound(admitted, "commit", &semantic), &semantic),
        (wrong_status, &ordinary),
        (wrong_digest, &ordinary),
    ] {
        assert!(matches!(
            store.complete_bundle(&request, bundle),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert_eq!(store.lookup("commit").unwrap(), None);
    assert_eq!(store.lookup_bundle("commit").unwrap(), None);
    assert!(store.pending_outcomes(1).unwrap().is_empty());
    store.complete_bundle(&valid, &ordinary).unwrap();
}
