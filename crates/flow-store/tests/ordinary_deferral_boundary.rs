//! Format-70 boundary proof; no fake cooperative continuation is installed.
#![cfg(all(
    target_os = "linux",
    not(any(
        feature = "sqlite-deferral-candidate",
        feature = "sqlite-mapped-admission-candidate",
        feature = "sqlite-mapped-claim-candidate"
    )),
))]

use flow_model::{
    identity::blob_digest,
    native_task::{
        Completion, Fence, Invocation, InvocationId, LossPolicy, MAX_LEASE_MS, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    ordinary_retry::RetryPolicy,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, SqliteTaskStore,
        local_preview::{NAMESPACE, RUN, TaskState, output_contract},
    },
    worker_checkpoint::{MAX_CHECKPOINT_BYTES, WorkerCheckpointReads},
};
use rusqlite::{Connection, params};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "flow-store-ordinary-deferral-boundary-{}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"ordinary deferral storage boundary fixture");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn retry_time(store: &SqliteTaskStore, id: &InvocationId) -> i64 {
    let state = store
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .find(|row| row.name == id.task)
        .unwrap()
        .state;
    let TaskState::RetryWaiting { eligible_at_ms } = state else {
        panic!("a classified failure must remain a retry, not a deferral");
    };
    eligible_at_ms
}

fn accept(store: &mut SqliteTaskStore, fence: &Fence) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(7)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .complete_bundle(
            &Completion {
                fence: fence.clone(),
                commit: fence.invocation.task.clone(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
}

#[test]
fn format_70_ordinary_retry_and_checkpoint_cannot_acknowledge_a_cooperative_end() {
    let scratch = Scratch::new();
    let db = scratch.0.join("native.sqlite");
    let mut origin = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let raw = Connection::open(&db).unwrap();
    let format: i32 = raw
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(
        format, 70,
        "revisit this format-specific refusal on a successor"
    );
    let cas_path = scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let io_cutoff = Instant::now() + Duration::from_secs(5);
    let checkpoint = cas
        .install(
            br#"{"cursor":7,"poll":"pending"}"#.as_slice(),
            MAX_CHECKPOINT_BYTES,
            io_cutoff,
        )
        .unwrap();
    let (source, dependent, independent, lost) = (
        task("source"),
        task("dependent"),
        task("independent"),
        task("unknown"),
    );
    let parents = [source.id.task.clone()];
    let retry = RetryPolicy::fixed(60_000);
    origin
        .submit_local_preview_plan(&[
            PreviewSubmission {
                invocation: &source,
                predecessors: &[],
                retry: Some(retry),
            },
            PreviewSubmission {
                invocation: &dependent,
                predecessors: &parents,
                retry: None,
            },
            PreviewSubmission {
                invocation: &independent,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &lost,
                predecessors: &[],
                retry: Some(retry),
            },
        ])
        .unwrap();
    let mut peer = SqliteTaskStore::open(&db).unwrap();
    let worker = origin.register_worker("first").unwrap();
    let other = peer.register_worker("second").unwrap();
    let first = origin
        .claim(&source.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(first.epoch, 1);
    assert!(matches!(
        origin.commit_worker_checkpoint(&first, &checkpoint, &cas, io_cutoff),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(peer.lookup_worker_checkpoint(&source.id).unwrap().is_none());
    let rejected = raw
        .execute(
            "UPDATE attempt SET state = 'deferred' WHERE id = ?1",
            [&first.attempt],
        )
        .unwrap_err();
    assert_eq!(
        rejected.sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_CHECK,
    );
    assert!(peer.pending_outcomes(16).unwrap().is_empty());
    assert!(
        peer.claim(&dependent.id, &other, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let separate = peer
        .claim(&independent.id, &other, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    accept(&mut peer, &separate);
    assert_eq!(peer.pending_outcomes(16).unwrap(), ["independent"]);

    // A genuine failure classification creates history tied to the original
    // fence and permits a new claim only after a charged, retained retry delay.
    // This is deliberately a control, not an implementation of deferral.
    assert!(origin.record_preview_retry(&first).unwrap());
    let eligible = retry_time(&peer, &source.id);
    let record: (String, i64, i64) = raw
        .query_row(
            "SELECT a.state, f.failed_at_ms, f.eligible_at_ms
             FROM attempt a JOIN preview_retry_failure f USING (run, revision, task, epoch)
             WHERE a.id = ?1",
            [&first.attempt],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(record, ("retry_failed".into(), eligible - 60_000, eligible));
    let unknown = origin.claim(&lost.id, &worker, 1).unwrap().unwrap().fence;
    drop((raw, peer, origin));

    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let fresh = reopened.register_worker("after-reopen").unwrap();
    assert!(reopened.record_preview_retry(&first).unwrap());
    assert_eq!(retry_time(&reopened, &source.id), eligible);
    assert!(
        reopened
            .claim(&source.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .claim(&dependent.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        reopened.renew(&first, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let stop = Instant::now() + Duration::from_secs(3);
    loop {
        match reopened.recover_expired(&lost.id).unwrap() {
            Recovery::Held => break,
            Recovery::NotExpired if Instant::now() < stop => {
                thread::sleep(Duration::from_millis(1))
            }
            result => panic!("unknown loss did not become held: {result:?}"),
        }
    }
    assert!(matches!(
        reopened.record_preview_retry(&unknown),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        reopened
            .claim(&lost.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let reader = Connection::open(&db).unwrap();
    for name in [&source.id.task, &lost.id.task] {
        assert_eq!(
            reader
                .query_row(
                    "SELECT count(*) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![RUN, source.id.revision, name],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
    }
    assert_eq!(reopened.pending_outcomes(16).unwrap(), ["independent"]);
}
