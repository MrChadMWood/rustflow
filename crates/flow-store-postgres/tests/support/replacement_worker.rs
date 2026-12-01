use super::*;
use flow_model::native_task::{Fence, Receipt, Recovery};
use flow_runtime::replacement_worker::{
    HandoffError, ReplacementArtifacts, ReplacementWorker, VerifiedReturn,
};
use flow_store::worker_checkpoint::{WorkerCheckpointPin, WorkerCheckpointReads};

const STATE: &[u8] = b"retained worker progress";
const SUCCESS: &str = "replacement-success";

struct CheckpointReader<'a> {
    exact: &'a Minio,
    latest: &'a Minio,
    wrong_key: Option<String>,
    before_get: Option<&'a dyn Fn()>,
}

impl S3VersionReader for CheckpointReader<'_> {
    type Body = Cursor<Vec<u8>>;

    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        BUCKET
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        if let Some(before_get) = self.before_get {
            before_get();
        }
        let reader = if self.wrong_key.as_deref() == Some(key) {
            self.latest
        } else {
            self.exact
        };
        reader.get_version(key, version, limit, deadline)
    }
}

fn id(task: &str) -> InvocationId {
    InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn upload(reader: &Minio, content: &[u8]) -> (ArtifactRef, ArtifactRef) {
    let digest = blob_digest(content);
    let reference =
        |version| ArtifactRef::s3(WS, &digest, content.len() as u64, BUCKET, version).unwrap();
    let path = format!(
        "/{BUCKET}/{}",
        reference("placeholder").s3_object().unwrap().key
    );
    let put = || {
        reader
            .request("PUT", &path, Some(content))
            .unwrap()
            .returned_version_id
            .unwrap()
    };
    let (old, new) = (put(), put());
    assert_ne!(old, new);
    (reference(&old), reference(&new))
}

/// Move only the fixture lease clock, then use native recovery on a separate
/// connection. Neither the seed nor the replacement has a synthetic fence.
fn expire(admin: &mut Client, fresh: &mut PostgresTasks, fence: &Fence) {
    assert_eq!(
        admin
            .execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                &[&fence.attempt],
            )
            .unwrap(),
        1
    );
    assert_eq!(
        fresh.recover_expired(&fence.invocation).unwrap(),
        Recovery::Ready
    );
}

pub(super) fn seed_and_take_over(
    admin: &mut Client,
    store: &mut PostgresTasks,
    minio: &Minio,
    worker: &str,
    predecessor: &Receipt,
) {
    let deployment = store.deployment().clone();
    let predecessor_ref = match store
        .lookup_bundle(&predecessor.completion.commit)
        .unwrap()
        .unwrap()
        .proposal()
    {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            ..
        } => reference.clone(),
        _ => panic!("expected exact S3 predecessor"),
    };
    let parents = [predecessor.completion.fence.invocation.task.clone()];
    let mut fresh = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let replacement = fresh.register_worker("replacement").unwrap();
    assert_ne!(&replacement, worker);
    let latest = Minio {
        latest_instead: true,
        ..minio.clone()
    };
    let unreachable = Minio {
        endpoint: String::new(),
        ..minio.clone()
    };
    for (task, fault) in [
        (SUCCESS, None),
        (
            "replacement-wrong-version",
            Some("ARTIFACT_OBJECT_MISMATCH"),
        ),
        ("replacement-missing-version", Some("ARTIFACT_UNAVAILABLE")),
        ("replacement-no-pin", Some("REPLACEMENT_CHECKPOINT_MISSING")),
    ] {
        let invocation = Invocation {
            id: id(task),
            definition: blob_digest(b"replacement definition"),
            inputs: blob_digest(b"replacement inputs"),
            output_contract: blob_digest(b"ordinary return"),
            loss_policy: LossPolicy::RetrySafe,
        };
        store.submit_after(&invocation, None, &parents).unwrap();
        let initial = ReplacementWorker::new(
            &deployment,
            &invocation,
            &parents,
            ReplacementArtifacts::s3(minio),
        )
        .unwrap();
        let writer = initial
            .dispatch(
                store,
                &invocation.id,
                worker,
                60_000,
                deadline(),
                |inputs| {
                    assert!(inputs.checkpoint.is_none());
                    inputs.admission.fence
                },
            )
            .unwrap()
            .unwrap();
        let state = if task == SUCCESS {
            STATE
        } else {
            task.as_bytes()
        };
        let (exact, newer) = upload(minio, state);
        assert!(matches!(
            store.commit_worker_checkpoint(&writer, &exact, &latest, deadline()),
            Err(Error::Artifact(ArtifactError("ARTIFACT_OBJECT_MISMATCH")))
        ));
        assert_eq!(
            fresh.lookup_worker_checkpoint(&invocation.id).unwrap(),
            None
        );
        let pin = (task != "replacement-no-pin").then(|| {
            let pin = store
                .commit_worker_checkpoint(&writer, &exact, minio, deadline())
                .unwrap();
            assert_eq!(pin.writer, writer);
            assert_eq!(pin.artifact, exact);
            assert!(matches!(
                store.commit_worker_checkpoint(&writer, &newer, &unreachable, Instant::now()),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            pin
        });
        assert_eq!(fresh.checkpoint_for_fence(&writer).unwrap(), pin);
        assert!(fresh.lookup(task).unwrap().is_none());
        assert!(fresh.pending_outcomes(10).unwrap().is_empty());
        if pin.is_none() {
            // Expire the lease between preflight and the exact GET. A separate
            // SQL writer must be able to acquire the attempt lock during I/O.
            let expire_during_io = || {
                let mut observer = client();
                observer
                    .batch_execute("SET statement_timeout = '2s'")
                    .unwrap();
                assert_eq!(
                    observer
                        .execute(
                            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                            &[&writer.attempt],
                        )
                        .unwrap(),
                    1
                );
            };
            let reader = CheckpointReader {
                exact: minio,
                latest: &latest,
                wrong_key: None,
                before_get: Some(&expire_during_io),
            };
            assert!(matches!(
                store.commit_worker_checkpoint(&writer, &exact, &reader, deadline()),
                Err(Error::Rejected(Rejection::Stale))
            ));
            assert_eq!(
                fresh.lookup_worker_checkpoint(&invocation.id).unwrap(),
                None
            );
        }
        expire(admin, &mut fresh, &writer);
        assert!(matches!(
            fresh.checkpoint_for_fence(&writer),
            Err(Error::Rejected(Rejection::Stale))
        ));
        if let Some(pin) = &pin {
            assert_eq!(
                store
                    .commit_worker_checkpoint(&writer, &exact, &unreachable, Instant::now())
                    .unwrap(),
                *pin
            );
        } else {
            assert!(matches!(
                store.commit_worker_checkpoint(&writer, &exact, &unreachable, Instant::now()),
                Err(Error::Rejected(Rejection::Stale))
            ));
        }
        if task == "replacement-missing-version" {
            let object = exact.s3_object().unwrap();
            minio
                .request(
                    "DELETE",
                    &format!("/{BUCKET}/{}?versionId={}", object.key, object.version_id),
                    None,
                )
                .unwrap();
            assert_eq!(
                latest
                    .get_version(&object.key, object.version_id, 2048, deadline())
                    .unwrap()
                    .body
                    .into_inner(),
                state
            );
        }
        // The predecessor must verify normally; corrupt only the checkpoint's
        // provider version while returning identical payload bytes.
        let reader = CheckpointReader {
            exact: minio,
            latest: &latest,
            wrong_key: (task == "replacement-wrong-version")
                .then(|| exact.s3_object().unwrap().key),
            before_get: None,
        };
        let mut dispatches = 0;
        let runtime = ReplacementWorker::new(
            &deployment,
            &invocation,
            &parents,
            ReplacementArtifacts::s3(&reader),
        )
        .unwrap();
        let handoff = runtime.dispatch(
            &mut fresh,
            &invocation.id,
            &replacement,
            60_000,
            deadline(),
            |inputs| {
                dispatches += 1;
                let retained = inputs.checkpoint.unwrap();
                assert_eq!(&retained.pin, pin.as_ref().unwrap());
                assert_eq!(retained.bytes, STATE);
                let [input] = inputs.predecessors.as_slice() else {
                    panic!("expected one predecessor");
                };
                assert_eq!(&input.receipt, predecessor);
                match &input.value {
                    VerifiedReturn::Artifact { reference, bytes } => {
                        assert_eq!(reference, &predecessor_ref);
                        assert_eq!(bytes.as_slice(), CONTENT);
                    }
                    _ => panic!("expected exact artifact bytes"),
                }
                inputs.admission.fence
            },
        );
        if let Some(code) = fault {
            assert!(
                matches!(handoff, Err(HandoffError::Inputs(ArtifactError(actual))) if actual == code)
            );
            assert_eq!(dispatches, 0);
            continue;
        }
        assert_eq!(dispatches, 1);
        let fence = handoff.unwrap().unwrap();
        assert_eq!(fence.epoch, 2);
        assert_eq!(fence.worker_incarnation, replacement);
        assert_ne!(fence.attempt, writer.attempt);
        assert!(matches!(
            fresh.commit_worker_checkpoint(&fence, &exact, &unreachable, Instant::now()),
            Err(Error::Rejected(Rejection::Stale))
        ));
        let result = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = |fence| Completion {
            fence,
            commit: task.into(),
            status: result.status(),
            outcome: result.outcome_digest(),
        };
        assert!(matches!(
            store.complete_bundle(&completion(writer), &result),
            Err(Error::Rejected(Rejection::Stale))
        ));
        fresh.complete_bundle(&completion(fence), &result).unwrap();
        assert!(fresh.acknowledge_outcome(task).unwrap());
    }
}

pub(super) fn validate_restore(admin: &mut Client, copied: &Deployment) -> WorkerCheckpointPin {
    let mut passive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let pin = passive
        .lookup_worker_checkpoint(&id(SUCCESS))
        .unwrap()
        .unwrap();
    assert_eq!(&pin.writer.deployment, copied);
    assert_eq!(pin.writer.epoch, 1);
    assert_eq!(pin.artifact.blob_digest(), blob_digest(STATE));
    assert!(matches!(
        passive.checkpoint_for_fence(&pin.writer),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let replace = "UPDATE flow_native_v1.worker_checkpoint SET attempt = $1 WHERE task = $2";
    let other = passive
        .lookup(SUCCESS)
        .unwrap()
        .unwrap()
        .completion
        .fence
        .attempt;
    assert_eq!(admin.execute(replace, &[&other, &SUCCESS]).unwrap(), 1);
    assert!(matches!(
        PostgresTasks::validate_restore(admin, copied),
        Err(Error::Invariant)
    ));
    assert_eq!(
        admin
            .execute(replace, &[&pin.writer.attempt, &SUCCESS])
            .unwrap(),
        1
    );
    pin
}

pub(super) fn verify_activation(
    fresh: &mut PostgresTasks,
    pin: &WorkerCheckpointPin,
    reader: &Minio,
) {
    assert_eq!(
        fresh
            .lookup_worker_checkpoint(&id(SUCCESS))
            .unwrap()
            .as_ref(),
        Some(pin)
    );
    assert!(matches!(
        fresh.commit_worker_checkpoint(&pin.writer, &pin.artifact, reader, Instant::now()),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let live_identity = Fence {
        deployment: fresh.deployment().clone(),
        ..pin.writer.clone()
    };
    assert!(matches!(
        fresh.commit_worker_checkpoint(&live_identity, &pin.artifact, reader, Instant::now()),
        Err(Error::Rejected(Rejection::Stale))
    ));
}
