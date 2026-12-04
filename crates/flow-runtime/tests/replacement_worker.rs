use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, PredecessorEvidence, ReadyPage, Receipt, Recovery, Rejection,
        TaskCommands,
    },
    result_bundle::{Coverage, OutputEvidence, ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_runtime::replacement_worker::{
    HandoffError, MAX_ARTIFACT_READ_BYTES, MAX_CHECKPOINT_BYTES, ReplacementArtifacts,
    ReplacementInputs, ReplacementWorker, VerifiedReturn,
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    worker_checkpoint::{WorkerCheckpointPin, WorkerCheckpointReads},
};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    io::{self, Read},
    rc::Rc,
    time::{Duration, Instant},
};

const WORKSPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "managed-bucket";
const CHECKPOINT: &[u8] = b"resume here";
const INPUT: &[u8] = b"predecessor bytes";

type Trace = Rc<RefCell<Vec<&'static str>>>;

struct Commands {
    admitted: Admission,
    receipts: BTreeMap<String, Receipt>,
    bundles: BTreeMap<String, ResultBundle>,
    live: VecDeque<Result<Option<WorkerCheckpointPin>, Rejection>>,
    trace: Trace,
}

impl TaskCommands for Commands {
    type Error = Rejection;

    fn deployment(&self) -> &Deployment {
        &self.admitted.fence.deployment
    }
    fn claim(
        &mut self,
        id: &InvocationId,
        worker: &str,
        _: u32,
    ) -> Result<Option<Admission>, Rejection> {
        assert_eq!(id, &self.admitted.fence.invocation);
        assert_eq!(worker, self.admitted.fence.worker_incarnation);
        self.trace.borrow_mut().push("claim");
        Ok(Some(self.admitted.clone()))
    }
    fn lookup(&self, commit: &str) -> Result<Option<Receipt>, Rejection> {
        Ok(self.receipts.get(commit).cloned())
    }
    fn register_worker(&mut self, _: &str) -> Result<String, Rejection> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<(), Rejection> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage, Rejection> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>, Rejection> {
        unreachable!()
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, Rejection> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, Rejection> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation, Rejection> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt, Rejection> {
        unreachable!()
    }
}

impl WorkerCheckpointReads for Commands {
    fn checkpoint_for_fence(
        &mut self,
        fence: &Fence,
    ) -> Result<Option<WorkerCheckpointPin>, Rejection> {
        assert_eq!(fence, &self.admitted.fence);
        self.trace.borrow_mut().push("fence");
        self.live.pop_front().unwrap()
    }
    fn lookup_worker_checkpoint(
        &self,
        _: &InvocationId,
    ) -> Result<Option<WorkerCheckpointPin>, Rejection> {
        panic!("historical lookup is not authority")
    }
    fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Rejection> {
        Ok(self.bundles.get(commit).cloned())
    }
}

struct Body {
    name: &'static str,
    bytes: &'static [u8],
    trace: Trace,
}

impl Read for Body {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.bytes.is_empty() {
            assert_eq!(buffer.len(), 1);
            self.trace.borrow_mut().push(self.name);
        }
        self.bytes.read(buffer)
    }
}

struct Storage {
    output: &'static [u8],
    checkpoint_version: Option<&'static str>,
    deadline: Instant,
    trace: Trace,
}

impl S3VersionReader for Storage {
    type Body = Body;

    fn workspace(&self) -> &str {
        WORKSPACE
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
    ) -> Result<S3VersionRead<Body>, S3VersionReadError> {
        assert_eq!(self.deadline, deadline);
        let (bytes, returned, get, eof) = match version {
            "output" => (self.output, Some("output"), "get output", "eof output"),
            "checkpoint" => (
                CHECKPOINT,
                self.checkpoint_version,
                "get checkpoint",
                "eof checkpoint",
            ),
            _ => panic!("unexpected version"),
        };
        let expected = if version == "output" {
            INPUT
        } else {
            CHECKPOINT
        };
        assert_eq!(limit, expected.len() as u64);
        assert_eq!(key, artifact(version, expected).s3_object().unwrap().key);
        self.trace.borrow_mut().push(get);
        Ok(S3VersionRead {
            returned_version_id: returned.map(String::from),
            body: Body {
                name: eof,
                bytes,
                trace: self.trace.clone(),
            },
        })
    }
}

fn artifact(version: &str, bytes: &[u8]) -> ArtifactRef {
    ArtifactRef::s3(
        WORKSPACE,
        &blob_digest(bytes),
        bytes.len() as u64,
        BUCKET,
        version,
    )
    .unwrap()
}

fn success(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn fixture(epoch: i64) -> (Commands, Storage) {
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "worker".into(),
    };
    let fence = Fence {
        deployment: Deployment {
            namespace: WORKSPACE.into(),
            incarnation: "current".into(),
        },
        invocation: id.clone(),
        worker_incarnation: "replacement".into(),
        attempt: "attempt".into(),
        epoch,
    };
    let invocation = Invocation {
        id,
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output contract"),
        loss_policy: LossPolicy::RetrySafe,
    };
    let mut writer = fence.clone();
    writer.deployment.incarnation = "historical".into();
    writer.worker_incarnation = "original-worker".into();
    writer.attempt = "old-attempt".into();
    writer.epoch = 1;
    let pin = (epoch > 1).then(|| WorkerCheckpointPin {
        writer: writer.clone(),
        artifact: artifact("checkpoint", CHECKPOINT),
    });
    let mut commands = Commands {
        admitted: Admission {
            fence,
            invocation,
            lease_until_ms: i64::MAX,
            predecessors: vec![],
        },
        receipts: BTreeMap::new(),
        bundles: BTreeMap::new(),
        live: VecDeque::from([Ok(pin.clone()), Ok(pin)]),
        trace: Trace::default(),
    };
    for (task, value) in [
        ("a", ReturnValue::Bool(false)),
        ("b", ReturnValue::Artifact(artifact("output", INPUT))),
        ("c", ReturnValue::Null),
    ] {
        replace_bundle(&mut commands, task, success(value));
    }
    let storage = Storage {
        output: INPUT,
        checkpoint_version: Some("checkpoint"),
        deadline: Instant::now() + Duration::from_secs(20),
        trace: commands.trace.clone(),
    };
    (commands, storage)
}

fn replace_bundle(commands: &mut Commands, task: &str, bundle: ResultBundle) {
    let commit = format!("commit-{task}");
    let evidence = PredecessorEvidence {
        task: task.into(),
        commit: commit.clone(),
        outcome: bundle.outcome_digest(),
    };
    if let Some(entry) = commands
        .admitted
        .predecessors
        .iter_mut()
        .find(|entry| entry.task == task)
    {
        *entry = evidence.clone();
    } else {
        commands.admitted.predecessors.push(evidence.clone());
    }
    let mut fence = commands.admitted.fence.clone();
    fence.invocation.task = task.into();
    fence.deployment.incarnation = "historical".into();
    fence.attempt = format!("attempt-{task}");
    commands.receipts.insert(
        commit.clone(),
        Receipt {
            completion: Completion {
                fence,
                commit: commit.clone(),
                outcome: evidence.outcome,
                status: OutcomeStatus::Succeeded,
            },
        },
    );
    commands.bundles.insert(commit, bundle);
}

fn worker<'a>(commands: &Commands, storage: &'a Storage) -> ReplacementWorker<'a> {
    ReplacementWorker::new(
        commands.deployment(),
        &commands.admitted.invocation,
        &["c".into(), "a".into(), "b".into()],
        ReplacementArtifacts::s3(storage),
    )
    .unwrap()
}

fn dispatch<T>(
    worker: &ReplacementWorker<'_>,
    commands: &mut Commands,
    storage: &Storage,
    body: impl FnOnce(ReplacementInputs) -> T,
) -> Result<Option<T>, HandoffError<Rejection>> {
    let id = commands.admitted.fence.invocation.clone();
    worker.dispatch(commands, &id, "replacement", 1000, storage.deadline, body)
}

fn never(_: ReplacementInputs) {
    panic!("unverified dispatch reached caller")
}

#[test]
fn hands_off_exact_single_get_bytes_and_ordinary_scalars_only_after_live_recheck() {
    let (mut commands, storage) = fixture(2);
    let worker = worker(&commands, &storage);
    let trace = commands.trace.clone();
    let pin = commands.live[0].as_ref().unwrap().clone().unwrap();
    let result = dispatch(&worker, &mut commands, &storage, |inputs| {
        trace.borrow_mut().push("dispatch");
        assert_eq!(inputs.admission.fence.epoch, 2);
        let [a, b, c] = inputs.predecessors.as_slice() else {
            panic!()
        };
        assert!(matches!(a.value, VerifiedReturn::Bool(false)));
        assert!(matches!(&b.value, VerifiedReturn::Artifact { bytes, .. } if bytes == INPUT));
        assert_eq!(b.receipt.completion.commit, "commit-b");
        assert!(matches!(c.value, VerifiedReturn::Null));
        let checkpoint = inputs.checkpoint.unwrap();
        assert_eq!(checkpoint.pin, pin);
        assert_eq!(checkpoint.bytes, CHECKPOINT);
        false
    })
    .unwrap();
    assert_eq!(result, Some(false));
    assert_eq!(
        *trace.borrow(),
        [
            "claim",
            "fence",
            "get output",
            "eof output",
            "get checkpoint",
            "eof checkpoint",
            "fence",
            "dispatch"
        ]
    );
}

#[test]
fn first_attempt_without_checkpoint_is_not_a_replacement() {
    let (mut commands, storage) = fixture(1);
    let worker = worker(&commands, &storage);
    assert_eq!(
        dispatch(&worker, &mut commands, &storage, |inputs| inputs
            .checkpoint
            .is_none())
        .unwrap(),
        Some(true)
    );
}

#[test]
fn selector_deployment_and_deadline_are_checked_before_claim() {
    let (mut commands, storage) = fixture(2);
    let registration = worker(&commands, &storage);
    let id = commands.admitted.fence.invocation.clone();
    let wrong_id = InvocationId {
        task: "other".into(),
        ..id.clone()
    };
    assert!(matches!(
        registration.dispatch(
            &mut commands,
            &wrong_id,
            "replacement",
            1000,
            storage.deadline,
            never
        ),
        Ok(None)
    ));
    assert!(matches!(
        registration.dispatch(
            &mut commands,
            &id,
            "replacement",
            1000,
            Instant::now(),
            never
        ),
        Err(HandoffError::Inputs(Error("ARTIFACT_DEADLINE")))
    ));
    commands.admitted.fence.deployment.incarnation = "different".into();
    assert!(matches!(
        dispatch(&registration, &mut commands, &storage, never),
        Err(HandoffError::Inputs(Error(
            "REPLACEMENT_ADMISSION_MISMATCH"
        )))
    ));
    assert!(commands.trace.borrow().is_empty());
}

#[test]
fn missing_or_wrong_pins_and_predecessor_metadata_never_open_artifacts() {
    for (alter, reason) in [
        (
            (|c: &mut Commands| {
                c.admitted.invocation.inputs = blob_digest(b"substituted");
            }) as fn(&mut Commands),
            "REPLACEMENT_ADMISSION_MISMATCH",
        ),
        (
            |c| {
                c.admitted.predecessors.pop();
            },
            "REPLACEMENT_ADMISSION_MISMATCH",
        ),
        (
            |c| {
                c.live[0] = Ok(None);
            },
            "REPLACEMENT_CHECKPOINT_MISSING",
        ),
        (
            |c| {
                c.live[0].as_mut().unwrap().as_mut().unwrap().writer.epoch = 2;
            },
            "REPLACEMENT_CHECKPOINT_MISMATCH",
        ),
        (
            |c| {
                c.receipts.remove("commit-c");
            },
            "REPLACEMENT_RECEIPT_MISSING",
        ),
        (
            |c| {
                c.receipts
                    .get_mut("commit-c")
                    .unwrap()
                    .completion
                    .fence
                    .invocation
                    .run = "wrong".into();
            },
            "REPLACEMENT_PREDECESSOR_MISMATCH",
        ),
        (
            |c| {
                c.receipts.get_mut("commit-c").unwrap().completion.status = OutcomeStatus::Failed;
            },
            "REPLACEMENT_PREDECESSOR_MISMATCH",
        ),
        (
            |c| {
                c.bundles.remove("commit-c");
            },
            "REPLACEMENT_BUNDLE_MISSING",
        ),
        (
            |c| {
                c.bundles
                    .insert("commit-c".into(), success(ReturnValue::Integer(99)));
            },
            "REPLACEMENT_PREDECESSOR_MISMATCH",
        ),
        (
            |c| {
                replace_bundle(
                    c,
                    "c",
                    ResultBundle::new(
                        WORKSPACE,
                        ProposedOutcome::Succeeded {
                            returned: None,
                            outputs: vec![],
                            checks: vec![],
                        },
                    )
                    .unwrap(),
                );
            },
            "REPLACEMENT_PREDECESSOR_MISMATCH",
        ),
        (
            |c| {
                replace_bundle(
                    c,
                    "c",
                    ResultBundle::new(
                        WORKSPACE,
                        ProposedOutcome::Succeeded {
                            returned: Some(ReturnValue::Null),
                            outputs: vec![OutputEvidence {
                                binding: format!("asset_binding:{}", blob_digest(b"binding")),
                                coordinate: format!(
                                    "asset_coordinate:{}",
                                    blob_digest(b"coordinate")
                                ),
                                coverage: Coverage::CompletedEmpty,
                            }],
                            checks: vec![],
                        },
                    )
                    .unwrap(),
                );
            },
            "REPLACEMENT_PREDECESSOR_MISMATCH",
        ),
        (
            |c| {
                let pin = c.live[0].as_mut().unwrap().as_mut().unwrap();
                pin.artifact = ArtifactRef::s3(
                    WORKSPACE,
                    &blob_digest(CHECKPOINT),
                    MAX_CHECKPOINT_BYTES + 1,
                    BUCKET,
                    "checkpoint",
                )
                .unwrap();
            },
            "RESOURCE_LIMIT",
        ),
        (
            |c| {
                let count = MAX_ARTIFACT_READ_BYTES - CHECKPOINT.len() as u64 - 1;
                let artifact =
                    ArtifactRef::s3(WORKSPACE, &blob_digest(INPUT), count, BUCKET, "output")
                        .unwrap();
                replace_bundle(c, "b", success(ReturnValue::Artifact(artifact)));
            },
            "RESOURCE_LIMIT",
        ),
    ] {
        let (mut commands, storage) = fixture(2);
        let worker = worker(&commands, &storage);
        alter(&mut commands);
        assert!(matches!(dispatch(&worker, &mut commands, &storage, never),
            Err(HandoffError::Inputs(Error(actual))) if actual == reason));
        assert!(
            commands
                .trace
                .borrow()
                .iter()
                .all(|op| matches!(*op, "claim" | "fence"))
        );
    }
}

#[test]
fn wrong_bytes_wrong_version_or_unconfirmed_final_fence_never_dispatch() {
    let (mut commands, mut storage) = fixture(2);
    storage.output = b"substituted bytes";
    let registration = worker(&commands, &storage);
    assert!(matches!(
        dispatch(&registration, &mut commands, &storage, never),
        Err(HandoffError::Inputs(Error("ARTIFACT_DIGEST_MISMATCH")))
    ));

    let (mut commands, mut storage) = fixture(2);
    storage.checkpoint_version = Some("other");
    let registration = worker(&commands, &storage);
    assert!(matches!(
        dispatch(&registration, &mut commands, &storage, never),
        Err(HandoffError::Inputs(Error("ARTIFACT_OBJECT_MISMATCH")))
    ));

    for recheck in [Err(Rejection::Stale), Ok(None)] {
        let (mut commands, storage) = fixture(2);
        let stale = recheck.is_err();
        commands.live[1] = recheck;
        let registration = worker(&commands, &storage);
        match (
            stale,
            dispatch(&registration, &mut commands, &storage, never),
        ) {
            (true, Err(HandoffError::Store(Rejection::Stale))) => (),
            (false, Err(HandoffError::Inputs(Error("REPLACEMENT_CHECKPOINT_MISMATCH")))) => (),
            other => panic!("unexpected recheck result: {other:?}"),
        }
        assert!(
            commands
                .trace
                .borrow()
                .ends_with(&["eof checkpoint", "fence"])
        );
    }
}

#[cfg(target_os = "linux")]
mod object_checkpoint {
    use super::*;
    use flow_model::ordinary_object::{CodecId, ObjectCodec};
    use flow_store::{
        native_artifacts::LocalArtifacts,
        native_task::{CommandError, SqliteTaskStore},
    };
    use std::{
        fs,
        io::Write,
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        process::{Command, Stdio},
        time::{SystemTime, UNIX_EPOCH},
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
                "rustflow-object-checkpoint-{}-{}",
                std::process::id(),
                nonce.as_nanos()
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    // Private planner fixture: this root has no other inputs. The immutable
    // input pin commits to the entire checkpoint descriptor, not just "json".
    fn checkpoint_contract(codec: &ObjectCodec) -> String {
        let mut bytes = b"rustflow/test/checkpoint-input/v1\0".to_vec();
        serde_json::to_writer(&mut bytes, codec).unwrap();
        blob_digest(&bytes)
    }

    fn checked_codec<'a>(
        invocation: &Invocation,
        configured: Option<&'a ObjectCodec>,
    ) -> Result<&'a ObjectCodec, Error> {
        let codec = configured.ok_or(Error("REPLACEMENT_CHECKPOINT_CONTRACT_MISSING"))?;
        if codec.id != CodecId::Json
            || !codec.is_valid()
            || checkpoint_contract(codec) != invocation.inputs
        {
            return Err(Error("REPLACEMENT_CHECKPOINT_CONTRACT_MISMATCH"));
        }
        Ok(codec)
    }

    // Run the existing SDK codec, not serde's JSON decoder. The replacement
    // subprocess receives only this descriptor and the runner's exact bytes.
    fn python_codec(codec: &ObjectCodec, mode: &str, input: &[u8]) -> Vec<u8> {
        let script = concat!(
            include_str!("../../../python/flow_sdk/_local_object.py"),
            r#"

import tempfile

staged = {"codec": descriptor(json.loads(sys.argv[1]), normalized=True)}
if sys.argv[2] == "encode":
    with tempfile.TemporaryFile() as file:
        size = encode(staged, os.fdopen(os.dup(file.fileno()), "wb", buffering=0),
                      {"progress": {"next": 40, "seen": [1, 2]},
                       "watermark": 9007199254740993, "done": False})
        assert type(size) is int
        file.seek(0)
        sys.stdout.buffer.write(file.read(size))
else:
    state = decode(staged, sys.stdin.buffer)
    # Fixture body: entered only after the existing strict decoder returns.
    assert type(state["watermark"]) is int and state["watermark"] == 9007199254740993
    assert state["done"] is False
    assert state["progress"]["seen"] == [1, 2]
    print(state["progress"]["next"] + len(state["progress"]["seen"]))
"#
        );
        let mut child = Command::new("python3")
            .args(["-I", "-S", "-B", "-c", script])
            .arg(serde_json::to_string(codec).unwrap())
            .arg(mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "SDK {mode} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    }

    #[test]
    fn sqlite_replacement_reenters_from_exact_committed_json_object() {
        let scratch = Scratch::new();
        let db = scratch.0.join("coord.sqlite");
        let mut first = SqliteTaskStore::initialize(&db, WORKSPACE).unwrap();
        let writer_cas = LocalArtifacts::initialize(&scratch.0, WORKSPACE).unwrap();
        let deadline = || Instant::now() + Duration::from_secs(20);
        let lease = 90_000;
        let producer_codec = ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes: 1024,
            module: None,
        };
        let invocation = Invocation {
            id: InvocationId {
                run: "run".into(),
                revision: "rev".into(),
                task: "object-checkpoint".into(),
            },
            definition: blob_digest(b"private json progress fixture"),
            inputs: checkpoint_contract(&producer_codec),
            output_contract: blob_digest(b"ordinary integer return"),
            loss_policy: LossPolicy::RetrySafe,
        };
        first.submit(&invocation).unwrap();
        let original_worker = first.register_worker("original").unwrap();
        let original = first
            .claim(&invocation.id, &original_worker, lease)
            .unwrap()
            .unwrap();
        let bytes = python_codec(
            checked_codec(&original.invocation, Some(&producer_codec)).unwrap(),
            "encode",
            &[],
        );
        let artifact = writer_cas
            .install(bytes.as_slice(), MAX_CHECKPOINT_BYTES, deadline())
            .unwrap();
        let pin = first
            .commit_worker_checkpoint(&original.fence, &artifact, &writer_cas, deadline())
            .unwrap();
        assert!(first.pending_outcomes(10).unwrap().is_empty());
        drop(writer_cas);

        // Inject expiry for the original fence; the real native recovery
        // transaction still decides whether replacement is authorized.
        let sql = rusqlite::Connection::open(&db).unwrap();
        assert_eq!(
            sql.execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&original.fence.attempt],
            )
            .unwrap(),
            1
        );
        drop(sql);
        let mut replacement = SqliteTaskStore::open(&db).unwrap();
        assert_eq!(
            replacement.recover_expired(&invocation.id).unwrap(),
            Recovery::Ready
        );
        let worker = replacement.register_worker("replacement").unwrap();
        assert_ne!(worker, original_worker);
        let reader_cas = LocalArtifacts::open(&scratch.0, WORKSPACE).unwrap();
        let runner = ReplacementWorker::new(
            replacement.deployment(),
            &invocation,
            &[],
            ReplacementArtifacts::local(&reader_cas),
        )
        .unwrap();

        // This is the embedding's trusted registration, not selected from
        // artifact data. The runner independently compares the admission
        // with the exact invocation that carries the checked contract pin.
        let configured = ObjectCodec {
            id: CodecId::Json,
            version: 1,
            max_bytes: 1024,
            module: None,
        };
        let changed = ObjectCodec {
            max_bytes: 2048,
            ..configured.clone()
        };
        let mut resume = |registration: Option<&ObjectCodec>| {
            let codec = checked_codec(&invocation, registration).map_err(HandoffError::Inputs)?;
            runner.dispatch(
                &mut replacement,
                &invocation.id,
                &worker,
                lease,
                deadline(),
                |inputs| {
                    let checkpoint = inputs.checkpoint.expect("no cold start for replacement");
                    assert_eq!(checkpoint.pin, pin);
                    assert_eq!(checkpoint.pin.writer, original.fence);
                    assert_eq!(checkpoint.bytes, bytes);
                    let value = python_codec(codec, "resume", &checkpoint.bytes);
                    let result = std::str::from_utf8(&value).unwrap().trim().parse().unwrap();
                    (inputs.admission.fence, result)
                },
            )
        };
        for (registration, expected) in [
            (None, "REPLACEMENT_CHECKPOINT_CONTRACT_MISSING"),
            (Some(&changed), "REPLACEMENT_CHECKPOINT_CONTRACT_MISMATCH"),
        ] {
            assert!(matches!(
                resume(registration),
                Err(HandoffError::Inputs(Error(actual))) if actual == expected
            ));
        }
        let (fence, result) = resume(Some(&configured)).unwrap().unwrap();
        assert_eq!(result, 42);
        assert_eq!(fence.epoch, 2, "refused registrations did not take a claim");
        assert_eq!(fence.worker_incarnation, worker);
        assert_ne!(fence.attempt, original.fence.attempt);

        let bundle = success(ReturnValue::Integer(result));
        let mut completion = Completion {
            fence: original.fence,
            commit: "resumed-result".into(),
            outcome: bundle.outcome_digest(),
            status: OutcomeStatus::Succeeded,
        };
        assert!(matches!(
            first.complete_bundle(&completion, &bundle),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert!(first.lookup(&completion.commit).unwrap().is_none());
        completion.fence = fence;
        let receipt = replacement.complete_bundle(&completion, &bundle).unwrap();
        assert_eq!(first.lookup(&completion.commit).unwrap(), Some(receipt));
        assert_eq!(
            first.lookup_worker_checkpoint(&invocation.id).unwrap(),
            Some(pin)
        );
    }
}
