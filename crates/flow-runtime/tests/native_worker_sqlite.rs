//! Each child opens its own real store connection. Files are test barriers only.

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Recovery, Rejection,
    TaskCommands,
};
use flow_model::native_trigger::{CatalogTaskCut, TriggerEvaluation, TriggerRequest};
use flow_runtime::native_worker::{RunError, run_ordinary};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(20);
const LONG_LEASE: u32 = 90_000;
const EXPIRING_LEASE: u32 = 100;
const CHILD_ROOT: &str = "RUSTFLOW_NATIVE_TEST_CHILD";

fn id(task: &str) -> InvocationId {
    InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    }
}

fn submit(store: &mut SqliteTaskStore, task: &str, loss_policy: LossPolicy) {
    store
        .submit(&Invocation {
            id: id(task),
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"ordinary-return"),
            loss_policy,
        })
        .unwrap();
}

// Gate on observable events. The sleep only bounds polling load; it is not the oracle.
fn until<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let t = Instant::now();
    loop {
        if let Some(value) = check() {
            return value;
        }
        assert!(t.elapsed() < DEADLINE, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(5));
    }
}

fn mark(dir: &Path, name: &str) {
    fs::write(dir.join(name), b"").unwrap();
}

fn assert_rejection(actual: CommandError, expected: Rejection) {
    assert!(
        matches!(actual, CommandError::Rejected(reason) if reason == expected),
        "expected {expected:?}, got {actual:?}"
    );
}

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> (Self, SqliteTaskStore) {
        Self::with_namespace(name, "native-worker")
    }

    fn with_namespace(name: &str, namespace: &str) -> (Self, SqliteTaskStore) {
        let parent = if Path::new("/tmp/opencode").is_dir() {
            PathBuf::from("/tmp/opencode")
        } else {
            std::env::temp_dir()
        };
        let mut nonce = 0;
        let root = loop {
            let candidate = parent.join(format!(
                "rustflow-native-{name}-{}-{nonce}",
                std::process::id()
            ));
            match fs::create_dir(&candidate) {
                Ok(()) => break candidate,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => nonce += 1,
                Err(e) => panic!("create fixture directory: {e}"),
            }
        };
        let fixture = Self(root);
        let store = SqliteTaskStore::initialize(&fixture.db(), namespace).unwrap();
        (fixture, store)
    }

    fn db(&self) -> PathBuf {
        self.0.join("coord.sqlite")
    }

    fn start(&self, name: &str, task: &str, mode: &str, lease: u32) -> Worker {
        let dir = self.0.join(name);
        fs::create_dir(&dir).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "worker_process", "--nocapture"])
            .env(CHILD_ROOT, &self.0)
            .env("RUSTFLOW_NATIVE_TEST_NAME", name)
            .env("RUSTFLOW_NATIVE_TEST_TASK", task)
            .env("RUSTFLOW_NATIVE_TEST_MODE", mode)
            .env("RUSTFLOW_NATIVE_TEST_LEASE", lease.to_string())
            .spawn()
            .unwrap();
        Worker { child, dir }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Worker {
    child: Child,
    dir: PathBuf,
}

impl Worker {
    fn saw(&mut self, event: &str) -> bool {
        if self.dir.join(event).exists() {
            return true;
        }
        if let Some(status) = self.child.try_wait().unwrap() {
            // The marker may have been created between exists() and try_wait().
            assert!(
                status.success() && self.dir.join(event).exists(),
                "{} exited ({status}) before event {event}",
                self.dir.display()
            );
            return true;
        }
        false
    }

    fn wait_for(&mut self, event: &str) {
        until(event, || self.saw(event).then_some(()));
    }

    fn release(&self) {
        mark(&self.dir, "return");
    }

    fn finish(&mut self) {
        assert!(until("child exit", || self.child.try_wait().unwrap()).success());
    }

    fn completion(&self) -> Completion {
        serde_json::from_slice(&fs::read(self.dir.join("completion.json")).unwrap()).unwrap()
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
#[ignore = "subprocess entry invoked by the parent acceptance tests"]
fn worker_process() {
    let Some(root) = std::env::var_os(CHILD_ROOT).map(PathBuf::from) else {
        return;
    };
    let param = |key| std::env::var(key).unwrap();
    let dir = root.join(param("RUSTFLOW_NATIVE_TEST_NAME"));
    let task = param("RUSTFLOW_NATIVE_TEST_TASK");
    let mode = param("RUSTFLOW_NATIVE_TEST_MODE");
    let lease = param("RUSTFLOW_NATIVE_TEST_LEASE").parse().unwrap();
    let mut store = SqliteTaskStore::open(&root.join("coord.sqlite")).unwrap();
    // Even workers with the same logical name must have independent incarnations.
    let worker = store.register_worker("local-worker").unwrap();
    mark(&dir, "ready-to-claim");
    until("start gate", || root.join("go").exists().then_some(()));
    let invocation = if task.is_empty() {
        let mut after = None;
        until("eligible work in bounded ready sweeps", || {
            let page = store.ready(after.as_ref(), 1).unwrap();
            after = page.next;
            page.ready.into_iter().next()
        })
    } else {
        id(&task)
    };

    // Use actual typed Rust return values, not a status supplied by the fixture.
    let body_gate = |_: &flow_model::native_task::Admission| {
        mark(&dir, "body-entered");
        until("return gate", || dir.join("return").exists().then_some(()));
    };
    let result = if mode == "none" {
        run_ordinary(
            &mut store,
            &invocation,
            &worker,
            lease,
            |a| {
                body_gate(a);
                None::<bool>
            },
            serde_json::to_vec,
        )
        .map(|r| {
            r.map(|a| {
                assert_eq!(a.value, None);
                a.receipt
            })
        })
    } else {
        run_ordinary(
            &mut store,
            &invocation,
            &worker,
            lease,
            |a| {
                body_gate(a);
                false
            },
            serde_json::to_vec,
        )
        .map(|r| {
            r.map(|a| {
                assert!(!a.value);
                a.receipt
            })
        })
    };
    let completion = match result {
        Ok(Some(receipt)) => {
            assert_ne!(mode, "stale", "stale attempt unexpectedly accepted");
            receipt.completion
        }
        Ok(None) => {
            assert_eq!(mode, "race", "fixture must admit this worker");
            mark(&dir, "not-admitted");
            return;
        }
        Err(RunError::Complete { request, source }) if mode == "stale" => {
            assert_rejection(source, Rejection::Stale);
            *request
        }
        err => panic!("worker unexpected result: {err:?}"),
    };
    fs::write(
        dir.join("completion.json"),
        serde_json::to_vec(&completion).unwrap(),
    )
    .unwrap();
}

#[test]
fn fresh_worker_executes_catalog_planned_trigger_task() {
    let (fixture, mut store) = Fixture::new("catalog");
    submit(&mut store, "predecessor", LossPolicy::Hold);
    let owner = store.register_worker("held-parent").unwrap();
    store
        .claim(&id("predecessor"), &owner, LONG_LEASE)
        .unwrap()
        .unwrap();
    store
        .submit_after(
            &Invocation {
                id: id("blocked"),
                definition: blob_digest(b"blocked definition"),
                inputs: blob_digest(b"blocked inputs"),
                output_contract: blob_digest(b"ordinary-return"),
                loss_policy: LossPolicy::Hold,
            },
            None,
            &["predecessor".into()],
        )
        .unwrap();
    let cut = CatalogTaskCut {
        task: "catalog-task".into(),
        definition: blob_digest(b"catalog definition"),
        inputs: blob_digest(b"catalog inputs"),
        output_contract: blob_digest(b"ordinary-return"),
    };
    let request = TriggerRequest::for_catalog_task("request", &cut).unwrap();
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: "sensor".into(),
            id: "first".into(),
            expected_revision: 0,
            next_cursor: vec![],
            requests: vec![request.clone()],
        })
        .unwrap();
    let run = store.create_or_get_trigger_run("sensor", &request).unwrap();
    assert!(store.plan_catalog_trigger_task(&run).unwrap().is_none());
    store.publish_catalog_task_cut(&cut).unwrap();
    let pinned = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    store.acknowledge_trigger_request(&run).unwrap();
    let first = store.ready(None, 1).unwrap();
    assert!(first.ready.is_empty());
    assert_eq!(first.next, Some(id("blocked")));
    mark(&fixture.0, "go");
    let mut worker = fixture.start("catalog-worker", "", "false", LONG_LEASE);
    worker.wait_for("body-entered");
    worker.release();
    worker.finish();
    let completion = worker.completion();
    assert_eq!(completion.fence.invocation, pinned.id);
    assert_eq!(completion.outcome, blob_digest(b"false"));
    assert_eq!(
        store
            .lookup(&completion.commit)
            .unwrap()
            .unwrap()
            .completion,
        completion
    );
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    let remaining = store.ready(None, 2).unwrap();
    assert!(remaining.ready.is_empty());
    assert_eq!(remaining.scanned, 1);
}

#[test]
fn native_cancellation_fences_a_worker_that_returns_late() {
    use flow_model::native_task::Cancellation;

    let (fixture, mut store) = Fixture::new("cancel-late");
    submit(&mut store, "cancelled", LossPolicy::Hold);
    mark(&fixture.0, "go");
    let mut worker = fixture.start("cancelled-worker", "cancelled", "stale", LONG_LEASE);
    worker.wait_for("body-entered");
    assert_eq!(
        store.cancel(&id("cancelled")).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(
        worker.child.try_wait().unwrap().is_none(),
        "native cancellation must not claim physical stop"
    );
    worker.release();
    worker.finish();
    let late = worker.completion();
    assert!(store.lookup(&late.commit).unwrap().is_none());
    assert!(store.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(
        store.recover_expired(&id("cancelled")).unwrap(),
        Recovery::Held
    );
}

#[test]
fn assessed_release_does_not_restore_a_late_workers_completion_authority() {
    use flow_model::{
        native_hold::StoppedAndAssessed,
        native_task::Cancellation,
        protected_admission::{StableKey, WriteScope, WriteSet},
    };

    let (fixture, mut store) = Fixture::new("release-late");
    let key = |value: &str| StableKey::new(value).unwrap();
    let deployment = store.deployment().clone();
    let writes = WriteSet::new(
        key(&deployment.namespace),
        &[WriteScope::Resource(key("target"))],
    )
    .unwrap();
    let invocation = |task| Invocation {
        id: id(task),
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-return"),
        loss_policy: LossPolicy::Hold,
    };
    let prior = invocation("prior");
    let next = invocation("next");
    store.submit_scoped(&prior, &writes).unwrap();
    store.submit_scoped(&next, &writes).unwrap();
    mark(&fixture.0, "go");
    let mut worker = fixture.start("prior-worker", "prior", "stale", LONG_LEASE);
    worker.wait_for("body-entered");
    assert_eq!(
        store.cancel(&prior.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let replacement = store.register_worker("replacement").unwrap();
    assert!(
        store
            .claim(&next.id, &replacement, LONG_LEASE)
            .unwrap()
            .is_none()
    );
    let request = StoppedAndAssessed {
        deployment,
        hold: store.inspect_hold(&prior.id).unwrap().unwrap(),
        actor: key("operator"),
        reason: key("fixture-target-quiesced"),
        evidence: blob_digest(b"fixture-only assessment"),
    };
    // This subprocess only waits and returns a boolean. The fixture verifier
    // stands in for destination evidence, not a physical-stop assertion.
    let mut peer = SqliteTaskStore::open(&fixture.db()).unwrap();
    let receipt = store
        .release_stopped_and_assessed(&request, |candidate| {
            assert_eq!(candidate, &request);
            // This independent write would block if assessment ran inside the
            // release command's immediate write transaction.
            peer.register_worker("assessment-fixture").unwrap();
            true
        })
        .unwrap();
    assert!(receipt.release_generation > receipt.hold_generation);
    assert!(
        store
            .claim(&next.id, &replacement, LONG_LEASE)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store.recover_expired(&prior.id).unwrap(),
        Recovery::ExclusionReleased
    );
    worker.release();
    worker.finish();
    let late = worker.completion();
    assert!(store.lookup(&late.commit).unwrap().is_none());
    assert!(store.pending_outcomes(1).unwrap().is_empty());
}

#[test]
fn synchronized_same_task_race_and_receipt_replay() {
    let (fixture, mut store) = Fixture::new("race");
    submit(&mut store, "one", LossPolicy::Hold);
    let mut a = fixture.start("a", "one", "race", LONG_LEASE);
    let mut b = fixture.start("b", "one", "race", LONG_LEASE);
    a.wait_for("ready-to-claim");
    b.wait_for("ready-to-claim");
    mark(&fixture.0, "go");

    // The loser observes denial while the winner is still inside its body, not
    // merely after the winner has already accepted the task.
    let a_won = until("one claim winner and a denied contender", || {
        if a.dir.join("body-entered").exists() && b.dir.join("not-admitted").exists() {
            Some(true)
        } else if b.dir.join("body-entered").exists() && a.dir.join("not-admitted").exists() {
            Some(false)
        } else {
            assert!(
                !(a.dir.join("body-entered").exists() && b.dir.join("body-entered").exists()),
                "both workers dispatched the same task"
            );
            for worker in [&mut a, &mut b] {
                if let Some(status) = worker.child.try_wait().unwrap() {
                    assert!(
                        status.success(),
                        "worker exited during claim race: {status}"
                    );
                }
            }
            None
        }
    });
    let (winner, loser) = if a_won {
        (&mut a, &mut b)
    } else {
        (&mut b, &mut a)
    };
    loser.finish();
    assert!(!loser.dir.join("body-entered").exists());
    assert!(
        store.ready(None, 1).unwrap().scanned == 0,
        "claim not visible from a second connection"
    );
    winner.release();
    winner.finish();
    let original = winner.completion();
    assert_eq!(original.fence.epoch, 1);
    assert_eq!(original.status, OutcomeStatus::Succeeded);
    assert_eq!(original.outcome, blob_digest(b"false"));

    // Only the request envelope was handed back, not the acceptance receipt.
    drop(store);
    let mut reopened = SqliteTaskStore::open(&fixture.db()).unwrap();
    let receipt = reopened.lookup(&original.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, original);
    assert_eq!(reopened.complete(&original).unwrap(), receipt);
    let mut changed = original.clone();
    changed.outcome = blob_digest(b"changed");
    assert_rejection(
        reopened.complete(&changed).unwrap_err(),
        Rejection::Conflict,
    );
    assert_eq!(reopened.lookup(&original.commit).unwrap(), Some(receipt));
}

#[test]
fn independent_same_run_bodies_overlap_and_false_and_none_succeed() {
    let (fixture, mut store) = Fixture::new("parallel");
    submit(&mut store, "false", LossPolicy::Hold);
    submit(&mut store, "none", LossPolicy::Hold);
    mark(&fixture.0, "go");
    let mut a = fixture.start("first", "false", "false", LONG_LEASE);
    a.wait_for("body-entered");
    let mut b = fixture.start("joining", "none", "none", LONG_LEASE);
    b.wait_for("body-entered");
    // Even acceptance can commit on the joining worker while the first body is held.
    b.release();
    b.finish();
    let none = b.completion();
    assert_eq!(none.status, OutcomeStatus::Succeeded);
    assert_eq!(none.outcome, blob_digest(b"null"));
    assert_eq!(
        store.lookup(&none.commit).unwrap().unwrap().completion,
        none
    );
    assert!(a.child.try_wait().unwrap().is_none());

    a.release();
    a.finish();
    let returned_false = a.completion();
    assert_eq!(returned_false.status, OutcomeStatus::Succeeded);
    assert_eq!(returned_false.outcome, blob_digest(b"false"));
    assert_eq!(
        store
            .lookup(&returned_false.commit)
            .unwrap()
            .unwrap()
            .completion,
        returned_false
    );
    assert_ne!(
        none.fence.worker_incarnation,
        returned_false.fence.worker_incarnation
    );
    assert_eq!(
        none.fence.invocation.run,
        returned_false.fence.invocation.run
    );
}

fn recover(store: &mut SqliteTaskStore, expected: &str, recovery: Recovery) {
    until("authoritative lease recovery", || {
        let key = store.expired(1).unwrap().into_iter().next()?;
        assert_eq!(key, id(expected));
        assert_eq!(store.recover_expired(&key).unwrap(), recovery);
        Some(())
    });
}

#[cfg(target_os = "linux")]
mod replacement {
    use super::*;
    use flow_model::{
        Error,
        artifact_ref::ArtifactRef,
        native_task::PredecessorEvidence,
        result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    };
    use flow_runtime::replacement_worker::{
        HandoffError, ReplacementArtifacts, ReplacementWorker, VerifiedReturn,
    };
    use flow_store::{native_artifacts::LocalArtifacts, worker_checkpoint::WorkerCheckpointReads};
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
    const INPUT: &[u8] = b"exact predecessor result";
    const STATE: &[u8] = b"exact first worker state";

    #[derive(Clone, Copy, Debug)]
    enum Damage {
        None,
        NoPin,
        MissingInput,
        CorruptInput,
        MissingState,
        CorruptState,
    }

    #[test]
    fn replacement_reads_exact_retained_input_and_checkpoint_after_authoritative_expiry() {
        handoff(Damage::None);
    }

    #[test]
    fn replacement_never_cold_starts_when_retained_state_or_input_is_unusable() {
        std::thread::scope(|scope| {
            for damage in [
                Damage::NoPin,
                Damage::MissingInput,
                Damage::CorruptInput,
                Damage::MissingState,
                Damage::CorruptState,
            ] {
                scope.spawn(move || handoff(damage));
            }
        });
    }

    fn handoff(damage: Damage) {
        let (fixture, mut planner) = Fixture::with_namespace(&format!("handoff-{damage:?}"), WS);
        let root = fixture.0.canonicalize().unwrap().join("cas");
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let provisioning_cas = LocalArtifacts::initialize(&root, WS).unwrap();
        let deadline = || Instant::now() + DEADLINE;
        let input = provisioning_cas.install(INPUT, 1024, deadline()).unwrap();

        let invocation = Invocation {
            id: id("consumer"),
            definition: blob_digest(b"resume exact state"),
            inputs: blob_digest(b"required predecessor"),
            output_contract: blob_digest(b"ordinary return"),
            loss_policy: LossPolicy::RetrySafe,
        };
        let predecessors = vec!["producer".to_string()];
        submit(&mut planner, "producer", LossPolicy::Hold);
        planner
            .submit_after(&invocation, None, &predecessors)
            .unwrap();
        let producer_worker = planner.register_worker("producer").unwrap();
        let production = planner
            .claim(&id("producer"), &producer_worker, LONG_LEASE)
            .unwrap()
            .unwrap();
        let bundle = return_bundle(ReturnValue::Artifact(input.clone()));
        let predecessor = planner
            .complete_local_bundle(
                &Completion {
                    fence: production.fence,
                    commit: "exact-producer-commit".into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: bundle.outcome_digest(),
                },
                &bundle,
                &provisioning_cas,
                1024,
                deadline(),
            )
            .unwrap();

        let mut first = SqliteTaskStore::open(&fixture.db()).unwrap();
        let first_worker = first.register_worker("consumer").unwrap();
        let writer_cas = LocalArtifacts::open(&root, WS).unwrap();
        let checkpoint = writer_cas.install(STATE, 1024, deadline()).unwrap();
        let original = first
            .claim(&invocation.id, &first_worker, 1500)
            .unwrap()
            .unwrap();
        let pin = (!matches!(damage, Damage::NoPin)).then(|| {
            first
                .commit_worker_checkpoint(&original.fence, &checkpoint, &writer_cas, deadline())
                .unwrap()
        });
        assert_eq!(
            planner.pending_outcomes(10).unwrap(),
            std::slice::from_ref(&predecessor.completion.commit)
        );
        recover(&mut planner, "consumer", Recovery::Ready);

        let object =
            |reference: &ArtifactRef| root.join(WS).join(reference.local_blob_name().unwrap());
        let corrupt = |reference: &ArtifactRef, length| {
            let path = object(reference);
            fs::remove_file(&path).unwrap();
            fs::write(&path, vec![b'x'; length]).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o400)).unwrap();
        };
        let expected_error = match damage {
            Damage::None => None,
            Damage::NoPin => Some("REPLACEMENT_CHECKPOINT_MISSING"),
            Damage::MissingInput => {
                fs::remove_file(object(&input)).unwrap();
                Some("ARTIFACT_UNAVAILABLE")
            }
            Damage::CorruptInput => {
                corrupt(&input, INPUT.len());
                Some("ARTIFACT_DIGEST_MISMATCH")
            }
            Damage::MissingState => {
                fs::remove_file(object(&checkpoint)).unwrap();
                Some("ARTIFACT_UNAVAILABLE")
            }
            Damage::CorruptState => {
                corrupt(&checkpoint, STATE.len());
                Some("ARTIFACT_DIGEST_MISMATCH")
            }
        };

        let mut replacement = SqliteTaskStore::open(&fixture.db()).unwrap();
        let replacement_worker = replacement.register_worker("consumer").unwrap();
        assert_ne!(replacement_worker, first_worker);
        let reader_cas = LocalArtifacts::open(&root, WS).unwrap();
        let runner = ReplacementWorker::new(
            replacement.deployment(),
            &invocation,
            &predecessors,
            ReplacementArtifacts::local(&reader_cas),
        )
        .unwrap();
        let returned = runner.dispatch(
            &mut replacement,
            &invocation.id,
            &replacement_worker,
            LONG_LEASE,
            deadline(),
            |inputs| {
                assert!(expected_error.is_none(), "no cold start for {damage:?}");
                assert_eq!(inputs.admission.fence.epoch, 2);
                assert_eq!(
                    inputs.admission.fence.worker_incarnation,
                    replacement_worker
                );
                assert_eq!(
                    inputs.admission.predecessors,
                    [PredecessorEvidence {
                        task: "producer".into(),
                        commit: predecessor.completion.commit.clone(),
                        outcome: predecessor.completion.outcome.clone(),
                    }]
                );
                let [retained] = inputs.predecessors.as_slice() else {
                    panic!("expected one exact predecessor")
                };
                assert_eq!(retained.receipt, predecessor);
                let VerifiedReturn::Artifact { reference, bytes } = &retained.value else {
                    panic!("missing exact predecessor bytes")
                };
                assert_eq!(reference, &input);
                assert_eq!(bytes.as_slice(), INPUT);
                let verified = inputs.checkpoint.expect("no cold start on replacement");
                assert_eq!(Some(verified.pin), pin);
                assert_eq!(verified.bytes.as_slice(), STATE);
                // No control transaction spans dispatch: an independent writer can
                // renew the replacement's exact live fence here.
                planner.renew(&inputs.admission.fence, LONG_LEASE).unwrap();
                inputs.admission.fence
            },
        );

        assert_rejection(
            first.checkpoint_for_fence(&original.fence).unwrap_err(),
            Rejection::Stale,
        );
        let result_bundle = return_bundle(ReturnValue::Bool(false));
        let mut completed = Completion {
            fence: original.fence,
            commit: "consumer-result".into(),
            status: OutcomeStatus::Succeeded,
            outcome: result_bundle.outcome_digest(),
        };
        assert_rejection(
            first
                .complete_bundle(&completed, &result_bundle)
                .unwrap_err(),
            Rejection::Stale,
        );
        assert!(planner.lookup(&completed.commit).unwrap().is_none());
        if let Some(expected) = expected_error {
            assert!(
                matches!(returned, Err(HandoffError::Inputs(Error(actual))) if actual == expected),
                "{damage:?}: {returned:?}"
            );
            assert_eq!(
                planner.pending_outcomes(10).unwrap(),
                [predecessor.completion.commit]
            );
        } else {
            completed.fence = returned.unwrap().expect("replacement dispatched");
            let receipt = replacement
                .complete_bundle(&completed, &result_bundle)
                .unwrap();
            assert_eq!(planner.lookup(&completed.commit).unwrap(), Some(receipt));
        }
    }

    fn return_bundle(value: ReturnValue) -> ResultBundle {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(value),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    }
}

#[test]
fn loss_fences_late_body_and_fresh_discovery_progresses_past_a_hold() {
    let (fixture, mut store) = Fixture::new("recovery");
    submit(&mut store, "hold", LossPolicy::Hold);
    submit(&mut store, "lost", LossPolicy::RetrySafe);
    submit(&mut store, "retry", LossPolicy::RetrySafe);
    mark(&fixture.0, "go");
    let mut crashed = fixture.start("crashed", "hold", "false", EXPIRING_LEASE);
    crashed.wait_for("body-entered");
    crashed.child.kill().unwrap();
    assert!(!crashed.child.wait().unwrap().success());
    drop(store);
    let mut store = SqliteTaskStore::open(&fixture.db()).unwrap();
    recover(&mut store, "hold", Recovery::Held);

    let mut lost = fixture.start("lost", "lost", "false", EXPIRING_LEASE);
    lost.wait_for("body-entered");
    lost.child.kill().unwrap();
    assert!(!lost.child.wait().unwrap().success());
    recover(&mut store, "lost", Recovery::Ready);
    let mut replacement = fixture.start("replacement", "", "none", LONG_LEASE);
    replacement.wait_for("body-entered");
    replacement.release();
    replacement.finish();
    let replaced = replacement.completion();
    assert_eq!(replaced.fence.invocation, id("lost"));
    assert_eq!(replaced.fence.epoch, 2);

    let mut old = fixture.start("old", "retry", "stale", EXPIRING_LEASE);
    old.wait_for("body-entered");
    recover(&mut store, "retry", Recovery::Ready);
    drop(store);
    // No hint, old cursor, or task ID is forwarded to the new process. A new
    // connection discovers the recovered task in an authoritative fresh sweep.
    let mut fresh = fixture.start("fresh", "", "none", LONG_LEASE);
    fresh.wait_for("body-entered");
    fresh.release();
    fresh.finish();
    let accepted = fresh.completion();
    assert_eq!(accepted.fence.invocation, id("retry"));

    old.release();
    old.finish();
    let stale = old.completion();
    assert_eq!(stale.fence.invocation, accepted.fence.invocation);
    assert_ne!(stale.fence.attempt, accepted.fence.attempt);
    assert!(stale.fence.epoch < accepted.fence.epoch);
    let mut reopened = SqliteTaskStore::open(&fixture.db()).unwrap();
    assert_eq!(reopened.lookup(&stale.commit).unwrap(), None);
    assert_eq!(
        reopened
            .lookup(&accepted.commit)
            .unwrap()
            .unwrap()
            .completion,
        accepted
    );
    assert_eq!(reopened.ready(None, 1).unwrap().scanned, 0);
    let worker = reopened.register_worker("hold-check").unwrap();
    assert_eq!(
        reopened.claim(&id("hold"), &worker, LONG_LEASE).unwrap(),
        None
    );
}
