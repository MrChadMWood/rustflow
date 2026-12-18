//! A placed local-CAS consumer of a custom-codec object is the authored
//! checkpoint root: Hold by default, or `RetrySafe` re-entry from the
//! committed checkpoint after a lost continuation, bounded to epoch 4.

use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    native_task::Fence,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store::native_task::local_preview::{OrdinaryInputBindings, input_bindings_digest};
use flow_store_postgres::owned_control::{Acceptance, Control};
use std::{os::unix::fs::DirBuilderExt, path::Path, time::Instant};

const OBJECT: &[u8] = b"point:-7:original";
const CHECKPOINT: &[u8] = br#"{"point":"checked"}"#;

struct Cleanup(std::path::PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

struct Fixture {
    url: String,
    admin: Client,
    store: PostgresTasks,
    control: Control,
    accept: Acceptance,
    readback: Acceptance,
    cas: LocalArtifacts,
    _cleanup: Cleanup,
    objects: ObjectPlan,
    inputs: OrdinaryInputBindings,
    producer: Invocation,
    consumer: Invocation,
    bindings: BTreeMap<String, TaskPlacement>,
}

impl Fixture {
    fn new(key: &str, loss_policy: LossPolicy) -> Self {
        let url = std::env::var(key).unwrap();
        let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
        let mut config: tokio_postgres::Config = url.parse().unwrap();
        config.ssl_mode(tokio_postgres::config::SslMode::Disable);
        let root = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "object-checkpoint-cas-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap();
        let cleanup = Cleanup(root.clone());
        let cas = LocalArtifacts::initialize(&root, NAMESPACE).unwrap();
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id: CodecId::Custom,
                    version: 1,
                    max_bytes: 1024,
                    module: Some("rf_object_fixture.codec".into()),
                },
            )]),
        };
        let inputs: OrdinaryInputBindings = BTreeMap::from([
            ("producer".into(), BTreeMap::new()),
            (
                "consumer".into(),
                BTreeMap::from([("value".into(), "producer".into())]),
            ),
        ]);
        let [producer, consumer] = ["producer", "consumer"].map(|name| {
            let mut invocation = task(name);
            invocation.output_contract = PostgresTasks::local_json_output_contract(&objects);
            invocation.inputs = input_bindings_digest(&inputs[name]).unwrap();
            invocation
        });
        let mut consumer = consumer;
        consumer.loss_policy = loss_policy;
        let bindings = ["producer", "consumer"]
            .map(|name| {
                (
                    name.to_string(),
                    TaskPlacement {
                        runtime: None,
                        task: name.into(),
                        capabilities: BTreeSet::new(),
                    },
                )
            })
            .into();
        let store = call(PostgresTasks::initialize_local_preview(connect(&url)));
        let deployment = store.deployment().clone();
        let socket = Path::new(&socket);
        let control = call(Control::attach(
            socket,
            &config,
            deployment.clone(),
            deadline(),
        ));
        // As the installed worker does, keep the acceptance owner after a
        // definitive stale-fence refusal.
        let attach = || {
            call(Acceptance::attach(
                socket,
                &config,
                deployment.clone(),
                deadline(),
            ))
            .retain_after_stale_refusal()
        };
        Self {
            admin: connect(&url),
            url,
            store,
            control,
            accept: attach(),
            readback: attach(),
            cas,
            _cleanup: cleanup,
            objects,
            inputs,
            producer,
            consumer,
            bindings,
        }
    }

    fn policy(&self, slot: &str) -> PolicySnapshot {
        PolicySnapshot {
            tasks: self.bindings.keys().cloned().collect(),
            workers: BTreeMap::from([(
                slot.into(),
                WorkerFacts {
                    slot: slot.into(),
                    supported: [&self.producer, &self.consumer]
                        .map(|invocation| DefinitionRevision {
                            task: invocation.id.task.clone(),
                            revision: invocation.definition.clone(),
                        })
                        .into(),
                    ..WorkerFacts::default()
                },
            )]),
            ..PolicySnapshot::default()
        }
    }

    /// Install the graph (`None`) or replace the policy of the exact cut.
    fn place(&mut self, slot: &str, expected: Option<i64>) -> (i64, String) {
        let plan = plan(&self.producer, &self.consumer);
        let cut = expected.map(|revision| {
            call(self.store.verify_local_object_checkpoint_placement(
                &plan,
                &self.bindings,
                revision,
                &self.objects,
                &self.consumer.id,
            ))
        });
        let (revision, workers) = call(self.store.configure_local_object_checkpoint_placement(
            &plan,
            &self.bindings,
            expected.zip(cut.as_deref()),
            &self.policy(slot),
            (&self.objects, &self.inputs, &self.consumer.id),
        ));
        (revision, workers[slot].clone())
    }

    /// Accept the producer's custom-codec object from verified CAS bytes.
    fn produce(&mut self, revision: i64, worker: &str) -> Completion {
        let admitted = call(self.control.claim_placed_json(
            &self.producer.id,
            worker,
            60_000,
            revision,
            deadline(),
        ))
        .unwrap();
        let reference = self.cas.install(OBJECT, 1024, deadline()).unwrap();
        assert_eq!(
            reference,
            ArtifactRef::local(NAMESPACE, &blob_digest(OBJECT), OBJECT.len() as u64).unwrap()
        );
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            commit: format!("local:{}", admitted.fence.attempt),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        call(self.accept.complete_preview_json_object(
            &completion,
            &bundle,
            (&self.cas, 1024),
            true,
            deadline(),
            deadline,
        ));
        completion
    }

    /// Run the first segment on `worker` and commit its checkpoint.
    fn defer(&mut self, revision: i64, worker: &str, producer: &Completion) -> (Fence, i64) {
        let first = call(self.control.claim_placed_json(
            &self.consumer.id,
            worker,
            60_000,
            revision,
            deadline(),
        ))
        .unwrap();
        assert_eq!(first.fence.epoch, 1);
        assert_eq!(first.predecessors.len(), 1);
        assert_eq!(first.predecessors[0].commit, producer.commit);
        let ack =
            call(
                self.accept
                    .defer_ordinary_preview(&first.fence, 50, CHECKPOINT, deadline()),
            );
        // The exact end is idempotent; a different checkpoint conflicts.
        assert_eq!(
            call(
                self.accept
                    .defer_ordinary_preview(&first.fence, 50, CHECKPOINT, deadline())
            ),
            ack
        );
        assert!(matches!(
            self.store.defer_ordinary_preview(&first.fence, 50, b"{}"),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            call(
                self.readback
                    .lookup_preview_deferral(&first.fence, 50, CHECKPOINT, deadline())
            ),
            Some(ack.clone())
        );
        (first.fence, ack.eligible_at_ms)
    }

    fn snapshot(&mut self) -> Vec<TaskSnapshot> {
        call(self.control.placed_json_snapshot(deadline())).1
    }

    fn wait_until(&mut self, at_ms: i64) {
        let wait: i64 = self
            .admin
            .query_one(
                "SELECT greatest(0,$1 - floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint)",
                &[&at_ms],
            )
            .unwrap()
            .get(0);
        thread::sleep(Duration::from_millis(wait as u64 + 5));
    }

    fn continuation(&mut self, worker: &str, lease: u32, revision: i64) -> Admission {
        let (admitted, bytes) = call(self.control.claim_preview_continuation(
            &self.consumer.id,
            worker,
            lease,
            Some(revision),
            deadline(),
        ))
        .unwrap();
        assert_eq!(bytes, CHECKPOINT);
        admitted
    }

    fn attempts(&mut self) -> Vec<(i64, String)> {
        self.admin
            .query(
                "SELECT epoch, state FROM flow_native_v1.attempt WHERE task='consumer' ORDER BY epoch",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    }

    fn receipts(&mut self) -> i64 {
        self.admin
            .query_one(
                "SELECT count(*) FROM flow_native_v1.acceptance WHERE task='consumer'",
                &[],
            )
            .unwrap()
            .get(0)
    }
}

fn plan<'a>(producer: &'a Invocation, consumer: &'a Invocation) -> [PreviewSubmission<'a>; 2] {
    [
        PreviewSubmission {
            invocation: producer,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: consumer,
            predecessors: std::slice::from_ref(&producer.id.task),
            retry: None,
        },
    ]
}

fn answer(fence: &Fence) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(42)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    (
        Completion {
            commit: format!("local:{}", fence.attempt),
            fence: fence.clone(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        bundle,
    )
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and socket"]
fn placed_object_checkpoint_reenters_with_exact_inputs() {
    let mut fixture = Fixture::new(
        "RUSTFLOW_TEST_POSTGRES_OBJECT_CHECKPOINT",
        LossPolicy::RetrySafe,
    );

    // A consumer with its own codec, a configured S3 graph or a consumer
    // without an object input is not an object checkpoint root.
    {
        let plan = plan(&fixture.producer, &fixture.consumer);
        let mut coded = fixture.objects.clone();
        coded
            .outputs
            .insert("consumer".into(), coded.outputs["producer"].clone());
        assert!(
            fixture
                .store
                .configure_local_object_checkpoint_placement(
                    &plan,
                    &fixture.bindings,
                    None,
                    &fixture.policy("original"),
                    (&coded, &fixture.inputs, &fixture.consumer.id),
                )
                .is_err()
        );
        let mut s3 = PostgresTasks::open_local_preview(connect(&fixture.url)).unwrap();
        s3.set_managed_object_storage(flow_store_postgres::ManagedObjectStorage::VersionedS3);
        assert!(
            s3.configure_local_object_checkpoint_placement(
                &plan,
                &fixture.bindings,
                None,
                &fixture.policy("original"),
                (&fixture.objects, &fixture.inputs, &fixture.consumer.id),
            )
            .is_err()
        );
        // The same graph as an ordinary placed object graph refuses the
        // checkpoint root's retry-safe declaration.
        assert!(
            fixture
                .store
                .configure_local_json_placement(
                    &plan,
                    &fixture.bindings,
                    None,
                    &fixture.policy("original"),
                    &fixture.objects,
                    Some(&fixture.inputs),
                )
                .is_err()
        );
    }
    assert_eq!(counts(&mut fixture.admin), (0, 0, 0, 0));

    let (v1, original) = fixture.place("original", None);
    let produced = fixture.produce(v1, &original);
    let (writer, eligible) = fixture.defer(v1, &original, &produced);
    assert!(matches!(
        state(&fixture.snapshot(), "consumer"),
        TaskState::Deferred { eligible_at_ms } if *eligible_at_ms == eligible
    ));
    // The checkpoint root's own scalar acceptance and a second first-segment
    // claim are both refused once the segment ended.
    let (stale, stale_bundle) = answer(&writer);
    let refused =
        fixture
            .accept
            .complete_preview_json_inline(&stale, Some(&stale_bundle), true, deadline());
    assert!(
        matches!(refused, Err(Error::Rejected(Rejection::Stale))),
        "{refused:?}"
    );
    assert!(
        call(fixture.control.claim_placed_json(
            &fixture.consumer.id,
            &original,
            60_000,
            v1,
            deadline()
        ))
        .is_none()
    );

    // The continuation runs on a replacement cohort with the same exact
    // object input and the original checkpoint bytes. Lose it.
    let (v2, segment) = fixture.place("segment", Some(v1));
    fixture.wait_until(eligible);
    let lost = fixture.continuation(&segment, 100, v2);
    assert_eq!(lost.fence.epoch, 2);
    assert_eq!(lost.predecessors[0].commit, produced.commit);
    thread::sleep(Duration::from_millis(120));
    assert_eq!(
        call(fixture.store.recover_expired(&fixture.consumer.id)),
        Recovery::Ready
    );
    assert!(matches!(
        state(&fixture.snapshot(), "consumer"),
        TaskState::Deferred { .. }
    ));
    // The fenced lost continuation can no longer complete.
    let (late, late_bundle) = answer(&lost.fence);
    assert!(matches!(
        fixture
            .accept
            .complete_preview_json_inline(&late, Some(&late_bundle), true, deadline()),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // A replacement re-enters the same committed checkpoint on epoch 3.
    let (v3, after) = fixture.place("after", Some(v2));
    let reentered = fixture.continuation(&after, 60_000, v3);
    assert_eq!(reentered.fence.epoch, 3);
    assert_eq!(reentered.predecessors, lost.predecessors);
    assert_ne!(reentered.fence.attempt, lost.fence.attempt);
    let (completion, bundle) = answer(&reentered.fence);
    let receipt =
        fixture
            .accept
            .complete_preview_json_inline(&completion, Some(&bundle), true, deadline());
    let receipt = call(receipt);
    // Exact replay returns the original receipt; it is accepted once.
    assert_eq!(
        call(
            fixture
                .readback
                .lookup_preview_json(&completion, Some(&bundle), true, deadline())
        ),
        Some(receipt.clone())
    );
    assert_eq!(fixture.receipts(), 1);
    assert_eq!(
        fixture.attempts(),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "complete".into())
        ]
    );
    assert!(matches!(
        state(&fixture.snapshot(), "consumer"),
        TaskState::Succeeded { .. }
    ));
    // A further replacement finds nothing to run and keeps the history.
    let (v4, again) = fixture.place("again", Some(v3));
    assert!(
        call(fixture.control.claim_preview_continuation(
            &fixture.consumer.id,
            &again,
            60_000,
            Some(v4),
            deadline()
        ))
        .is_none()
    );
    let passive = call(PostgresTasks::inspect_local_preview(&mut fixture.admin));
    assert!(matches!(
        state(&passive.tasks, "consumer"),
        TaskState::Succeeded { .. }
    ));
    // The checkpoint history and its object inputs have no passive copy route.
    assert!(matches!(
        PostgresTasks::local_preview_recovery_status(&mut fixture.admin),
        Err(Error::UnsupportedFormat)
    ));
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and socket"]
fn placed_object_checkpoint_holds_by_default_and_bounds_reentry() {
    // Default Hold: a lost continuation stays held across replacement.
    let mut held = Fixture::new(
        "RUSTFLOW_TEST_POSTGRES_OBJECT_CHECKPOINT_HOLD",
        LossPolicy::Hold,
    );
    let (v1, original) = held.place("original", None);
    let produced = held.produce(v1, &original);
    let (_, eligible) = held.defer(v1, &original, &produced);
    let (v2, segment) = held.place("segment", Some(v1));
    held.wait_until(eligible);
    held.continuation(&segment, 100, v2);
    thread::sleep(Duration::from_millis(120));
    assert_eq!(
        call(held.store.recover_expired(&held.consumer.id)),
        Recovery::Held
    );
    let (v3, after) = held.place("after", Some(v2));
    assert!(
        call(held.control.claim_preview_continuation(
            &held.consumer.id,
            &after,
            60_000,
            Some(v3),
            deadline()
        ))
        .is_none()
    );
    assert!(matches!(
        state(&held.snapshot(), "consumer"),
        TaskState::Held
    ));
    assert_eq!(
        held.attempts(),
        [(1, "deferred".into()), (2, "held".into())]
    );
    assert_eq!(held.receipts(), 0);

    // RetrySafe: a lost first segment (nothing committed) stays held, and
    // re-entry stops after epoch 4.
    let mut first = Fixture::new(
        "RUSTFLOW_TEST_POSTGRES_OBJECT_CHECKPOINT_FIRST",
        LossPolicy::RetrySafe,
    );
    let (v1, original) = first.place("original", None);
    first.produce(v1, &original);
    call(
        first
            .control
            .claim_placed_json(&first.consumer.id, &original, 100, v1, deadline()),
    )
    .unwrap();
    thread::sleep(Duration::from_millis(120));
    assert_eq!(
        call(first.store.recover_expired(&first.consumer.id)),
        Recovery::Held
    );
    assert_eq!(first.attempts(), [(1, "held".into())]);

    let mut ceiling = Fixture::new(
        "RUSTFLOW_TEST_POSTGRES_OBJECT_CHECKPOINT_CEILING",
        LossPolicy::RetrySafe,
    );
    let (mut revision, original) = ceiling.place("original", None);
    let produced = ceiling.produce(revision, &original);
    let (_, eligible) = ceiling.defer(revision, &original, &produced);
    ceiling.wait_until(eligible);
    for (epoch, expected) in [
        (2, Recovery::Ready),
        (3, Recovery::Ready),
        (4, Recovery::Held),
    ] {
        let (next, worker) = ceiling.place(&format!("slot-{epoch}"), Some(revision));
        revision = next;
        let lost = ceiling.continuation(&worker, 100, revision);
        assert_eq!(lost.fence.epoch, epoch);
        assert_eq!(lost.predecessors[0].commit, produced.commit);
        thread::sleep(Duration::from_millis(120));
        assert_eq!(
            call(ceiling.store.recover_expired(&ceiling.consumer.id)),
            expected
        );
    }
    assert_eq!(
        ceiling.attempts(),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "expired".into()),
            (4, "held".into())
        ]
    );
    assert!(matches!(
        state(&ceiling.snapshot(), "consumer"),
        TaskState::Held
    ));
    assert_eq!(ceiling.receipts(), 0);
}
