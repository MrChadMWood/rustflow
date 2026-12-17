use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    Limits,
    identity::blob_digest,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    workflow::partitions::ports::TaskOwner,
};
use std::{collections::BTreeMap, fs, io::Write, time::Duration};

const LEFT: &[u8] = b"false";
const RIGHT: &[u8] = b"42";

struct Fanout {
    producer: Invocation,
    contract: NamedReturnContract,
    consumers: [(Invocation, LocalNamedInput); 2],
}

impl Fanout {
    fn new(right_codec: CodecId) -> Self {
        let revision = blob_digest(b"exact authored named fanout");
        let owner = TaskOwner::new(
            &format!("definition:{revision}"),
            "producer",
            Limits {
                bytes: 128,
                depth: 4,
                nodes: 32,
                integer_digits: 20,
            },
        )
        .unwrap();
        let contract = NamedReturnContract::new(
            owner,
            [("left", CodecId::Json), ("right", right_codec)]
                .into_iter()
                .map(|(slot, id)| {
                    (
                        slot.into(),
                        ObjectCodec {
                            id,
                            version: 1,
                            max_bytes: 16,
                            module: None,
                        },
                    )
                })
                .collect(),
        )
        .unwrap();
        let producer = Invocation {
            id: InvocationId {
                run: local_preview::RUN.into(),
                revision: revision.clone(),
                task: "producer".into(),
            },
            definition: revision,
            inputs: local_preview::input_bindings_digest(&BTreeMap::new()).unwrap(),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let consumers = [("a_left", "left"), ("b_right", "right")].map(|(task, slot)| {
            let input = LocalNamedInput::new_stock("value", &producer.id, &contract, slot).unwrap();
            let consumer = Invocation {
                id: InvocationId {
                    task: task.into(),
                    ..producer.id.clone()
                },
                inputs: input.digest(),
                output_contract: local_preview::output_contract(),
                ..producer.clone()
            };
            (consumer, input)
        });
        Self {
            producer,
            contract,
            consumers,
        }
    }

    fn dependencies(&self) -> [(&Invocation, &LocalNamedInput); 2] {
        self.consumers
            .each_ref()
            .map(|(consumer, input)| (consumer, input))
    }

    fn pin(&self, db: &SqliteTaskStore, task: &str) -> Result<StockNamedRerunSource> {
        db.prepare_stock_named_rerun_source(
            &self.producer,
            &self.contract,
            &self.dependencies(),
            task,
        )
    }

    fn accept_producer(
        &self,
        store: &mut SqliteTaskStore,
        worker: &str,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> (Receipt, NamedReturnBundle) {
        let mut attempt = store
            .claim_stock_named_producer(&self.producer, &self.contract, worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap();
        for (writer, data) in attempt.writers().unwrap().into_iter().zip([LEFT, RIGHT]) {
            fs::File::from(writer).write_all(data).unwrap();
        }
        attempt
            .install(
                &BTreeMap::from([
                    ("left".into(), LEFT.len() as u64),
                    ("right".into(), RIGHT.len() as u64),
                ]),
                cas,
                deadline,
            )
            .unwrap();
        let receipt = store
            .complete_local_named_staged(&attempt, cas, deadline)
            .unwrap();
        (receipt, attempt.installed_bundle().unwrap().clone())
    }

    fn accept_sibling(&self, store: &mut SqliteTaskStore, attempt: &LocalNamedConsumer) -> Receipt {
        let result = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(42)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        store
            .complete_local_named_consumer(attempt, Some(&result), None)
            .unwrap()
    }
}

#[test]
fn stock_named_graph_cannot_be_retrofitted_with_placement() {
    use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};

    let scratch = Scratch::new("named-placement-boundary");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("named.sqlite"), NAMESPACE).unwrap();
    let fanout = Fanout::new(CodecId::Json);
    store
        .submit_stock_named_dependencies(&fanout.producer, &fanout.contract, &fanout.dependencies())
        .unwrap();
    assert!(matches!(
        store.cancel_local_preview_task("a_left"),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let worker = store.register_worker("named-worker").unwrap();
    let tasks = [
        &fanout.producer,
        &fanout.consumers[0].0,
        &fanout.consumers[1].0,
    ];
    let policy = PolicySnapshot {
        tasks: tasks.iter().map(|task| task.id.task.clone()).collect(),
        workers: BTreeMap::from([(
            worker,
            WorkerFacts {
                slot: "named-worker".into(),
                supported: tasks
                    .iter()
                    .map(|task| DefinitionRevision {
                        task: task.id.task.clone(),
                        revision: task.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    assert!(policy.encode_for_activation().is_ok());
    assert!(matches!(
        store.activate_placement(None, &policy),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(placement::head(&store.conn).unwrap(), None);

    let binding = TaskPlacement {
        runtime: None,
        task: fanout.producer.id.task.clone(),
        capabilities: Default::default(),
    }
    .encode_for_submit()
    .unwrap();
    let error = store
        .conn
        .execute(
            "UPDATE invocation SET placement = ?1 WHERE (run, revision, task) = (?2, ?3, ?4)",
            params![
                binding,
                fanout.producer.id.run,
                fanout.producer.id.revision,
                fanout.producer.id.task
            ],
        )
        .unwrap_err();
    assert!(matches!(error, rusqlite::Error::SqliteFailure(error, _)
            if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER));
    assert!(
        store
            .verify_stock_named_dependencies(
                &fanout.producer,
                &fanout.contract,
                &fanout.dependencies()
            )
            .is_ok()
    );
}

#[test]
fn configured_stock_named_install_is_atomic_and_claims_use_the_accepted_head() {
    use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
    use flow_model::preview_submission::PreviewSubmission;

    let scratch = Scratch::new("configured-stock-named");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("named.sqlite"), NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let fanout = Fanout::new(CodecId::Json);
    let dependencies = fanout.dependencies();
    let named = (&fanout.producer, &fanout.contract, dependencies.as_slice());
    let predecessors = [fanout.producer.id.task.clone()];
    let tasks = [
        PreviewSubmission {
            invocation: &fanout.producer,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: dependencies[0].0,
            predecessors: &predecessors,
            retry: None,
        },
        PreviewSubmission {
            invocation: dependencies[1].0,
            predecessors: &predecessors,
            retry: None,
        },
    ];
    let bindings: BTreeMap<_, _> = tasks
        .iter()
        .map(|task| {
            let name = task.invocation.id.task.clone();
            let capabilities = if name == "a_left" {
                ["decode".into()].into()
            } else {
                Default::default()
            };
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name,
                    capabilities,
                },
            )
        })
        .collect();
    let snapshot = |decode| PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "worker".into(),
            WorkerFacts {
                slot: "worker".into(),
                supported: tasks
                    .iter()
                    .map(|task| DefinitionRevision {
                        task: task.invocation.id.task.clone(),
                        revision: task.invocation.definition.clone(),
                    })
                    .collect(),
                capabilities: if decode {
                    ["decode".into()].into()
                } else {
                    Default::default()
                },
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_named_install BEFORE INSERT ON invocation
         WHEN NEW.task = 'b_right' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.configure_local_named_placement(&tasks, &bindings, None, &snapshot(false), named),
        Err(CommandError::Sqlite(_))
    ));
    local_preview::require_fresh(&store.conn).unwrap();
    assert!(ordinary_inputs::read_named(&store.conn).unwrap().is_none());
    store
        .conn
        .execute_batch("DROP TRIGGER fail_named_install")
        .unwrap();
    let (first, workers) = store
        .configure_local_named_placement(&tasks, &bindings, None, &snapshot(false), named)
        .unwrap();
    assert_eq!(first, 1);
    let worker = &workers["worker"];
    fanout.accept_producer(
        &mut store,
        worker,
        &cas,
        Instant::now() + Duration::from_secs(15),
    );
    let (left, input) = dependencies[0];
    assert!(matches!(
        store.cancel(&left.id),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.claim_stock_named_consumer(left, input, worker, MAX_LEASE_MS),
        Err(CommandError::PlacementDenied(
            PlacementDenial::Incompatible(_)
        ))
    ));
    assert!(
        store
            .discover_local_preview_placement("a_left")
            .unwrap()
            .unwrap()
            .attempts
            .is_empty()
    );
    let (right, right_input) = dependencies[1];
    let original = store
        .claim_stock_named_consumer(right, right_input, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.cancel_local_preview_task("b_right"),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let (head, workers) = store
        .configure_local_named_placement(&tasks, &bindings, Some(first), &snapshot(true), named)
        .unwrap();
    assert_eq!(head, 2);
    let original_receipt = fanout.accept_sibling(&mut store, &original);
    assert_eq!(
        original_receipt.completion.fence,
        original.admission().fence
    );
    assert!(matches!(
        store.claim_stock_named_consumer(left, input, worker, MAX_LEASE_MS),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    let attempt = store
        .claim_stock_named_consumer(left, input, &workers["worker"], MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let receipt = fanout.accept_sibling(&mut store, &attempt);
    assert_eq!(receipt.completion.fence.epoch, 1);
    let producer = store
        .discover_local_preview_placement("producer")
        .unwrap()
        .unwrap();
    assert_eq!(producer.attempts[0].placement_revision, first);
    let consumer = store
        .discover_local_preview_placement("a_left")
        .unwrap()
        .unwrap();
    assert_eq!(consumer.attempts[0].placement_revision, head);
    // One snapshot answers the worker direction: every task in name order,
    // each with the same head and an explained entry for every accepted worker.
    let all = store.discover_local_preview_placements(None).unwrap();
    let names: Vec<_> = all
        .iter()
        .map(|report| report.invocation.task.as_str())
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted);
    assert!(names.contains(&"producer") && names.contains(&"a_left"));
    for report in &all {
        assert_eq!(report.placement_revision, head);
        assert_eq!(
            report
                .compatibility
                .registered_workers
                .iter()
                .map(|entry| entry.worker_incarnation.as_str())
                .collect::<Vec<_>>(),
            report
                .current_workers
                .iter()
                .map(|worker| worker.worker_incarnation.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            store
                .discover_local_preview_placement(&report.invocation.task)
                .unwrap()
                .as_ref(),
            Some(report)
        );
    }
    assert!(
        store
            .discover_local_preview_placements(Some("absent"))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn exact_source_pin_verifies_only_repaired_selected_slot_and_preserves_parent() {
    let scratch = Scratch::new("named-rerun-source");
    let path = scratch.path().join("parent.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let fanout = Fanout::new(CodecId::Json);
    assert!(fanout.pin(&reader, "a_left").is_err());
    store
        .submit_stock_named_dependencies(&fanout.producer, &fanout.contract, &fanout.dependencies())
        .unwrap();
    let worker = store.register_worker("stock-worker").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let (producer_receipt, bundle) = fanout.accept_producer(&mut store, &worker, &cas, deadline);
    let blob_path = |slot| {
        scratch
            .path()
            .join(NAMESPACE)
            .join(bundle.proposal().slots()[slot].local_blob_name().unwrap())
    };
    fs::remove_file(blob_path("left")).unwrap();

    let [(left, left_input), (right, right_input)] = fanout.dependencies();
    let failed_attempt = store
        .claim_stock_named_consumer(left, left_input, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(
        fanout.pin(&reader, "a_left").is_err(),
        "a live attempt cannot supply recovery evidence"
    );
    let (codec, reference) = failed_attempt.argument();
    assert!(
        cas.read_verified(reference, codec.max_bytes, deadline)
            .is_err()
    );
    let failed = store
        .complete_local_named_consumer(&failed_attempt, None, Some(ObjectFailure::InputRead.into()))
        .unwrap();

    // Selection does not guess how to handle unsettled siblings.
    assert!(fanout.pin(&reader, "a_left").is_err());
    let sibling = store
        .claim_stock_named_consumer(right, right_input, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let (codec, reference) = sibling.argument();
    assert_eq!(
        cas.read_verified(reference, codec.max_bytes, deadline)
            .unwrap(),
        RIGHT
    );
    let sibling_receipt = fanout.accept_sibling(&mut store, &sibling);
    fs::remove_file(blob_path("right")).unwrap();

    let pin = fanout.pin(&reader, "a_left").unwrap();
    assert_eq!(pin.failed_consumer(), &failed);
    assert_eq!(
        pin.producer_evidence(),
        (&producer_receipt, &fanout.contract, &bundle)
    );
    assert_eq!(pin.input().digest(), left.inputs);
    assert_eq!(pin.input().parameter(), "value");
    assert_eq!(pin.input().slot(), "left");
    let (codec, reference) = pin.selected_slot();
    assert_eq!(reference, &bundle.proposal().slots()["left"]);
    assert!(pin.verify_selected_bytes(&cas, deadline).is_err());
    assert!(
        cas.restore_exact(reference, b"wrong", codec.max_bytes, deadline)
            .is_err()
    );
    cas.restore_exact(reference, LEFT, codec.max_bytes, deadline)
        .unwrap();
    pin.verify_selected_bytes(&cas, deadline).unwrap();
    assert!(!blob_path("right").exists());

    assert!(fanout.pin(&reader, "b_right").is_err());
    assert!(fanout.pin(&reader, "producer").is_err());
    assert!(
        fanout.pin(&store, "a_left").is_err(),
        "planner requires a read-only handle"
    );
    let crossed =
        LocalNamedInput::new_stock("value", &fanout.producer.id, &fanout.contract, "right")
            .unwrap();
    let crossed_invocation = Invocation {
        inputs: crossed.digest(),
        ..left.clone()
    };
    assert!(
        reader
            .prepare_stock_named_rerun_source(
                &fanout.producer,
                &fanout.contract,
                &[(&crossed_invocation, &crossed), (right, right_input)],
                "a_left"
            )
            .is_err()
    );
    let mut changed = fanout.contract.slots().clone();
    changed.get_mut("left").unwrap().max_bytes += 1;
    let changed = NamedReturnContract::new(
        fanout.contract.task().clone(),
        changed.into_iter().collect(),
    )
    .unwrap();
    let changed_producer = Invocation {
        output_contract: changed.digest(),
        ..fanout.producer.clone()
    };
    assert!(
        reader
            .prepare_stock_named_rerun_source(
                &changed_producer,
                &changed,
                &fanout.dependencies(),
                "a_left"
            )
            .is_err()
    );
    assert!(
        store
            .claim_stock_named_consumer(left, left_input, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    store.deactivate().unwrap();
    assert!(fanout.pin(&reader, "a_left").is_err());
    drop(reader);
    drop(store);
    fs::rename(&path, scratch.path().join("offline.sqlite")).unwrap();
    // The owned pin keeps the receipt and exact byte verification independent
    // of the parent once the source transaction has closed.
    pin.verify_selected_bytes(&cas, deadline).unwrap();
    let parent_revision = fanout.producer.id.revision.clone();
    let link = pin.into_link().unwrap();
    let mut target =
        SqliteTaskStore::initialize(&scratch.path().join("target.sqlite"), NAMESPACE).unwrap();
    let mut crossed = link.clone();
    crossed.tasks[0].retained.get_mut("producer").unwrap().value =
        bundle.proposal().slots()["right"].to_value();
    assert!(target.submit_local_preview_rerun(&crossed).is_err());
    let mut wrong_failure = link.clone();
    wrong_failure
        .named_input
        .as_mut()
        .unwrap()
        .failed_consumer
        .outcome = ObjectFailure::Decode.digest();
    assert!(target.submit_local_preview_rerun(&wrong_failure).is_err());
    let mut stripped = link.clone();
    stripped.named_input = None;
    assert!(target.submit_local_preview_rerun(&stripped).is_err());
    let mut crossed_backend = link.clone();
    crossed_backend.named_input.as_mut().unwrap().backend = NamedRerunBackend::Postgres;
    crossed_backend.validate().unwrap();
    assert!(target.submit_local_preview_rerun(&crossed_backend).is_err());
    assert_eq!(target.ready(None, 2).unwrap().scanned, 0);
    target.submit_local_preview_rerun(&link).unwrap();
    assert_eq!(
        target
            .verify_local_preview_linked_resume(&parent_revision)
            .unwrap(),
        link
    );
    let invocation = &link.invocations().unwrap()[0];
    let worker = target.register_worker("target-worker").unwrap();
    // A crossed manifest whose marker agrees still cannot admit a claim or
    // reopen the target. The native read validates proof and invocation pins.
    let crossed_bytes = serde_json::to_vec(&crossed).unwrap();
    target
        .conn
        .execute_batch("DROP TRIGGER preview_linked_object_no_update")
        .unwrap();
    let set_link = |target: &SqliteTaskStore, bytes: &[u8]| {
        target
            .conn
            .execute("UPDATE preview_rerun_link SET plan = ?1", [bytes])
            .unwrap();
        target
            .conn
            .execute(
                "UPDATE deployment SET preview_rerun_digest = ?1",
                [blob_digest(bytes)],
            )
            .unwrap();
    };
    set_link(&target, &crossed_bytes);
    assert!(target.local_preview_rerun_link().is_err());
    assert!(target.claim(&invocation.id, &worker, MAX_LEASE_MS).is_err());
    set_link(&target, &serde_json::to_vec(&link).unwrap());
    let claim = target
        .claim(&invocation.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(&claim.invocation, invocation);
    assert!(claim.predecessors.is_empty());
    assert_ne!(claim.fence, failed.completion.fence);

    let reopened = SqliteTaskStore::open_read_only(&scratch.path().join("offline.sqlite")).unwrap();
    for receipt in [producer_receipt, failed, sibling_receipt] {
        assert_eq!(
            reopened.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
}

#[test]
fn refuses_held_lost_decode_and_mixed_codecs() {
    for (codec, failure) in [
        (CodecId::Json, None),
        (CodecId::Json, Some(ObjectFailure::Decode.into())),
        (CodecId::Pickle, Some(ObjectFailure::InputRead.into())),
    ] {
        let scratch = Scratch::new("named-rerun-refuse");
        let path = scratch.path().join("parent.sqlite");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
        let fanout = Fanout::new(codec);
        store
            .submit_stock_named_dependencies(
                &fanout.producer,
                &fanout.contract,
                &fanout.dependencies(),
            )
            .unwrap();
        let worker = store.register_worker("stock-worker").unwrap();
        fanout.accept_producer(
            &mut store,
            &worker,
            &cas,
            Instant::now() + Duration::from_secs(15),
        );
        let [(left, left_input), (right, right_input)] = fanout.dependencies();
        let sibling = store
            .claim_stock_named_consumer(right, right_input, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap();
        fanout.accept_sibling(&mut store, &sibling);
        let selected = store
            .claim_stock_named_consumer(left, left_input, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap();
        if let Some(stage) = failure {
            store
                .complete_local_named_consumer(&selected, None, Some(stage))
                .unwrap();
        } else {
            store
                .conn
                .execute(
                    "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                    [&selected.admission().fence.attempt],
                )
                .unwrap();
            assert!(
                fanout.pin(&reader, "a_left").is_err(),
                "expired dispatch is uncertain"
            );
            assert_eq!(store.recover_expired(&left.id).unwrap(), Recovery::Held);
        }
        assert!(
            fanout.pin(&reader, "a_left").is_err(),
            "{codec:?} / {failure:?}"
        );
    }
}
