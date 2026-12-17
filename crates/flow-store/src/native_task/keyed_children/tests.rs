use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    ordinary_object::ObjectCodec,
    result_bundle::{ProposedOutcome, ReturnValue},
};
use std::{fs, path::PathBuf, sync::Barrier, thread};

const BATCH: &[u8] = br#"[
    {"key":"west","inputs":{"value":{"tag":"int","decimal":"2"}}},
    {"key":"east","inputs":{"value":{"tag":"int","decimal":"1"}}}
]"#;
const REORDERED: &[u8] = br#"[
    {"key":"east","inputs":{"value":{"tag":"int","decimal":"1"}}},
    {"key":"west","inputs":{"value":{"tag":"int","decimal":"2"}}}
]"#;

struct Fixture {
    scratch: Scratch,
    db: PathBuf,
    cas: LocalArtifacts,
    store: SqliteTaskStore,
    root: Invocation,
    digest: String,
    worker: String,
}

fn authored() -> (Invocation, ObjectPlan, KeyedChildTemplate) {
    let objects = ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: LIMITS.bytes as u64,
                module: None,
            },
        )]),
    };
    let revision = blob_digest(b"keyed child graph");
    let root = Invocation {
        id: InvocationId {
            run: local_preview::RUN.into(),
            revision: revision.clone(),
            task: "producer".into(),
        },
        definition: revision,
        inputs: local_preview::input_bindings_digest(&BTreeMap::new()).unwrap(),
        output_contract: objects.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let template = KeyedChildTemplate::new("consume", vec!["value".into()]).unwrap();
    (root, objects, template)
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

impl Fixture {
    fn new() -> Self {
        Self::with_keyed_plan(true)
    }

    fn with_keyed_plan(keyed: bool) -> Self {
        let scratch = Scratch::new("keyed-child-seal");
        let db = scratch.path().join("native.sqlite");
        let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
        let mut store = SqliteTaskStore::initialize(&db, local_preview::NAMESPACE).unwrap();
        let (root, objects, template) = authored();
        let digest = if keyed {
            store
                .submit_local_keyed_child_plan(&root, &objects, &template)
                .unwrap()
        } else {
            store
                .submit_local_object_plan(
                    &[PreviewSubmission {
                        invocation: &root,
                        predecessors: &[],
                        retry: None,
                    }],
                    &objects,
                )
                .unwrap();
            String::new()
        };
        let worker = store.register_worker("worker").unwrap();
        Self {
            scratch,
            db,
            cas,
            store,
            root,
            digest,
            worker,
        }
    }

    fn claim_root(&mut self) -> Fence {
        self.store
            .claim(&self.root.id, &self.worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence
    }

    fn accept(&mut self, batch: &[u8]) -> Receipt {
        let fence = self.claim_root();
        let artifact = self
            .cas
            .install(batch, LIMITS.bytes as u64, deadline())
            .unwrap();
        let (completion, bundle) = outcome(fence, ReturnValue::Artifact(artifact));
        self.store
            .complete_local_bundle(
                &completion,
                &bundle,
                &self.cas,
                LIMITS.bytes as u64,
                deadline(),
            )
            .unwrap()
    }

    fn expand(&mut self, receipt: &Receipt) -> Result<KeyedChildSeal> {
        self.store
            .expand_local_keyed_children(&self.digest, receipt, &self.cas, deadline())
    }

    fn counts(&self) -> (u32, u32, u32) {
        counts(&self.store)
    }

    fn artifact_path(&self, reference: &ArtifactRef) -> PathBuf {
        self.scratch
            .path()
            .join(local_preview::NAMESPACE)
            .join(reference.local_blob_name().unwrap())
    }
}

fn counts(store: &SqliteTaskStore) -> (u32, u32, u32) {
    store.conn.query_row(
        "SELECT (SELECT count(*) FROM invocation),
                (SELECT count(*) FROM keyed_child_binding), (SELECT count(*) FROM keyed_child_seal)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap()
}

fn outcome(fence: Fence, returned: ReturnValue) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        local_preview::NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    (
        Completion {
            commit: format!("commit:{}", fence.attempt),
            fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        bundle,
    )
}

#[test]
fn keyed_children_are_ordinary_invocations_with_immutable_replay() {
    let mut fixture = Fixture::new();
    let receipt = fixture.accept(BATCH);
    assert_eq!(
        fixture
            .store
            .lookup_local_keyed_children(&fixture.digest, &receipt)
            .unwrap(),
        None
    );
    let seal = fixture.expand(&receipt).unwrap();
    assert_eq!(seal.template_task, "consume");
    assert_eq!(seal.producer, receipt);
    assert_eq!(seal.artifact.blob_digest(), blob_digest(BATCH));
    assert_eq!(fixture.counts(), (3, 2, 1));
    assert_eq!(
        seal.children
            .iter()
            .map(|child| child.key.as_str())
            .collect::<Vec<_>>(),
        ["east", "west"]
    );
    let mut ready = fixture.store.ready(None, 10).unwrap().ready;
    ready.sort_unstable();
    let mut ids: Vec<_> = seal
        .children
        .iter()
        .map(|child| child.invocation.clone())
        .collect();
    ids.sort_unstable();
    assert_eq!(ready, ids);

    let child = &seal.children[0];
    assert!(child.row.contains(r#""decimal":"1""#));
    let admission = fixture
        .store
        .claim(&child.invocation, &fixture.worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admission.predecessors[0].commit, receipt.completion.commit);
    assert_eq!(
        admission.invocation.inputs,
        hash(
            b"rustflow/sqlite/keyed-child-input/v1\0",
            child.row.as_bytes()
        ),
    );
    let (finished, bundle) = outcome(admission.fence, ReturnValue::Bool(false));
    assert_eq!(
        fixture
            .store
            .complete_bundle(&finished, &bundle)
            .unwrap()
            .completion,
        finished
    );
    assert!(
        fixture
            .expand(&Receipt {
                completion: finished.clone()
            })
            .is_err()
    );
    assert!(fixture.store.submit(&admission.invocation).is_err());
    assert!(
        fixture
            .store
            .conn
            .execute("UPDATE keyed_child_binding SET row = row", [])
            .is_err()
    );
    assert!(
        fixture
            .store
            .conn
            .execute("DELETE FROM keyed_child_seal", [])
            .is_err()
    );

    // Exact replay uses committed metadata even after the original bytes are offline.
    fs::remove_file(fixture.artifact_path(&seal.artifact)).unwrap();
    fixture.store = SqliteTaskStore::open(&fixture.db).unwrap();
    let (root, objects, template) = authored();
    assert_eq!(
        fixture
            .store
            .verify_local_keyed_child_plan(&root, &objects, &template)
            .unwrap(),
        fixture.digest,
    );
    assert_eq!(fixture.expand(&receipt).unwrap(), seal);
    assert_eq!(
        fixture
            .store
            .lookup(&finished.commit)
            .unwrap()
            .unwrap()
            .completion,
        finished
    );
    assert_eq!(fixture.counts(), (3, 2, 1));

    let stopped = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
    assert_eq!(
        stopped
            .lookup_local_keyed_children(&fixture.digest, &receipt)
            .unwrap(),
        Some(seal.clone())
    );
    let mut another = Fixture::new();
    let reordered = another.accept(REORDERED);
    let reordered = another.expand(&reordered).unwrap();
    assert_eq!(reordered.children, seal.children);
    assert_ne!(reordered.producer, seal.producer);
    assert_ne!(reordered.artifact, seal.artifact);
}

#[test]
fn keyed_children_refuse_crossed_authority_and_corrupt_payload_before_admission() {
    let mut fixture = Fixture::new();
    let receipt = fixture.accept(BATCH);
    let (root, objects, _) = authored();
    let changed = KeyedChildTemplate::new("replacement", vec!["value".into()]).unwrap();
    assert!(
        fixture
            .store
            .verify_local_keyed_child_plan(&root, &objects, &changed)
            .is_err()
    );
    assert!(
        fixture
            .store
            .expand_local_keyed_children(
                &blob_digest(b"not the declaration"),
                &receipt,
                &fixture.cas,
                deadline(),
            )
            .is_err()
    );

    let mut crossed = receipt.clone();
    crossed.completion.commit = "absent-commit".into();
    assert!(matches!(
        fixture.expand(&crossed),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    crossed = receipt.clone();
    crossed.completion.fence.worker_incarnation = "wrong-worker".into();
    assert!(matches!(
        fixture.expand(&crossed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut other = Fixture::new();
    let other_receipt = other.accept(BATCH);
    assert!(fixture.expand(&other_receipt).is_err());
    assert_eq!(fixture.counts(), (1, 0, 0));

    let original = bundle::artifact_return(
        &fixture
            .store
            .lookup_bundle(&receipt.completion.commit)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
    .clone();
    let wrong = fixture
        .cas
        .install(REORDERED, LIMITS.bytes as u64, deadline())
        .unwrap();
    assert_eq!(original.byte_count(), wrong.byte_count());
    let original_path = fixture.artifact_path(&original);
    let parked = fixture.scratch.path().join("original");
    fs::rename(&original_path, &parked).unwrap();
    fs::rename(fixture.artifact_path(&wrong), &original_path).unwrap();
    assert!(matches!(
        fixture.expand(&receipt),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(fixture.counts(), (1, 0, 0));
    fs::rename(parked, original_path).unwrap();
    assert_eq!(fixture.expand(&receipt).unwrap().children.len(), 2);
    assert!(fixture.expand(&crossed).is_err());
}

#[test]
fn keyed_children_seal_accepted_empty_but_never_failed_held_or_invalid_batches() {
    let mut empty = Fixture::new();
    let receipt = empty.accept(b"[]");
    let seal = empty.expand(&receipt).unwrap();
    assert!(seal.children.is_empty());
    assert_eq!(empty.counts(), (1, 0, 1));
    empty.store = SqliteTaskStore::open(&empty.db).unwrap();
    assert_eq!(empty.expand(&receipt).unwrap(), seal);
    assert!(empty.store.ready(None, 10).unwrap().ready.is_empty());

    let mut failed = Fixture::new();
    let failure = Completion {
        fence: failed.claim_root(),
        commit: "failed".into(),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    };
    let failed_receipt = failed.store.complete(&failure).unwrap();
    assert!(failed.expand(&failed_receipt).is_err());
    assert_eq!(failed.counts(), (1, 0, 0));

    let mut held = Fixture::new();
    let fence = held.claim_root();
    held.store
        .conn
        .execute("UPDATE attempt SET deadline = 1", [])
        .unwrap();
    assert_eq!(
        held.store.recover_expired(&held.root.id).unwrap(),
        Recovery::Held
    );
    let artifact = held
        .cas
        .install(BATCH, LIMITS.bytes as u64, deadline())
        .unwrap();
    let (completion, _) = outcome(fence, ReturnValue::Artifact(artifact));
    assert!(held.expand(&Receipt { completion }).is_err());
    assert_eq!(held.counts(), (1, 0, 0));

    for batch in [
        br#"[{"key":"ok","inputs":{"value":{"tag":"int","decimal":"1"}}},{"key":"bad","inputs":{}}]"#.as_slice(),
        br#"[{"key":"\u00e9","inputs":{"value":{"tag":"int","decimal":"1"}}},{"key":"e\u0301","inputs":{"value":{"tag":"int","decimal":"2"}}}]"#.as_slice(),
    ] {
        let mut invalid = Fixture::new();
        let receipt = invalid.accept(batch);
        assert!(matches!(invalid.expand(&receipt), Err(CommandError::Artifact(_))));
        assert_eq!(invalid.counts(), (1, 0, 0));
    }
}

#[test]
fn keyed_children_rollback_then_serialize_two_prepared_writers() {
    let mut fixture = Fixture::new();
    let receipt = fixture.accept(BATCH);
    fixture
        .store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER keyed_writer_fault AFTER INSERT ON invocation
         WHEN (SELECT count(*) FROM keyed_child_binding) = 2
         BEGIN SELECT RAISE(ABORT, 'second child fault'); END;",
        )
        .unwrap();
    assert!(matches!(
        fixture.expand(&receipt),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(
        counts(&SqliteTaskStore::open(&fixture.db).unwrap()),
        (1, 0, 0)
    );
    assert_eq!(
        fixture.store.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt.clone())
    );
    fixture
        .store
        .conn
        .execute_batch("DROP TRIGGER keyed_writer_fault")
        .unwrap();

    let prepare = || {
        let store = SqliteTaskStore::open(&fixture.db).unwrap();
        let source =
            Source::read(&store.conn, store.deployment(), &fixture.digest, &receipt).unwrap();
        assert_eq!(source.replay(&store.conn).unwrap(), None);
        let payload = fixture
            .cas
            .read_verified(&source.artifact, source.byte_limit, deadline())
            .unwrap();
        let plan = source.prepare(&payload).unwrap();
        (store, source, plan)
    };
    let barrier = Barrier::new(2);
    let writer = |(mut store, source, plan): (SqliteTaskStore, Source, KeyedChildSeal)| {
        barrier.wait();
        store
            .publish_local_keyed_children(&source, plan, deadline())
            .unwrap()
    };
    let first = prepare();
    let second = prepare();
    let seals = thread::scope(|scope| {
        let first = scope.spawn(|| writer(first));
        let second = scope.spawn(|| writer(second));
        (first.join().unwrap(), second.join().unwrap())
    });
    assert_eq!(seals.0, seals.1);
    assert_eq!(fixture.counts(), (3, 2, 1));
}

#[test]
fn keyed_children_claim_rejects_divergent_inputs_and_dependency_without_a_fence() {
    let mut fixture = Fixture::new();
    let receipt = fixture.accept(BATCH);
    let seal = fixture.expand(&receipt).unwrap();
    let child = &seal.children[0].invocation;
    let stored = read_invocation(&fixture.store.conn, child)
        .unwrap()
        .unwrap();

    // Keep the entire keyed attachment and its binding fences intact. Alter
    // only mutable invocation columns while the child is still ready.
    for column in ["inputs", "predecessors"] {
        let (original, divergent) = match column {
            "inputs" => (
                stored.invocation.inputs.clone(),
                blob_digest(b"crossed row"),
            ),
            _ => (stored.predecessors.clone(), "[]".into()),
        };
        let change = format!("UPDATE invocation SET {column} = ?1 WHERE task = ?2");
        fixture
            .store
            .conn
            .execute(&change, params![divergent, child.task])
            .unwrap();
        let mut peer = SqliteTaskStore::open(&fixture.db).unwrap();
        assert!(peer.ready(None, 10).unwrap().ready.contains(child));
        assert!(matches!(
            peer.claim(child, &fixture.worker, MAX_LEASE_MS),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let after = read_invocation(&peer.conn, child).unwrap().unwrap();
        assert_eq!((after.state.as_str(), after.epoch), ("ready", 0));
        assert!(
            !peer
                .conn
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM attempt WHERE task = ?1)",
                    [&child.task],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );
        fixture
            .store
            .conn
            .execute(&change, params![original, child.task])
            .unwrap();
    }

    fs::remove_file(fixture.artifact_path(&seal.artifact)).unwrap();
    let admission = fixture
        .store
        .claim(child, &fixture.worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, stored.invocation);
    assert_eq!(
        admission.predecessors,
        [PredecessorEvidence {
            task: fixture.root.id.task.clone(),
            commit: receipt.completion.commit,
            outcome: receipt.completion.outcome,
        }]
    );
}

#[test]
fn keyed_child_format_refuses_lost_attachment_even_without_child_rows() {
    let stock = Connection::open_in_memory().unwrap();
    NativeSchema::Configured.install(&stock).unwrap();
    let trigger: String = stock
        .query_row(
            "SELECT sql FROM main.sqlite_schema WHERE name = 'preview_object_plan_closed'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for phase in ["pending", "unsealed", "empty", "children"] {
        let mut fixture = Fixture::new();
        let receipt = (phase != "pending")
            .then(|| fixture.accept(if phase == "children" { BATCH } else { b"[]" }));
        if matches!(phase, "empty" | "children") {
            fixture.expand(receipt.as_ref().unwrap()).unwrap();
        }
        let read = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
        assert_eq!(
            read.local_preview_snapshot().unwrap().len(),
            if phase == "children" { 3 } else { 1 }
        );
        fixture
            .store
            .conn
            .execute_batch(&format!(
                "DROP TRIGGER preview_object_plan_closed;
             DROP TABLE keyed_child_binding;
             DROP TABLE keyed_child_seal;
             DROP TABLE keyed_child_declaration;
             {trigger};"
            ))
            .unwrap();
        assert!(matches!(
            present(&fixture.store.conn),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open(&fixture.db),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&fixture.db),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            read.local_preview_snapshot(),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            fixture
                .store
                .claim(&fixture.root.id, &fixture.worker, MAX_LEASE_MS),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn keyed_child_live_handles_refuse_unmarked_attachment() {
    let mut fixture = Fixture::new();
    let read = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
    let other = connect(&fixture.db).unwrap();
    other
        .pragma_update(None, "user_version", FORMAT_VERSION)
        .unwrap();
    assert!(matches!(present(&other), Err(CommandError::Format)));
    assert!(matches!(
        SqliteTaskStore::open_read_only(&fixture.db),
        Err(CommandError::Format)
    ));
    let claim = fixture
        .store
        .claim(&fixture.root.id, &fixture.worker, MAX_LEASE_MS);
    assert!(
        matches!(claim, Err(CommandError::Format)),
        "unmarked attachment returned {claim:?}"
    );
    assert!(matches!(
        read.local_preview_snapshot(),
        Err(CommandError::Format)
    ));
    let stored = read_invocation(&other, &fixture.root.id).unwrap().unwrap();
    assert_eq!((stored.state.as_str(), stored.epoch), ("ready", 0));
    assert_eq!(
        other
            .query_row("SELECT count(*) FROM attempt", [], |row| row
                .get::<_, u32>(0))
            .unwrap(),
        0
    );

    other.pragma_update(None, "user_version", VERSION).unwrap();
    assert_eq!(read.local_preview_snapshot().unwrap().len(), 1);
    assert_eq!(fixture.claim_root().invocation, fixture.root.id);
}

#[test]
fn keyed_child_original_stores_refuse_exact_linked_rerun_and_inactive_restore() {
    let (root, objects, template) = authored();
    let graph = [PreviewSubmission {
        invocation: &root,
        predecessors: &[],
        retry: None,
    }];
    let select = |read: &SqliteTaskStore| {
        read.prepare_local_preview_selection(
            &graph,
            std::slice::from_ref(&root.id.task),
            false,
            false,
            Some(&objects),
        )
    };
    let mut ordinary = Fixture::with_keyed_plan(false);
    ordinary.accept(b"[]");
    select(&SqliteTaskStore::open_read_only(&ordinary.db).unwrap()).unwrap();

    for sealed in [false, true] {
        let mut fixture = Fixture::new();
        let receipt = fixture.accept(b"[]");
        if sealed {
            fixture.expand(&receipt).unwrap();
        }
        // An exact ordinary request could otherwise mistake this single
        // successful invocation for the complete graph.
        let read = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
        assert_eq!(
            read.verify_local_keyed_child_plan(&root, &objects, &template)
                .unwrap(),
            fixture.digest
        );
        assert!(matches!(
            select(&read),
            Err(local_preview::PreviewRerunError::Mismatch)
        ));
        assert!(matches!(
            read.verify_local_preview_linked_resume(&root.id.revision),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        fixture
            .store
            .conn
            .pragma_update(None, "user_version", FORMAT_VERSION)
            .unwrap();
        assert!(matches!(
            select(&read),
            Err(local_preview::PreviewRerunError::Native(
                CommandError::Format
            ))
        ));
        assert!(matches!(
            read.verify_local_object_plan(&graph, &objects),
            Err(CommandError::Format)
        ));
        fixture
            .store
            .conn
            .pragma_update(None, "user_version", VERSION)
            .unwrap();

        fixture.store.deactivate().unwrap();
        let incarnation = fixture.store.deployment().incarnation.clone();
        let copy = fixture.scratch.path().join("copy.db");
        assert!(matches!(
            SqliteTaskStore::copy_local_preview(
                &fixture.db,
                &copy,
                &incarnation,
                Some(&fixture.cas)
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&fixture.db, &copy),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(!copy.exists());
        assert!(matches!(
            fixture
                .store
                .validate_local_preview_restore(&incarnation, Some(&fixture.cas)),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            read.lookup_local_keyed_children(&fixture.digest, &receipt)
                .unwrap()
                .is_some(),
            sealed
        );

        fixture
            .store
            .conn
            .pragma_update(None, "user_version", FORMAT_VERSION)
            .unwrap();
        assert!(matches!(
            read.local_preview_recovery_status(),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            fixture
                .store
                .validate_local_preview_restore(&incarnation, Some(&fixture.cas)),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            read.lookup_local_keyed_children(&fixture.digest, &receipt),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn keyed_child_declaration_cannot_attach_to_unpinned_or_fixture_graphs() {
    let scratch = Scratch::new("keyed-authority");
    let (mut root, mut objects, template) = authored();
    for schema in [NativeSchema::FreshnessFixture, NativeSchema::SensorFixture] {
        let db = scratch
            .path()
            .join(format!("fixture-{}.db", schema.version().unwrap()));
        let mut private =
            SqliteTaskStore::initialize_schema(&db, local_preview::NAMESPACE, schema).unwrap();
        assert!(
            private
                .submit_local_keyed_child_plan(&root, &objects, &template)
                .is_err()
        );
        assert!(!present(&private.conn).unwrap());
    }

    let db = scratch.path().join("plain.db");
    let mut stock = SqliteTaskStore::initialize(&db, local_preview::NAMESPACE).unwrap();
    let codec = objects.outputs.get_mut("producer").unwrap();
    codec.id = CodecId::Pickle;
    root.output_contract = objects.digest();
    assert!(
        stock
            .submit_local_keyed_child_plan(&root, &objects, &template)
            .is_err()
    );
    let (root, objects, template) = authored();
    stock
        .submit_local_object_plan(
            &[PreviewSubmission {
                invocation: &root,
                predecessors: &[],
                retry: None,
            }],
            &objects,
        )
        .unwrap();
    assert!(
        stock
            .verify_local_keyed_child_plan(&root, &objects, &template)
            .is_err()
    );
    assert!(
        stock
            .submit_local_keyed_child_plan(&root, &objects, &template)
            .is_err()
    );
    assert!(!present(&stock.conn).unwrap());
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    read.verify_local_object_plan(
        &[PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        }],
        &objects,
    )
    .unwrap();
}
