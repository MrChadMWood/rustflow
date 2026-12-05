//! Strict P1 -> P3 planning beside the installed per-operation manifest.
use super::*;
use flow_core::capture_order::{
    AcceptancePolicy, ApplicationEvidence, AuthorizedOrder, Decision, InitialBoundary, Requirement,
    UnsatisfiedAction,
};
use flow_model::{
    Limits,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate, PartitionSpace},
    native_consumption::ConsumptionScope,
    native_task::{AcceptedCaptureBatch, Deployment},
    release::AssetCoordinate,
};

const TARGET: &str = "warehouse";
const P1: &str = "sparse-p1";
const P3: &str = "sparse-p3";
const P3_BODY: &str = r#"{"order":1,"note":"third window"}"#;

fn sparse_slot(partition: &str) -> EmptyOutputSlot {
    let limits = Limits {
        bytes: 4096,
        depth: 16,
        nodes: 256,
        integer_digits: 16,
    };
    let key = AssetPayload::Key(AssetKey::new(NAMESPACE, &["orders".into()], limits).unwrap());
    let member = |p: &str| [("poll".into(), json!({"tag":"text", "value":p}))].into();
    let space = AssetPayload::Partitions(PartitionSpace {
        axes: vec!["poll".into()],
        members: vec![member("P1"), member("P3")],
        axis_definitions: Default::default(),
    });
    let record_id = |payload: AssetPayload| {
        payload.record(limits).unwrap()["record_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let coordinate = AssetCoordinate {
        asset_key_id: record_id(key),
        scope: DeploymentScope {
            name: vec!["split-roles".into()],
            account_scope: "local".into(),
            resource_scope: "orders".into(),
        },
        partition: Some(PartitionCoordinate {
            space_revision_id: record_id(space),
            values: member(partition),
        }),
    }
    .id(limits)
    .unwrap();
    EmptyOutputSlot {
        binding: format!("asset_binding:{}", blob_digest(coordinate.as_bytes())),
        coordinate,
        asset: "orders".into(),
    }
}

struct Singleton {
    id: InvocationId,
    exact: ExactCaptureRequest,
    intent: ProtectedConsumptionIntent,
    binding: Value,
    manifest: String,
}

impl Singleton {
    fn new(
        store: &SqliteTaskStore,
        backlog: &CaptureSelectionRequest<'_>,
        batch: &AcceptedCaptureBatch,
        roles: &Pins<'_>,
        deployment: &Deployment,
    ) -> Self {
        let [input] = batch.materializations.as_slice() else {
            panic!("expected one accepted artifact per sparse partition");
        };
        let inputs = [input.id.clone()];
        let request = CaptureSelectionRequest {
            exact_inputs: Some(&inputs),
            ..*backlog
        };
        let exact = ExactCaptureRequest::from_request(&request).unwrap();
        let selection = store.plan_capture_inputs(&exact.as_request()).unwrap();
        let [selected] = selection.batches() else {
            panic!("expected one exact batch");
        };
        assert_eq!(&selected.batch, batch);
        let operation = selection.scope().application_digest(&input.id).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap();
        let id = InvocationId {
            run: format!("load-{}", batch.commit),
            revision: "cut-3".into(),
            task: "merge".into(),
        };
        let (binding, manifest) = merge_binding(deployment, &id, &intent, TARGET, roles);
        Self {
            id,
            exact,
            intent,
            binding,
            manifest,
        }
    }

    fn dispatch(&self, native: &Path, dest: &Path, cas: &Path) -> Value {
        json!({
            "binding": self.binding, "native_db": native, "merge_db": dest,
            "artifact_root": cas, "exact_selection": self.exact.canonical_json(),
        })
    }
}

fn check_successor(
    store: &SqliteTaskStore,
    order: &AuthorizedOrder<'_>,
    successor: &Singleton,
    prior: &AcceptedCaptureBatch,
    later: &AcceptedCaptureBatch,
    confirmed: Option<&str>,
) {
    let read = store.read_capture_order(order).unwrap();
    let plan = read.plan(order, &successor.exact).unwrap();
    let [unit] = plan.units.as_slice() else {
        panic!("expected one ordered unit");
    };
    assert_eq!(unit.apply_in_order, [later]);
    assert_eq!(
        unit.bind_operation(successor.intent.operation()).unwrap(),
        successor.intent
    );
    assert_eq!(
        unit.requirement,
        Requirement::PriorBatch {
            batch: prior,
            evidence: vec![confirmed.map(|receipt| ApplicationEvidence::Confirmed { receipt })],
        }
    );
    assert_eq!(
        unit.decision,
        if confirmed.is_some() {
            Decision::PredecessorSatisfied
        } else {
            Decision::Wait
        }
    );
}

pub(super) fn check() {
    let merge = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE").unwrap());
    assert!(merge.is_absolute() && fs::symlink_metadata(&merge).unwrap().is_file());
    let root = Scratch(std::env::temp_dir().join(format!("rf-sparse-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    fs::set_permissions(&root.0, fs::Permissions::from_mode(0o755)).unwrap();
    let [private, target, endpoint] = ["private", "target", "endpoint"].map(|n| root.0.join(n));
    for path in [&private, &target, &endpoint] {
        fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    }
    for (path, uid, mode) in [(&target, OPERATOR, 0o2750), (&endpoint, READER, 0o2710)] {
        assign_role(path, uid);
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }
    let socket = endpoint.join("original.sock");
    let roles = Pins {
        operator_uid: OPERATOR,
        receipt_uid: READER,
        receipt_socket: &socket,
    };
    let native = private.join("state.sqlite");
    let cas = private.join("cas");
    let dest = target.join("orders.sqlite");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&native, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let capture = |index: i64| EmptyCapture {
        source: "orders".into(),
        expected_revision: index - 1,
        next_cursor: blob_digest(format!("cursor-{index}").as_bytes()),
        window: blob_digest(format!("window-{index}").as_bytes()),
        schema: blob_digest(format!("schema-{index}").as_bytes()),
    };
    let [first, empty, third] = [1, 2, 3].map(capture);
    let [slot1, slot3] = ["P1", "P3"].map(sparse_slot);
    let extract = capture_slot(&mut store, &artifacts, P1, BODY, &first, slot1.clone());
    let empty_receipt = finish_empty(&mut store, extract, &empty);
    capture_slot(&mut store, &artifacts, P3, P3_BODY, &third, slot3.clone());
    assert_eq!(store.checkpoint("orders").unwrap().revision, 3);
    drop(store);
    fs::set_permissions(&native, fs::Permissions::from_mode(0o600)).unwrap();

    let readers = [
        (first.schema.clone(), blob_digest(b"P1 reader")),
        (third.schema.clone(), blob_digest(b"P3 reader")),
    ]
    .into();
    let policy = blob_digest(b"strict previous nonempty orders capture");
    let backlog = CaptureSelectionRequest {
        consumer: "sparse-incremental-merge",
        target: TARGET,
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 3,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let empty_pin = InitialBoundary {
        revision: 2,
        commit: &empty_receipt.completion.commit,
    };
    assert_eq!(
        store
            .read_completed_empty_capture("orders", empty_pin, &empty.window)
            .unwrap(),
        Some(empty_receipt.clone())
    );
    let pending = store.plan_pending_capture_inputs(&backlog).unwrap();
    let [p1, p3] = pending.batches() else {
        panic!("only the two nonempty partitions may be pending at cut 3");
    };
    assert_eq!(
        store
            .plan_pending_capture_inputs(&CaptureSelectionRequest { cut: 2, ..backlog })
            .unwrap()
            .batches(),
        std::slice::from_ref(p1)
    );
    for (selected, capture, slot, commit, body) in [
        (p1, &first, &slot1, P1, BODY),
        (p3, &third, &slot3, P3, P3_BODY),
    ] {
        assert_eq!(selected.batch.commit, commit);
        assert_eq!(&selected.batch.capture, capture);
        assert_eq!(selected.reader, readers[&capture.schema]);
        let [item] = selected.batch.materializations.as_slice() else {
            panic!("singleton")
        };
        assert_eq!(item.coordinate, slot.coordinate);
        assert_eq!(item.binding, slot.binding);
        assert_eq!(
            artifacts
                .read_verified(
                    &item.artifact,
                    1024,
                    Instant::now() + Duration::from_secs(5)
                )
                .unwrap(),
            body.as_bytes()
        );
    }
    assert_ne!(slot1.coordinate, slot3.coordinate);
    let [b1, b3] = [&p1.batch, &p3.batch];
    let [original, successor] =
        [b1, b3].map(|batch| Singleton::new(&store, &backlog, batch, &roles, &deployment));
    let scope = ConsumptionScope::new(
        NAMESPACE,
        backlog.consumer,
        TARGET,
        backlog.target_incarnation,
        backlog.generation,
    )
    .unwrap();
    assert_eq!(original.intent.scope(), &scope);
    assert_eq!(successor.intent.scope(), &scope);
    assert_ne!(original.intent.operation(), successor.intent.operation());
    assert_ne!(original.manifest, successor.manifest);
    let order = AuthorizedOrder {
        namespace: NAMESPACE,
        scope: &scope,
        source: "orders",
        cut: 3,
        policy: &policy,
        initial: Some(InitialBoundary {
            revision: 1,
            commit: P1,
        }),
        acceptance: AcceptancePolicy::StrictPerBatch,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let read = store.read_capture_order(&order).unwrap();
    let plan = read.plan(&order, &original.exact).unwrap();
    let [unit] = plan.units.as_slice() else {
        panic!("expected exact origin unit")
    };
    assert_eq!(unit.apply_in_order, [b1]);
    assert_eq!(
        unit.requirement,
        Requirement::DeclaredSourceOrigin(order.initial.unwrap())
    );
    assert_eq!(unit.decision, Decision::PredecessorSatisfied);
    assert_eq!(
        unit.bind_operation(original.intent.operation()).unwrap(),
        original.intent
    );
    check_successor(&store, &order, &successor, b1, b3, None);
    drop(store);
    assign_tree(&private, OPERATOR);

    let invoke = |action: &str, config: &Value| {
        let path = private.join("operator.json");
        write_config(&path, config);
        assign_role(&path, OPERATOR);
        command_as(&merge, &root.0, Some(OPERATOR))
            .arg(action)
            .arg(&path)
            .output()
            .unwrap()
    };
    seed_destination(&dest, &original.manifest, Some(OPERATOR));
    let dispatch = original.dispatch(&native, &dest, &cas);
    assert_eq!(
        json_reply(invoke("submit", &dispatch))["status"],
        "submitted"
    );
    // Lose P1's confirmation (there is no receipt listener). The destination
    // transaction is real, but must not open the P3 predecessor gate.
    refused(invoke("run", &dispatch), "MERGE_UNCONFIRMED_CHECK_HISTORY");
    let mut store = SqliteTaskStore::open(&native).unwrap();
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let held = store
        .inspect_held_consumption(&original.id)
        .unwrap()
        .unwrap();
    assert_eq!(held.intent, original.intent);
    assert_eq!(
        store.plan_pending_capture_inputs(&backlog).unwrap(),
        pending
    );
    check_successor(&store, &order, &successor, b1, b3, None);
    assert_eq!(
        json_reply(invoke("run", &dispatch))["status"],
        "not_admitted"
    );

    let before = fs::read(&dest).unwrap();
    let db = Connection::open_with_flags(&dest, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let saved =
        || -> (String, String, u32, Vec<u8>) {
            db.query_row(
            "SELECT operation, confirmation, n, body FROM receipts, apply_probe, orders WHERE id=1",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap()
        };
    let (operation, raw, applications, body) = saved();
    let confirmation = ConsumptionConfirmation::parse_retained(&raw, NAMESPACE).unwrap();
    assert_eq!(operation, original.intent.operation());
    assert!(original.intent.matches_confirmation(&confirmation));
    assert_eq!(confirmation.applied(), original.intent.inputs());
    assert_eq!(confirmation.changed_rows(), 0);
    assert_eq!(applications, 1);
    assert_eq!(body, BODY.as_bytes());

    let reader_path = endpoint.join("reader.json");
    let reader_config = |load: &Singleton| {
        write_config(
            &reader_path,
            &json!({"binding":load.binding, "merge_db":dest}),
        );
        assign_role(&reader_path, READER);
    };
    reader_config(&original);
    let recovery = json!({
        "binding":original.binding, "native_db":native, "attempt":held.hold.summary.attempt,
        "hold_generation":held.hold.summary.generation, "actor":"fixture-operator",
        "reason":"original-sparse-receipt",
    });
    let server = ReceiptService::start(&merge, &root.0, &reader_path);
    let response = json_reply(invoke("reconcile", &recovery));
    assert_eq!(response["status"], "accepted");
    assert_eq!(json_reply(server.finish())["status"], "served");
    assert!(!socket.exists());
    drop(store);
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let audit = store
        .lookup_consumption_reconciliation(&original.id)
        .unwrap()
        .unwrap();
    assert_eq!(audit.original, held);
    assert_eq!(audit.confirmation.canonical_json(), raw);
    let receipt = &audit.result.receipt;
    let commit = &receipt.completion.commit;
    assert_eq!(*commit, response["commit"]);
    assert_eq!(receipt.completion.fence.attempt, held.hold.summary.attempt);
    assert_eq!(receipt.completion.outcome, confirmation.outcome_digest());
    assert_eq!(store.lookup(commit).unwrap().as_ref(), Some(receipt));
    assert!(store.materializations(commit).unwrap().is_empty());
    assert!(
        store
            .inspect_held_consumption(&original.id)
            .unwrap()
            .is_none()
    );
    check_successor(
        &store,
        &order,
        &successor,
        b1,
        b3,
        Some(confirmation.receipt_digest()),
    );

    // Now (and only now) try submitting the second singleton in exactly the
    // same scope, with the same DB, resource and peers. Never rewrite the
    // destination manifest or claim by a different route to make this pass.
    refused(
        invoke("submit", &successor.dispatch(&native, &dest, &cas)),
        "MERGE_BINDING_REFUSED",
    );
    let manifest: String = db
        .query_row(
            "SELECT identity FROM merge_binding WHERE singleton = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(manifest, original.manifest);
    assert_ne!(manifest, successor.manifest);
    // Isolate the destination binding check: the receipt-only command never
    // opens native state or evaluates the predecessor. It fails before bind.
    reader_config(&successor);
    refused(
        command_as(&merge, &root.0, Some(READER))
            .arg("serve-receipt")
            .arg(&reader_path)
            .output()
            .unwrap(),
        "MERGE_BINDING_REFUSED",
    );
    assert!(!socket.exists());
    drop(store);
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    assert!(
        store
            .read_catalog_invocation(&successor.id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .consumed_input(&scope, &original.intent.inputs()[0])
            .unwrap()
            .as_ref(),
        Some(commit)
    );
    assert_eq!(
        store
            .consumed_input(&scope, &successor.intent.inputs()[0])
            .unwrap(),
        None
    );
    let remaining = store.plan_pending_capture_inputs(&backlog).unwrap();
    assert_eq!(remaining.batches(), std::slice::from_ref(p3));
    assert_eq!(
        store
            .lookup_consumption_reconciliation(&original.id)
            .unwrap()
            .as_ref(),
        Some(&audit)
    );
    assert_eq!(
        store
            .read_completed_empty_capture("orders", empty_pin, &empty.window)
            .unwrap(),
        Some(empty_receipt)
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM receipts", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        1
    );
    assert_eq!(saved(), (operation, raw, applications, body));
    assert_eq!(fs::read(&dest).unwrap(), before);
    eprintln!(
        "sparse_same_target cut=3 p1={} empty_revision=2 p3={} p1_native_commit={commit} p3_order=PredecessorSatisfied p3_submit=MERGE_BINDING_REFUSED singleton_manifest=original receipts=1 apply_calls=1 p3_pending=true",
        original.intent.inputs()[0],
        successor.intent.inputs()[0]
    );
}
