//! Native grouped preflight beside the installed singleton merge transport.
use super::{
    NAMESPACE, OPERATOR, Pins, READER, ReceiptService, assign_role, capture_batch, json_reply,
    merge_binding, refused, seed_destination, write_config,
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ConsumptionScope,
        ProtectedConsumptionHistory, ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{EmptyCapture, InvocationId, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::NativeMaterialization,
};
use flow_runtime::protected_consumption::{
    DestinationLookup, Dispatch, DispatchResult, ProtectedDestination, dispatch_gated,
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::Path,
    process::Output,
};

const B2_BODY: &str = r#"{"order":1,"note":"later schema"}"#;
const B2_RESOURCE: &str = "warehouse-independent";

pub(super) struct Fixture<'a> {
    pub native: &'a Path,
    pub verified: [&'a NativeMaterialization; 2],
    pub cas: &'a Path,
    pub original: &'a ProtectedConsumptionIntent,
    pub exact: &'a CaptureSelectionRequest<'a>,
    pub merge: &'a Path,
    pub cwd: &'a Path,
    pub endpoint: &'a Path,
    pub target: &'a Path,
    pub dispatch: &'a Value,
    pub recovery: &'a Value,
    pub held_writes: &'a WriteSet,
    pub invoke: &'a dyn Fn(&str, &Value) -> Output,
}

/// A refusal must happen before either a write or a receipt lookup. In
/// particular, destination deduplication cannot make this oracle pass.
struct NoDestination;

impl DestinationLookup for NoDestination {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        panic!("blocked route reached receipt lookup")
    }

    fn verify_confirmation(&mut self, _: &ConsumptionConfirmation) -> Result<(), Error> {
        panic!("blocked route reached receipt verification")
    }
}

impl ProtectedDestination for NoDestination {
    fn apply_once(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &CaptureSelection,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        panic!("blocked route reached destination dispatch")
    }
}

pub(super) struct Independent {
    scope: ConsumptionScope,
    input: String,
    commit: String,
}

impl Independent {
    pub(super) fn assert_retained(
        &self,
        store: &SqliteTaskStore,
        original: &ProtectedConsumptionIntent,
    ) {
        assert_eq!(
            store.consumed_input(&self.scope, &self.input).unwrap(),
            Some(self.commit.clone())
        );
        assert_eq!(
            store.consumed_input(original.scope(), &self.input).unwrap(),
            None
        );
        assert_eq!(
            store
                .consumed_input(&self.scope, &original.inputs()[0])
                .unwrap(),
            None
        );
    }
}

pub(super) fn capture_later(
    store: &mut SqliteTaskStore,
    artifacts: &LocalArtifacts,
    source: &str,
) -> NativeMaterialization {
    let capture = EmptyCapture {
        source: source.into(),
        expected_revision: 2,
        next_cursor: blob_digest(b"third"),
        window: blob_digest(b"third source window"),
        schema: blob_digest(b"later landing schema"),
    };
    let commit = "later-capture";
    capture_batch(store, artifacts, commit, B2_BODY, &capture);
    let [b2]: [NativeMaterialization; 1] =
        store.materializations(commit).unwrap().try_into().unwrap();
    let verified = artifacts
        .read_verified(&b2.artifact, 1024, unbounded_deadline())
        .unwrap();
    assert_eq!(verified, B2_BODY.as_bytes());
    b2
}

pub(super) fn while_held(f: Fixture<'_>) -> Independent {
    let mut store = SqliteTaskStore::open(f.native).unwrap();
    let [b1, b2] = f.verified;
    let schema = blob_digest(b"later landing schema");
    let mut readers = f.exact.readers.clone();
    let later_reader = blob_digest(b"later orders reader");
    readers.insert(schema.clone(), later_reader.clone());
    let cut = store.checkpoint(f.exact.source).unwrap().revision;
    assert_eq!(cut, 3);
    let inputs = [b1.id.clone(), b2.id.clone()];
    assert_eq!(f.original.inputs(), &inputs[..1]);
    assert_ne!(inputs[0], inputs[1]);
    let grouped = CaptureSelectionRequest {
        cut,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(&inputs),
        ..*f.exact
    };
    let selected = store.plan_capture_inputs(&grouped).unwrap();
    assert_eq!(selected.scope(), f.original.scope());
    let [first, later] = selected.batches() else {
        panic!("expected two accepted batches at the later cut")
    };
    assert_eq!(first.batch.materializations, std::slice::from_ref(b1));
    assert_eq!(later.batch.materializations, std::slice::from_ref(b2));
    assert_ne!(first.batch.capture.schema, later.batch.capture.schema);
    assert_eq!(later.batch.capture.schema, schema);
    assert_eq!(later.reader, later_reader);
    assert_ne!(first.reader, later.reader);

    let worker = store.register_worker("regroup-probe").unwrap();
    // Use a disjoint resource (also used by the independent positive case)
    // to isolate the retained consumer/input key from overlap exclusion.
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Resource(StableKey::new(B2_RESOURCE).unwrap())],
    )
    .unwrap();
    assert!(!f.held_writes.overlaps(&writes));
    for (label, request, operation) in [
        ("changed-operation", f.exact, "new-b1-operation"),
        ("regrouped", &grouped, "new-b1-b2-operation"),
    ] {
        let selection = store.plan_capture_inputs(request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&selection, operation).unwrap();
        assert_ne!(intent.operation(), f.original.operation());
        assert!(intent.inputs().contains(&inputs[0]));
        assert_eq!(
            intent.scope().application_digest(&inputs[0]).unwrap(),
            f.original.operation()
        );
        let id = InvocationId {
            run: label.into(),
            revision: "alternate".into(),
            task: "merge".into(),
        };
        let mut config = f.dispatch.clone();
        config["binding"]["run"] = json!(id.run);
        config["binding"]["revision"] = json!(id.revision);
        config["binding"]["intent"] = json!(intent.canonical_json());
        let exact = ExactCaptureRequest::from_request(request).unwrap();
        config["exact_selection"] = json!(exact.canonical_json());
        refused((f.invoke)("submit", &config), "MERGE_BINDING_REFUSED");
        let mut substituted = f.recovery.clone();
        substituted["binding"]["intent"] = config["binding"]["intent"].clone();
        refused(
            (f.invoke)("reconcile", &substituted),
            "MERGE_BINDING_REFUSED",
        );

        let declared = store
            .submit_planned_gated_consumption(
                id.clone(),
                blob_digest(label.as_bytes()),
                &[],
                request,
                operation,
                &writes,
            )
            .unwrap();
        assert_eq!(declared, exact);
        assert_eq!(
            store
                .recover_planned_gated_consumption(&id, operation, &intent.scope_digest(), &writes)
                .unwrap(),
            Some(exact)
        );
        assert!(
            store
                .ready_planned_gated(None, 16)
                .unwrap()
                .ready
                .contains(&id)
        );
        assert!(matches!(
            dispatch_gated(
                &mut store,
                &mut NoDestination,
                Dispatch {
                    id: &id,
                    worker: &worker,
                    lease_ms: 60_000,
                    request,
                    operation,
                    writes: &writes,
                },
                |candidate| {
                    assert_eq!(candidate, &selection);
                    assert!(
                        candidate
                            .batches()
                            .iter()
                            .flat_map(|batch| &batch.batch.materializations)
                            .eq(f.verified.into_iter().take(intent.inputs().len()))
                    );
                    true
                },
            )
            .unwrap(),
            DispatchResult::NotAdmitted
        ));
        assert!(
            store
                .ready_planned_gated(None, 16)
                .unwrap()
                .ready
                .contains(&id)
        );
        assert_eq!(store.inspect_held_consumption(&id).unwrap(), None);
        assert_eq!(store.lookup_consumption_reconciliation(&id).unwrap(), None);
        eprintln!(
            "native {label} not_admitted operation={operation} inputs={:?}",
            intent.inputs()
        );
    }
    let mut fresh_run = f.dispatch.clone();
    fresh_run["binding"]["run"] = json!("fresh-run-same-singleton");
    refused((f.invoke)("submit", &fresh_run), "MERGE_BINDING_REFUSED");

    assert_eq!(
        store
            .consumed_input(f.original.scope(), &inputs[0])
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .consumed_input(f.original.scope(), &inputs[1])
            .unwrap(),
        None
    );
    let deployment = store.deployment().clone();
    drop(store);
    independent(f, &deployment, &grouped, &inputs[1..])
}

fn independent(
    f: Fixture<'_>,
    deployment: &flow_model::native_task::Deployment,
    grouped: &CaptureSelectionRequest<'_>,
    exact_inputs: &[String],
) -> Independent {
    let request = CaptureSelectionRequest {
        target: B2_RESOURCE,
        target_incarnation: "independent-v1",
        exact_inputs: Some(exact_inputs),
        ..*grouped
    };
    let selected = SqliteTaskStore::open_read_only(f.native)
        .unwrap()
        .plan_capture_inputs(&request)
        .unwrap();
    let input = &exact_inputs[0];
    let operation = selected.scope().application_digest(input).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, &operation).unwrap();
    let id = InvocationId {
        run: "independent-load".into(),
        revision: "later-cut".into(),
        task: "merge".into(),
    };
    let socket = f.endpoint.join("independent.sock");
    let roles = Pins {
        operator_uid: OPERATOR,
        receipt_uid: READER,
        receipt_socket: &socket,
    };
    let (binding, identity) = merge_binding(deployment, &id, &intent, B2_RESOURCE, &roles);
    let target = f.target.with_file_name("independent-target");
    fs::DirBuilder::new().mode(0o700).create(&target).unwrap();
    assign_role(&target, OPERATOR);
    fs::set_permissions(&target, fs::Permissions::from_mode(0o2750)).unwrap();
    let dest = target.join("orders.sqlite");
    seed_destination(&dest, &identity, Some(OPERATOR));
    let dispatch = json!({
        "binding":binding, "native_db":f.native, "merge_db":dest, "artifact_root":f.cas,
        "exact_selection":ExactCaptureRequest::from_request(&request).unwrap().canonical_json(),
    });
    assert_eq!(
        json_reply((f.invoke)("submit", &dispatch))["status"],
        "submitted"
    );
    let config = f.endpoint.join("independent.json");
    write_config(&config, &json!({"binding":binding, "merge_db":dest}));
    assign_role(&config, READER);
    let server = ReceiptService::start(f.merge, f.cwd, &config);
    let response = json_reply((f.invoke)("run", &dispatch));
    assert_eq!(response["status"], "accepted");
    assert_eq!(json_reply(server.finish())["status"], "served");
    assert!(!socket.exists());

    let commit = response["commit"].as_str().unwrap();
    let db = Connection::open_with_flags(&dest, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let (saved_operation, raw, calls, body): (String, String, u32, Vec<u8>) = db
        .query_row(
            "SELECT operation, confirmation, n, body FROM receipts, apply_probe, orders WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(saved_operation, operation);
    assert_eq!(calls, 1);
    assert_eq!(body, B2_BODY.as_bytes());
    let receipt_count: u32 = db
        .query_row("SELECT count(*) FROM receipts", [], |r| r.get(0))
        .unwrap();
    assert_eq!(receipt_count, 1);
    let saved = ConsumptionConfirmation::parse_retained(&raw, NAMESPACE).unwrap();
    assert!(intent.matches_confirmation(&saved));
    assert_eq!(saved.applied(), exact_inputs);
    assert_eq!(saved.changed_rows(), 1);
    let store = SqliteTaskStore::open_read_only(f.native).unwrap();
    let receipt = store.lookup(commit).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.invocation, id);
    assert_eq!(receipt.completion.outcome, saved.outcome_digest());
    assert!(store.materializations(commit).unwrap().is_empty());
    let accepted = Independent {
        scope: selected.scope().clone(),
        input: input.clone(),
        commit: commit.into(),
    };
    accepted.assert_retained(&store, f.original);
    eprintln!(
        "installed independent accepted input={input} commit={commit} changed_rows=1 receipts=1 apply_calls=1"
    );
    accepted
}
