//! Strict P1 -> P3 beside the unchanged singleton and optional owner pair.
use super::*;
use flow_core::capture_order::{
    AcceptancePolicy, ApplicationEvidence, AuthorizedOrder, Decision, InitialBoundary, Requirement,
    UnsatisfiedAction,
};
use flow_model::result_bundle::CheckSlot;
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate, PartitionSpace},
    native_consumption::ConsumptionScope,
    native_selection::CaptureSelection,
    native_task::{AcceptedCaptureBatch, Deployment},
    protected_admission::{StableKey, WriteScope, WriteSet},
    release::AssetCoordinate,
};
use flow_runtime::{
    capture_inbox::dispatch_ordered_sqlite,
    orders_snapshot::{self, STREAM, V1, V2, cursor, schema, window},
    protected_consumption::{DestinationLookup, Dispatch, DispatchResult, ProtectedDestination},
};
use flow_store::native_task::{
    DailyPredecessorPolicy, DailySchedulePoint, OrderedCapturePass, ordered_sensor_run_id,
};
use std::{collections::BTreeSet, os::unix::fs::MetadataExt};

const TARGET: &str = "warehouse";
const SENSOR: &str = "ordered-capture-sensor:sparse-orders";
const P1: &str = "sparse-p1";
const P3: &str = "sparse-p3";
const P3_BODY: &str = r#"{"order":1,"note":"third window"}"#;

#[path = "local_merge_hold_audit.rs"]
mod hold_audit;
#[path = "local_merge_managed_capture_catalog.rs"]
mod managed_capture_catalog;
#[path = "local_merge_ordered_restore.rs"]
mod ordered_restore;
#[path = "local_merge_sensor_race.rs"]
mod sensor_race;
#[path = "local_merge_two_consumers.rs"]
pub(super) mod two_consumers;

const ORIGINAL: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":1,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#;
// The schema-change snapshot retains the earlier row but has no changes after 1.
const SCHEMA_CHANGE: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":2,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#;
const CORRECTION: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":3,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]}"#;
const LATER_EMPTY: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":4,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]}"#;
const ORIGINAL_ROWS: &str = r#"[{"seq":1,"order":"A-17","quantity":2}]"#;
const CORRECTION_ROWS: &str = r#"[{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]"#;

fn declared_job_event() -> Value {
    let fields: Vec<_> = ["order", "quantity", "seq"]
        .into_iter()
        .map(|field| {
            json!({
                "namespace": "rustflow.orders-landing", "name": "orders", "field": field,
                "transformations": [{"type": "DIRECT", "subtype": "TRANSFORMATION"}],
            })
        })
        .collect();
    json!({
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "producer": "urn:rustflow:orders-merge",
        "eventTime": "2026-12-05T00:00:00Z",
        "job": {"namespace": "rustflow.orders-merge", "name": "initial-load"},
        "inputs": [{"namespace": "rustflow.orders-landing", "name": "orders"}],
        "outputs": [{"namespace": "rustflow.orders-target", "name": "orders",
            "facets": {"columnLineage": {
                "_producer": "urn:rustflow:orders-merge",
                "_schemaURL": "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
                "fields": {"body": {"inputFields": fields}},
            }}
        }],
    })
}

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
        sensor: bool,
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
            run: if sensor {
                ordered_sensor_run_id(&deployment.namespace, SENSOR, selection.scope(), &input.id)
                    .unwrap()
            } else {
                format!("load-{}", batch.commit)
            },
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

fn check_native_wait(native: &Path, successor: &Singleton) {
    struct NoDestination;

    impl DestinationLookup for NoDestination {
        fn lookup_original(
            &mut self,
            _: &ProtectedConsumptionIntent,
            _: &WriteSet,
        ) -> Option<ConsumptionConfirmation> {
            panic!("a waiting successor must not look up a receipt");
        }

        fn verify_confirmation(
            &mut self,
            _: &ConsumptionConfirmation,
        ) -> Result<(), flow_model::Error> {
            panic!("a waiting successor must not verify a receipt");
        }
    }

    impl ProtectedDestination for NoDestination {
        fn apply_once(
            &mut self,
            _: &ProtectedConsumptionIntent,
            _: &CaptureSelection,
            _: &WriteSet,
        ) -> Option<ConsumptionConfirmation> {
            panic!("a waiting successor must not apply");
        }
    }

    let mut store = SqliteTaskStore::open(native).unwrap();
    let worker = store.register_worker("test-ordered-merge").unwrap();
    let writes = WriteSet::new(
        StableKey::new(&store.deployment().namespace).unwrap(),
        &[WriteScope::Resource(StableKey::new(TARGET).unwrap())],
    )
    .unwrap();
    let request = successor.exact.as_request();
    assert!(matches!(
        dispatch_ordered_sqlite(
            &mut store,
            &mut NoDestination,
            Dispatch {
                id: &successor.id,
                worker: &worker,
                lease_ms: 60_000,
                request: &request,
                operation: successor.intent.operation(),
                writes: &writes,
            },
            |selection| successor.intent.selection_digest() == selection.digest(),
        )
        .unwrap(),
        DispatchResult::NotAdmitted
    ));
}

fn installed_captures(
    engine: &Path,
    workspace: &Path,
    native: &Path,
    mode: CaptureMode<'_>,
) -> ([EmptyCapture; 3], [String; 2], Receipt) {
    let initialized = json_reply(
        command_as(engine, workspace.parent().unwrap(), Some(OPERATOR))
            .args(["capture", "init"])
            .arg(workspace)
            .stdin(Stdio::null())
            .output()
            .unwrap(),
    );
    assert_eq!(initialized["status"], "initialized");
    {
        let store = SqliteTaskStore::open_read_only(native).unwrap();
        let deployment = store.deployment();
        assert_eq!(initialized["namespace"], deployment.namespace);
        assert_eq!(initialized["incarnation"], deployment.incarnation);
        assert_ne!(deployment.namespace, NAMESPACE);
    }
    let [(first, p1), (empty, gap), (third, p3)] = capture_sequence(
        engine,
        workspace,
        native,
        mode,
        [
            (1, ORIGINAL, 1, schema(&V1), Some(ORIGINAL_ROWS)),
            (2, SCHEMA_CHANGE, 2, schema(&V2), None),
            (3, CORRECTION, 2, schema(&V2), Some(CORRECTION_ROWS)),
        ],
    );
    (
        [first, empty, third],
        [p1.completion.commit, p3.completion.commit],
        gap,
    )
}

type SnapshotPoll<'a> = (u64, &'a [u8], u8, String, Option<&'a str>);

#[derive(Clone, Copy)]
enum CaptureMode<'a> {
    Direct,
    Backfill(&'a Path),
    Ordinary(&'a Path),
}

struct LandingRegistry {
    path: PathBuf,
    pin: Value,
    crossed_space: String,
    p3_only: String,
}

impl LandingRegistry {
    fn register(engine: &Path, private: &Path) -> Self {
        let path = private.join("partition-registry");
        let mapped = |verb: &str, args: &[&str]| {
            json_reply(
                command_as(engine, private, Some(OPERATOR))
                    .args(["mapped", verb])
                    .arg(&path)
                    .args(args)
                    .stdin(Stdio::null())
                    .output()
                    .unwrap(),
            )
        };
        let workspace = mapped(
            "init-partitions",
            &["command:r128:00000000000000000000000000000001"],
        );
        let register = |sequence: u32, days: &[i64]| {
            let declaration = private.join(format!("partition-space-{sequence}.json"));
            let members: Vec<_> = days
                .iter()
                .map(|&day| json!({"utc_day": day_value(day)}))
                .collect();
            write_config(
                &declaration,
                &json!({"kind": "partition_space", "payload": {"axes": ["utc_day"], "members": members}}),
            );
            assign_role(&declaration, OPERATOR);
            mapped(
                "register-partition",
                &[
                    declaration.to_str().unwrap(),
                    &format!("command:r128:{sequence:032x}"),
                ],
            )["record_id"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let space = register(2, &[1, 3]);
        let crossed_space = register(3, &[1, 3, 5]);
        let p3_only = register(4, &[3]);
        let pin = json!({
            "registry": path,
            "workspace_id": workspace["workspace_id"],
            "space_revision": space,
        });
        Self {
            path,
            pin,
            crossed_space,
            p3_only,
        }
    }

    fn coordinate(&self, deployment: &Deployment, day: i64) -> String {
        let limits = Limits {
            bytes: 4096,
            depth: 16,
            nodes: 256,
            integer_digits: 20,
        };
        let asset = AssetPayload::Key(
            AssetKey::new(&deployment.namespace, &["orders-landing".into()], limits).unwrap(),
        )
        .record(limits)
        .unwrap();
        AssetCoordinate {
            asset_key_id: asset["record_id"].as_str().unwrap().into(),
            scope: DeploymentScope {
                name: vec!["scheduled-orders".into()],
                account_scope: deployment.namespace.clone(),
                resource_scope: deployment.incarnation.clone(),
            },
            partition: Some(PartitionCoordinate {
                space_revision_id: self.pin["space_revision"].as_str().unwrap().into(),
                values: [("utc_day".into(), day_value(day))].into(),
            }),
        }
        .id(limits)
        .unwrap()
    }
}

fn day_value(day: i64) -> Value {
    json!({"tag": "int", "decimal": day.to_string()})
}

enum CaptureReadback {
    Direct(Value),
    Backfill {
        day: i64,
        selection: PathBuf,
        pin: String,
    },
}

fn ordinary_capture_command(
    console: &Path,
    workspace: &Path,
    plan: &Path,
    snapshot: Option<&Path>,
) -> Output {
    let mut command = command_as(
        Path::new("/daily-venv/bin/python"),
        workspace.parent().unwrap(),
        Some(OPERATOR),
    );
    let operation = if snapshot.is_some() {
        "ordinary-poll"
    } else {
        "ordinary-receipt"
    };
    command
        .args(["-I", "-B"])
        .arg(console)
        .args(["capture", operation])
        .arg(workspace)
        .arg("--plan")
        .arg(plan)
        .stdin(Stdio::null());
    if let Some(snapshot) = snapshot {
        command.arg("--snapshot").arg(snapshot);
    }
    command.output().unwrap()
}

fn ordinary_captures<const N: usize>(
    console: &Path,
    workspace: &Path,
    native: &Path,
    deployment: &Deployment,
    polls: [SnapshotPoll<'_>; N],
) -> [(EmptyCapture, Receipt); N] {
    let private = workspace.parent().unwrap();
    polls.map(|(through, source, _, schema, rows)| {
        let after = through - 1;
        let revision = i64::try_from(through).unwrap();
        let snapshot = private.join(format!("orders-{through}.json"));
        let plan = private.join(format!("ordinary-orders-{through}.json"));
        fs::write(&snapshot, source).unwrap();
        assign_role(&snapshot, OPERATOR);
        let pin = blob_digest(source);
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: revision - 1,
            next_cursor: cursor(through),
            window: window(after, through, &pin),
            schema: schema.clone(),
        };
        let profile = json!({
            "version": 1, "deployment": deployment, "expected_revision": revision - 1,
            "after": after, "through": through, "snapshot_sha256": pin, "schema": schema,
            "coverage": if rows.is_some() { "batch" } else { "empty" },
        });
        write_config(&plan, &profile);
        assign_role(&plan, OPERATOR);
        let invoke = |source| ordinary_capture_command(console, workspace, &plan, source);
        assert_eq!(json_reply(invoke(None))["status"], "unissued");
        let accepted = json_reply(invoke(Some(&snapshot)));
        let receipt: Receipt = serde_json::from_value(accepted["receipt"].clone()).unwrap();
        assert_eq!(receipt.completion.fence.invocation.task, "extract-orders");
        assert_eq!(receipt.completion.fence.epoch, 1);
        assert_eq!(&receipt.completion.fence.deployment, deployment);
        assert_eq!(accepted["revision"], revision);
        assert_eq!(accepted["window"], capture.window);
        assert_eq!(accepted["schema"], capture.schema);
        assert_eq!(
            accepted["materializations"].as_array().unwrap().len(),
            usize::from(rows.is_some())
        );
        fs::remove_file(&snapshot).unwrap();

        let retained_bytes = ordered_restore::native_bytes(native);
        assert_eq!(json_reply(invoke(None)), accepted);
        assert_eq!(json_reply(invoke(Some(&snapshot))), accepted);
        let mut crossed = profile.clone();
        crossed["snapshot_sha256"] = json!(blob_digest(b"another sealed snapshot"));
        write_config(&plan, &crossed);
        refused(
            invoke(None),
            "native task coordination or inspection failed",
        );
        assert!(ordered_restore::native_bytes(native) == retained_bytes);
        write_config(&plan, &profile);
        (capture, receipt)
    })
}

fn utc_calendar() -> Vec<u8> {
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 2, 1, 4] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * 86_400i32, 10 * 86_400] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    tzif.extend_from_slice(&[0; 8]); // Two transition indices and one UTC type.
    tzif.extend_from_slice(b"UTC\0");
    tzif
}

fn capture_sequence<const N: usize>(
    engine: &Path,
    workspace: &Path,
    native: &Path,
    mode: CaptureMode<'_>,
    polls: [SnapshotPoll<'_>; N],
) -> [(EmptyCapture, Receipt); N] {
    let private = workspace.parent().unwrap();
    let deployment = SqliteTaskStore::open_read_only(native)
        .unwrap()
        .deployment()
        .clone();
    let console = match mode {
        CaptureMode::Direct => None,
        CaptureMode::Backfill(console) => Some(console),
        CaptureMode::Ordinary(console) => {
            return ordinary_captures(console, workspace, native, &deployment, polls);
        }
    };
    const DAY: i64 = 86_400;
    let tzif = utc_calendar();
    let schedule_command = |action: &str, profile: &Path, args: &[&str]| {
        let mut command = match console {
            None => {
                let mut command = command_as(engine, private, Some(OPERATOR));
                command.arg("__daily_schedule_operator");
                command
            }
            Some(console) => {
                let mut command =
                    command_as(Path::new("/daily-venv/bin/python"), private, Some(OPERATOR));
                command.args(["-I", "-B"]).arg(console).arg("schedule");
                command
            }
        };
        command
            .arg(action)
            .arg(profile)
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    let schedule = |action: &str, profile: &Path, args: &[&str]| {
        json_reply(schedule_command(action, profile, args))
    };
    let registry = std::env::var_os("RUSTFLOW_TEST_REGISTERED_LANDING").map(|_| {
        assert!(matches!(mode, CaptureMode::Direct));
        LandingRegistry::register(engine, private)
    });
    // Observe physical files only as a fixture oracle. Selection below uses
    // exclusively the accepted native materialization records.
    let objects = workspace.join("cas").join(&deployment.namespace);
    let inventory = || {
        fs::read_dir(&objects)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                assert!(entry.file_type().unwrap().is_file());
                entry.file_name()
            })
            .collect::<BTreeSet<_>>()
    };
    let mut expected_objects = inventory();

    struct Occurrence {
        capture: EmptyCapture,
        receipt: Receipt,
        profile: PathBuf,
        snapshot: PathBuf,
        handoff: PathBuf,
        readback: CaptureReadback,
    }
    let occurrences = polls.map(|(through, snapshot_bytes, schema_version, schema, rows)| {
        let after = through - 1;
        let day = i64::try_from(through).unwrap();
        let observed_utc = day * DAY;
        let trigger = format!("sparse-orders-{day}");
        let request_key = format!("schedule-tick-v1:{observed_utc}");
        let handoff = workspace.join(&trigger);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        assign_role(&handoff, OPERATOR);
        let snapshot = private.join(format!("orders-{day}.json"));
        fs::write(&snapshot, snapshot_bytes).unwrap();
        assign_role(&snapshot, OPERATOR);
        fs::set_permissions(&snapshot, fs::Permissions::from_mode(0o400)).unwrap();
        let digest = blob_digest(snapshot_bytes);
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: day - 1,
            next_cursor: cursor(through),
            window: window(after, through, &digest),
            schema,
        };
        let mut orders = json!({
            "request_key": request_key, "snapshot": snapshot, "snapshot_sha256": digest,
            "expected_revision": capture.expected_revision, "after": after, "through": through,
            "schema_version": schema_version,
        });
        let (action, field, definition) = if let Some(rows) = rows {
            orders["member"] = json!({"sha256":blob_digest(rows.as_bytes()), "bytes":rows.len()});
            (
                "provision-batch",
                "batch_orders",
                blob_digest(b"rustflow/scheduled-orders-batch-reader/v1"),
            )
        } else {
            (
                "provision-empty",
                "empty_orders",
                blob_digest(orders_snapshot::READER),
            )
        };
        let mut config = json!({
            "version": 1, "native_db": native, "commands_dir": handoff,
            "namespace": deployment.namespace, "incarnation": deployment.incarnation,
            "trigger": trigger, "first_day": day, "last_day": day,
            "second_of_day": 0, "max_lateness_seconds": 0,
            "tzif": tzif, "horizon_start_utc": -DAY, "horizon_end_utc": 9 * DAY,
            "task": "capture-orders", "definition": definition,
            "wake": {"observed_utc": observed_utc, "page_days": 1, "after_revision": 0,
                     "evaluation_limit": 2, "expected_cursor_revision": 0},
        });
        config[field] = orders;
        if let Some(registry) = registry.as_ref().filter(|_| rows.is_some()) {
            config["registered_landing"] = registry.pin.clone();
        }
        let profile = private.join(format!("{trigger}.json"));
        write_config(&profile, &config);
        assign_role(&profile, OPERATOR);

        if let Some(registry) = registry.as_ref().filter(|_| day == 1) {
            let wrong_profile = profile.with_extension("wrong.json");
            let write_wrong = |space: &str| {
                let mut wrong = config.clone();
                wrong["registered_landing"]["space_revision"] = json!(space);
                write_config(&wrong_profile, &wrong);
                assign_role(&wrong_profile, OPERATOR);
            };
            let absent = format!("partition_space:{}", blob_digest(b"unregistered space"));
            for space in [&absent, &registry.p3_only] {
                write_wrong(space);
                refused(
                    schedule_command(action, &wrong_profile, &[]),
                    "DAILY_OPERATOR_REGISTERED_LANDING_REFUSED",
                );
            }
            assert!(inventory().is_empty());
            assert!(fs::read_dir(&handoff).unwrap().next().is_none());
            let original = schedule(action, &profile, &[]);
            assert_eq!(original["status"], "provisioned");
            write_wrong(&registry.crossed_space);
            refused(
                schedule_command(action, &wrong_profile, &[]),
                "DAILY_OPERATOR_PROVISION_REFUSED",
            );
            eprintln!("registered_landing unregistered_space=refused missing_day=refused crossed_space=refused");
        }
        let provisioned = schedule(action, &profile, &[]);
        assert_eq!(provisioned["status"], "provisioned");
        assert_eq!(provisioned["request_key"], request_key);
        assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);
        let (receipt, readback): (Receipt, _) = match console {
            None => {
                let wake = schedule("wake-once", &profile, &[]);
                assert_eq!(wake["status"], "admitted");
                assert_eq!(wake["evaluation"]["observed_utc"], observed_utc);
                assert_eq!(wake["selected"]["evaluation_id"], wake["evaluation"]["id"]);
                assert_eq!(wake["selected"]["request_key"], request_key);
                let receipt: Receipt =
                    serde_json::from_value(wake["capture_receipt"].clone()).unwrap();
                assert_eq!(
                    wake["selected"]["invocation"],
                    json!(receipt.completion.fence.invocation)
                );
                (receipt, CaptureReadback::Direct(wake))
            }
            Some(_) => {
                let store = SqliteTaskStore::open_read_only(native).unwrap();
                let checkpoint = store.checkpoint(STREAM).unwrap();
                assert_eq!(checkpoint.revision, capture.expected_revision);
                let offline = snapshot.with_extension("offline");
                fs::rename(&snapshot, &offline).unwrap();
                let wake = schedule("wake-once", &profile, &["--evaluate-only"]);
                assert_eq!(wake["status"], "evaluated");
                assert_eq!(wake["evaluation"]["observed_utc"], observed_utc);
                assert!(wake["selected"].is_null() && wake["capture_receipt"].is_null());
                let evaluation = wake["evaluation"]["id"].as_str().unwrap();
                let selected = schedule(
                    "backfill-select",
                    &profile,
                    &[&format!("{evaluation}:{day}")],
                );
                assert_eq!(
                    selected["selection"]["members"],
                    json!([{"day": day, "evaluation_id": evaluation, "request_key": request_key,
                            "due_utc": observed_utc}])
                );
                let selection = profile.with_extension("selection.json");
                write_config(&selection, &selected);
                assign_role(&selection, OPERATOR);
                let file = selection.to_str().unwrap();
                let pin = selected["pin"].as_str().unwrap().to_owned();
                let pending = schedule("backfill-inspect", &profile, &[file, &pin]);
                assert_eq!(
                    pending["progress"],
                    json!([{"day": day, "execution":
                    {"status": "not_observed_admitted", "invocation": null}}])
                );
                assert_eq!(store.checkpoint(STREAM).unwrap(), checkpoint);
                assert!(
                    store
                        .lookup_trigger_run(&trigger, &request_key)
                        .unwrap()
                        .is_none()
                );
                fs::rename(&offline, &snapshot).unwrap();
                let launch = schedule("backfill-launch", &profile, &[file, &pin, &day.to_string()]);
                assert_eq!(launch["status"], "accepted");
                let receipt = serde_json::from_value(launch["receipt"].clone()).unwrap();
                (
                    receipt,
                    CaptureReadback::Backfill {
                        day,
                        selection,
                        pin,
                    },
                )
            }
        };
        let invocation = &receipt.completion.fence.invocation;
        assert_eq!(receipt.completion.fence.epoch, 1);

        let store = SqliteTaskStore::open_read_only(native).unwrap();
        assert_eq!(store.trigger_cursor(&trigger).unwrap().revision, 1);
        let run = store
            .lookup_trigger_run(&trigger, &request_key)
            .unwrap()
            .unwrap();
        assert_eq!(run.id, invocation.run);
        assert_eq!(&receipt.completion.fence.deployment, store.deployment());
        let commit = &receipt.completion.commit;
        assert_eq!(store.lookup(commit).unwrap().as_ref(), Some(&receipt));
        let items = store.materializations(commit).unwrap();
        assert_eq!(items.len(), usize::from(rows.is_some()));
        if let Some(rows) = rows {
            let artifact = ArtifactRef::local(
                &deployment.namespace,
                &blob_digest(rows.as_bytes()),
                rows.len() as u64,
            )
            .unwrap();
            assert_eq!(items[0].artifact, artifact);
            if let Some(registry) = &registry {
                assert_eq!(items[0].coordinate, registry.coordinate(&deployment, day));
                eprintln!(
                    "registered_landing revision={day} materialization={} coordinate={}",
                    items[0].id, items[0].coordinate
                );
            }
            let name = artifact.local_blob_name().unwrap();
            assert_eq!(fs::read(objects.join(&name)).unwrap(), rows.as_bytes());
            expected_objects.insert(name.into());
        } else {
            assert_eq!(
                receipt.completion.outcome,
                capture.outcome_digest().unwrap()
            );
        }
        assert_eq!(inventory(), expected_objects, "CAS files after poll {day}");
        eprintln!(
            "scheduled_capture revision={day} materializations={} cas_files={}",
            items.len(),
            expected_objects.len()
        );
        let checkpoint = store.checkpoint(STREAM).unwrap();
        assert_eq!(checkpoint.revision, capture.revision().unwrap());
        assert_eq!(
            checkpoint.cursor.as_deref(),
            Some(capture.next_cursor.as_str())
        );
        Occurrence {
            capture,
            receipt,
            profile,
            snapshot,
            handoff,
            readback,
        }
    });
    if let Some(registry) = &registry {
        let path = private.join("stale-registration.json");
        let handoff = workspace.join("stale-registration");
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        assign_role(&handoff, OPERATOR);
        let mut stale: Value =
            serde_json::from_slice(&fs::read(&occurrences[0].profile).unwrap()).unwrap();
        stale["trigger"] = json!("stale-registration");
        stale["commands_dir"] = json!(handoff);
        write_config(&path, &stale);
        assign_role(&path, OPERATOR);
        let store = SqliteTaskStore::open_read_only(native).unwrap();
        let checkpoint = store.checkpoint(STREAM).unwrap();
        assert_eq!(
            schedule("provision-batch", &path, &[])["status"],
            "provisioned"
        );
        refused(
            schedule_command("wake-once", &path, &[]),
            "DAILY_OPERATOR_ADMISSION_STALE",
        );
        assert_eq!(store.checkpoint(STREAM).unwrap(), checkpoint);
        assert!(
            store
                .lookup_trigger_run("stale-registration", "schedule-tick-v1:86400")
                .unwrap()
                .is_none()
        );
        assert_eq!(inventory(), expected_objects);
        fs::rename(&registry.path, registry.path.with_extension("offline")).unwrap();
        eprintln!("registered_landing stale_predecessor=refused replay_registry=offline");
    }
    // Recover the original receipts without their source exports.
    for occurrence in &occurrences {
        fs::remove_file(&occurrence.snapshot).unwrap();
    }
    for occurrence in &occurrences {
        match &occurrence.readback {
            CaptureReadback::Direct(wake) => {
                if occurrence.capture.revision() == Some(3) {
                    let args = [
                        wake["evaluation"]["id"].as_str().unwrap(),
                        wake["selected"]["request_key"].as_str().unwrap(),
                    ];
                    let original = schedule("inspect", &occurrence.profile, &args);
                    let mut pinned: Value =
                        serde_json::from_slice(&fs::read(&occurrence.profile).unwrap()).unwrap();
                    pinned["inputs"] = original["target"]["inputs"].clone();
                    pinned["output_contract"] = original["target"]["output_contract"].clone();
                    let pin_profile = occurrence.profile.with_extension("pinned.json");
                    let write_pin = |profile: &Value| {
                        write_config(&pin_profile, profile);
                        assign_role(&pin_profile, OPERATOR);
                    };
                    write_pin(&pinned);
                    assert_eq!(schedule("inspect", &pin_profile, &args), original);
                    let partition = MaterializedOutputContract::new(vec![sparse_slot("P3")])
                        .unwrap()
                        .digest();
                    assert_ne!(pinned["output_contract"], partition);
                    pinned["output_contract"] = json!(partition);
                    write_pin(&pinned);
                    let output = schedule_command("provision-batch", &pin_profile, &[]);
                    refused(output, "INVALID_DAILY_OPERATOR_CONFIG");
                    eprintln!(
                        "scheduled_capture revision=3 alternate_output_pin=INVALID_DAILY_OPERATOR_CONFIG"
                    );
                }
                let commands = || {
                    ["wake.command", "occurrence.command"]
                        .map(|name| fs::read(occurrence.handoff.join(name)).unwrap())
                };
                let original_commands = commands();
                assert_eq!(
                    schedule("resolve", &occurrence.profile, &[]),
                    json!({
                        "acceptance": {"status": "retained", "result": wake["evaluation"]},
                        "admission": {"status": "retained", "result": wake["selected"]},
                        "capture_receipt": occurrence.receipt,
                    })
                );
                assert_eq!(commands(), original_commands);
            }
            CaptureReadback::Backfill {
                day,
                selection,
                pin,
            } => {
                let args = [selection.to_str().unwrap(), pin];
                let retained = schedule("backfill-inspect", &occurrence.profile, &args);
                assert_eq!(retained["pin"], *pin);
                assert_eq!(
                    retained["progress"],
                    json!([{"day": day, "execution":
                        {"status": "accepted", "receipt": occurrence.receipt}}])
                );
                let id = &occurrence.receipt.completion.fence.invocation;
                let store = SqliteTaskStore::open_read_only(native).unwrap();
                let run = store.read_accepted_catalog_run(&id.run, &[]).unwrap();
                let [task] = run.tasks.as_slice() else {
                    panic!("expected the one selected capture task");
                };
                assert_eq!(task.receipt, occurrence.receipt);
                assert_eq!(task.attempts.len(), 1);
            }
        }
    }
    assert_eq!(
        inventory(),
        expected_objects,
        "CAS files after capture replay"
    );
    occurrences.map(|occurrence| (occurrence.capture, occurrence.receipt))
}

pub(super) fn check(associated: bool, capture_engine: Option<&Path>, lose_ack: bool) {
    check_pair(associated, capture_engine, lose_ack, false, false);
}

pub(super) fn check_cross_run(engine: &Path) {
    check_pair(true, Some(engine), false, true, false);
}

pub(super) fn check_sensor_cross_run(engine: &Path) {
    check_pair(true, Some(engine), false, true, true);
}

pub(super) fn check_sensor(engine: &Path) {
    check_pair(true, Some(engine), false, false, true);
    check_pair(true, Some(engine), true, false, true);
}

pub(super) fn check_checked_ordered_sensor(engine: &Path) {
    assert!(std::env::var_os("RUSTFLOW_TEST_CHECKED_ORDERED").is_some());
    check_pair(true, Some(engine), true, false, true);
}

pub(super) fn check_sensor_race(engine: &Path) {
    check_pair_with_policy(true, Some(engine), true, false, true, SensorControl::Race);
}

pub(super) fn check_exact_pass_sensor(engine: &Path) {
    for (case, lose_ack) in [
        (PassCase::Missing, false),
        (PassCase::Fail, false),
        (PassCase::Pass, false),
        (PassCase::Pass, true),
    ] {
        check_pair_with_policy(
            true,
            Some(engine),
            lose_ack,
            false,
            true,
            SensorControl::Pass(case),
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PassCase {
    Missing,
    Fail,
    Pass,
}

enum SensorControl {
    Normal,
    Race,
    Daily(DailyCase),
    Pass(PassCase),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DailyCase {
    Missing,
    Held,
    Failed,
    Repaired,
    /// The predecessor is a once-only loader whose lost acknowledgement is
    /// held until an explicit `reconcile-once`.
    OnceReconciled,
}

struct DailyFixture {
    policy: DailyPredecessorPolicy,
    original: Option<DailyRoot>,
    repair: Option<DailyRoot>,
    unapproved: Option<DailyRoot>,
    /// A provisioned, not yet woken second schedule of the same day and plan.
    other: Option<PathBuf>,
    workspace: PathBuf,
}

struct DailyRoot {
    profile: PathBuf,
    evaluation: String,
    request: String,
    id: InvocationId,
}

fn daily_command(action: &str, profile: &Path) -> Command {
    let python = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_DAILY_PYTHON").unwrap());
    let mut cmd = command_as(&python, profile.parent().unwrap(), Some(OPERATOR));
    cmd.args(["-I", "-m", "flow_sdk._local_cli", "schedule", action])
        .arg(profile);
    cmd
}

impl DailyRoot {
    fn command(&self, action: &str) -> Command {
        let mut cmd = daily_command(action, &self.profile);
        cmd.args([&self.evaluation, &self.request]);
        cmd
    }

    fn resolve(&self) -> Value {
        json_reply(self.command("resolve-task").output().unwrap())
    }

    fn launch(&self) -> Value {
        let report = json_reply(self.command("launch-task").output().unwrap());
        assert_eq!(report, self.resolve());
        report
    }
}

impl DailyFixture {
    fn prepare(native: &Path, case: DailyCase) -> Self {
        let workspace = native.parent().unwrap();
        let deployment = SqliteTaskStore::open_read_only(native)
            .unwrap()
            .deployment()
            .clone();
        let tzif = utc_calendar();
        let horizon = (0, 5 * 86_400);
        let plan = workspace.join("daily-plan.json");
        let inputs = workspace.join("daily-inputs.json");
        let once = case == DailyCase::OnceReconciled;
        let decorator = if once {
            r#"@task(once={"asset": "warehouse:orders-validation", "partition": "day-occurrence.period"})"#
        } else {
            "@task"
        };
        let source = r#"from flow_sdk.local import task

DECORATOR
def validate():
    from pathlib import Path
    from time import sleep
    mode = Path("daily-mode").read_text()
    with Path("daily-entries").open("a") as entered:
        entered.write(mode + "\n")
    if mode == "hold":
        while not Path("daily-release").exists():
            sleep(0.01)
    if mode == "fail":
        raise ValueError("invalid daily orders")
    return False
"#
        .replace("DECORATOR", decorator);
        let mut declared = json!({"name":"validate","inputs":{}});
        if once {
            declared["once"] = json!([{"asset":"warehouse:orders-validation","partition":"day-occurrence.period"}]);
        }
        write_config(
            &plan,
            &json!({"version":1,"source":source,"tasks":[declared]}),
        );
        write_config(&inputs, &json!({}));
        for path in [&plan, &inputs] {
            assign_role(path, OPERATOR);
        }
        let provision = |trigger: &str, observed_utc| {
            let profile = workspace.join(format!("{trigger}.json"));
            let handoff = workspace.join(trigger);
            fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
            assign_role(&handoff, OPERATOR);
            write_config(
                &profile,
                &json!({
                    "version":1, "native_db":native, "commands_dir":handoff,
                    "namespace":deployment.namespace, "incarnation":deployment.incarnation, "trigger":trigger,
                    "first_day":1, "last_day":1, "second_of_day":0, "max_lateness_seconds":60,
                    "tzif":tzif, "horizon_start_utc":horizon.0, "horizon_end_utc":horizon.1,
                    "task":"validate", "ordinary_root":{"plan":plan,"retained_inputs":inputs},
                    "wake":{"observed_utc":observed_utc,"page_days":1,"after_revision":0,
                        "evaluation_limit":2,"expected_cursor_revision":0}
                }),
            );
            assign_role(&profile, OPERATOR);
            let provisioned =
                json_reply(daily_command("provision-task", &profile).output().unwrap());
            assert_eq!(provisioned["status"], "provisioned");
            (profile, provisioned)
        };
        let register = |trigger: &str, observed_utc| {
            let (profile, provisioned) = provision(trigger, observed_utc);
            let wake = json_reply(daily_command("wake-once", &profile).output().unwrap());
            let evaluation = wake["evaluation"]["id"].as_str().unwrap().to_owned();
            let root = if wake["status"] == "admitted" {
                Some(DailyRoot {
                    profile,
                    evaluation: evaluation.clone(),
                    request: wake["selected"]["request_key"].as_str().unwrap().into(),
                    id: serde_json::from_value(wake["selected"]["invocation"].clone()).unwrap(),
                })
            } else {
                assert_eq!(wake["status"], "no_candidate");
                None
            };
            (
                DailySchedulePoint {
                    trigger: trigger.into(),
                    evaluation,
                },
                root,
                provisioned["catalog_cut_digest"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        };
        let (original_point, original, target_digest) = register(
            "orders-daily-validation",
            if case == DailyCase::Missing {
                86_461
            } else {
                86_400
            },
        );
        let (repair_point, repair) = if case == DailyCase::Repaired {
            let (point, root, cut) = register("orders-daily-validation-approved-repair", 86_400);
            assert_eq!(cut, target_digest);
            (Some(point), root)
        } else {
            (None, None)
        };
        let unapproved = (case == DailyCase::Repaired).then(|| {
            let (_, root, cut) = register("orders-daily-validation-unapproved", 86_400);
            assert_eq!(cut, target_digest);
            root.unwrap()
        });
        let other = once.then(|| provision("orders-daily-validation-other", 86_400).0);
        Self {
            policy: DailyPredecessorPolicy {
                consumer_day: 2,
                second_of_day: 0,
                max_lateness_seconds: 60,
                tzif,
                horizon_start_utc: horizon.0,
                horizon_end_utc: horizon.1,
                target_digest,
                on_unsatisfied: match case {
                    DailyCase::Missing => UnsatisfiedAction::Skip,
                    DailyCase::Held | DailyCase::Failed => UnsatisfiedAction::FailBeforeExecution,
                    DailyCase::Repaired | DailyCase::OnceReconciled => {
                        UnsatisfiedAction::WaitForRepair
                    }
                },
                original: original_point,
                repair: repair_point,
            },
            original,
            repair,
            unapproved,
            other,
            workspace: workspace.into(),
        }
    }

    fn mode(&self, mode: &str) {
        let path = self.workspace.join("daily-mode");
        fs::write(&path, mode).unwrap();
        assign_role(&path, OPERATOR);
    }
}

pub(super) fn check_daily_policy(engine: &Path) {
    for case in [
        DailyCase::Missing,
        DailyCase::Held,
        DailyCase::Failed,
        DailyCase::Repaired,
        DailyCase::OnceReconciled,
    ] {
        check_pair_with_policy(
            true,
            Some(engine),
            false,
            false,
            true,
            SensorControl::Daily(case),
        );
    }
}

fn check_pair(
    associated: bool,
    capture_engine: Option<&Path>,
    lose_ack: bool,
    cross_run: bool,
    sensor: bool,
) {
    check_pair_with_policy(
        associated,
        capture_engine,
        lose_ack,
        cross_run,
        sensor,
        SensorControl::Normal,
    );
}

fn check_pair_with_policy(
    associated: bool,
    capture_engine: Option<&Path>,
    lose_ack: bool,
    cross_run: bool,
    sensor: bool,
    control: SensorControl,
) {
    let daily_case = if let SensorControl::Daily(case) = control {
        Some(case)
    } else {
        None
    };
    let pass_case = if let SensorControl::Pass(case) = control {
        Some(case)
    } else {
        None
    };
    let race = matches!(control, SensorControl::Race);
    let merge = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE").unwrap());
    assert!(merge.is_absolute() && fs::symlink_metadata(&merge).unwrap().is_file());
    let audit_flow = std::env::var_os("RUSTFLOW_TEST_ORDERED_HOLD_AUDIT").map(PathBuf::from);
    if let Some(flow) = &audit_flow {
        assert!(sensor && cross_run && flow.is_absolute() && flow.is_file());
    }
    let root = Scratch(std::env::temp_dir().join(format!("rf-sparse-{}", std::process::id())));
    let audit_owner_config = root.0.join("held-owner-pair.json");
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    fs::set_permissions(&root.0, fs::Permissions::from_mode(0o755)).unwrap();
    let [private, target, endpoint] = ["private", "target", "endpoint"].map(|n| root.0.join(n));
    for path in [&private, &endpoint] {
        fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    }
    assign_role(&endpoint, READER);
    fs::set_permissions(&endpoint, fs::Permissions::from_mode(0o2710)).unwrap();
    let socket = endpoint.join("original.sock");
    let roles = Pins {
        operator_uid: OPERATOR,
        receipt_uid: READER,
        receipt_socket: &socket,
    };
    let workspace = private.join("capture");
    let (native, cas) = if capture_engine.is_some() {
        (workspace.join("native.sqlite"), workspace.join("cas"))
    } else {
        (private.join("state.sqlite"), private.join("cas"))
    };
    let [first_body, third_body] = if capture_engine.is_some() {
        [ORIGINAL_ROWS, CORRECTION_ROWS]
    } else {
        [BODY, P3_BODY]
    };
    let registered_landing = std::env::var_os("RUSTFLOW_TEST_REGISTERED_LANDING").is_some();
    let ([first, empty, third], [first_commit, third_commit], empty_receipt, native_capture) =
        if let Some(engine) = capture_engine {
            assign_role(&private, OPERATOR);
            let (captures, commits, gap) =
                installed_captures(engine, &workspace, &native, CaptureMode::Direct);
            (captures, commits, gap, None)
        } else {
            let [first, empty, third] = [1, 2, 3].map(|index| EmptyCapture {
                source: "orders".into(),
                expected_revision: index - 1,
                next_cursor: blob_digest(format!("cursor-{index}").as_bytes()),
                window: blob_digest(format!("window-{index}").as_bytes()),
                schema: blob_digest(format!("schema-{index}").as_bytes()),
            });
            fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
            let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
            let mut store = SqliteTaskStore::initialize(&native, NAMESPACE).unwrap();
            fs::set_permissions(&native, fs::Permissions::from_mode(0o600)).unwrap();
            let [slot1, slot3] = ["P1", "P3"].map(sparse_slot);
            let extract = capture_slot(
                &mut store,
                &artifacts,
                P1,
                first_body,
                &first,
                slot1.clone(),
            );
            let gap = finish_empty(&mut store, extract, &empty);
            capture_slot(
                &mut store,
                &artifacts,
                P3,
                third_body,
                &third,
                slot3.clone(),
            );
            (
                [first, empty, third],
                [P1.to_owned(), P3.to_owned()],
                gap,
                Some((artifacts, [slot1, slot3])),
            )
        };
    let source = first.source.as_str();
    let daily = daily_case.map(|case| DailyFixture::prepare(&native, case));

    // The stopped journey adds P4 only after the held P3 launch. The
    // standalone wake control already has a later empty when it wakes.
    let sensor_cut = if sensor && !cross_run {
        let [(capture, receipt)] = capture_sequence(
            capture_engine.unwrap(),
            &workspace,
            &native,
            CaptureMode::Direct,
            [(4, LATER_EMPTY, 2, schema(&V2), None)],
        );
        assert_eq!(capture.revision(), Some(4));
        assert_eq!(
            receipt.completion.outcome,
            capture.outcome_digest().unwrap()
        );
        Some((capture, receipt))
    } else {
        None
    };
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
        source,
        cut: 3,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let deployment = store.deployment().clone();
    let restore = std::env::var_os("RUSTFLOW_TEST_ORDERED_RESTORE").map(|_| {
        assert!(audit_flow.is_some());
        ordered_restore::Restore {
            engine: capture_engine.unwrap(),
            native: &native,
            cas: &cas,
            deployment: &deployment,
        }
    });
    let namespace = deployment.namespace.as_str();
    let source_checkpoint = store.checkpoint(source).unwrap();
    let latest = sensor_cut.as_ref().map_or(&third, |(capture, _)| capture);
    assert_eq!(Some(source_checkpoint.revision), latest.revision());
    assert_eq!(
        source_checkpoint.cursor.as_deref(),
        Some(latest.next_cursor.as_str())
    );
    let empty_pin = InitialBoundary {
        revision: 2,
        commit: &empty_receipt.completion.commit,
    };
    assert_eq!(
        store
            .read_completed_empty_capture(source, empty_pin, &empty.window)
            .unwrap(),
        Some(empty_receipt.clone())
    );
    assert!(store.lookup_bundle(empty_pin.commit).unwrap().is_none());
    assert!(store.materializations(empty_pin.commit).unwrap().is_empty());
    let pending = store.plan_pending_capture_inputs(&backlog).unwrap();
    let [p1, p3] = pending.batches() else {
        panic!("only the two nonempty source batches may be pending at cut 3");
    };
    assert_eq!(
        store
            .plan_pending_capture_inputs(&CaptureSelectionRequest { cut: 2, ..backlog })
            .unwrap()
            .batches(),
        std::slice::from_ref(p1)
    );
    for (index, (selected, capture, commit, body)) in [
        (p1, &first, &first_commit, first_body),
        (p3, &third, &third_commit, third_body),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(&selected.batch.commit, commit);
        assert_eq!(&selected.batch.capture, capture);
        assert_eq!(selected.reader, readers[&capture.schema]);
        let [item] = selected.batch.materializations.as_slice() else {
            panic!("singleton")
        };
        if let Some((artifacts, slots)) = &native_capture {
            assert_eq!(item.coordinate, slots[index].coordinate);
            assert_eq!(item.binding, slots[index].binding);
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
        // The supervisor checks metadata in both modes. Only the mapped
        // operator can verify CAS bytes after installed capture.
        assert_eq!(
            item.artifact,
            ArtifactRef::local(namespace, &blob_digest(body.as_bytes()), body.len() as u64)
                .unwrap()
        );
    }
    let [input1, input3] = [p1, p3].map(|selected| &selected.batch.materializations[0]);
    let checked = (std::env::var_os("RUSTFLOW_TEST_CHECKED_ORDERED").is_some()
        || matches!(pass_case, Some(PassCase::Pass | PassCase::Fail)))
    .then(|| {
        assert!(sensor && daily_case.is_none() && (pass_case.is_some() || lose_ack != cross_run));
        let subject = if cross_run { input3 } else { input1 };
        ordered_restore::CheckedLanding::accept(
            capture_engine.unwrap(),
            &native,
            &cas,
            subject,
            (pass_case == Some(PassCase::Pass)).then_some(first_body),
        )
    });
    let required_pass = pass_case.map(|_| {
        let evaluation = store.read_scheduled_capture_local_text_check().unwrap();
        let slot = match evaluation {
            Some(evaluation) => evaluation.contract.check_slots()[0].clone(),
            None => CheckSlot {
                contract: format!("contract:{}", blob_digest(b"absent owner evaluation")),
                subject_commit: input1.commit.clone(),
                subject: input1.check_subject(),
            },
        };
        OrderedCapturePass {
            slot,
            evaluation_commit: ordered_restore::CheckedLanding::EVALUATION.into(),
        }
    });
    assert_ne!(input1.id, input3.id);
    assert_ne!(input1.artifact, input3.artifact);
    assert_eq!(
        input1.coordinate == input3.coordinate,
        capture_engine.is_some() && !registered_landing
    );
    let [b1, b3] = [&p1.batch, &p3.batch];
    let [original, successor] =
        [b1, b3].map(|batch| Singleton::new(&store, &backlog, batch, &roles, &deployment, sensor));
    let scope = ConsumptionScope::new(
        namespace,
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
        namespace,
        scope: &scope,
        source,
        cut: 3,
        policy: &policy,
        initial: Some(InitialBoundary {
            revision: 1,
            commit: &first_commit,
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
    if capture_engine.is_none() {
        assign_tree(&private, OPERATOR);
    }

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
    let seed_noop = lose_ack && !race;
    let declaration = (sensor && cross_run).then(declared_job_event);
    let declaration_digest = declaration
        .as_ref()
        .map(|event| blob_digest(&serde_json::to_vec(event).unwrap()));
    let (dest, pair_path, pair, dispatch, next_dispatch) = if associated {
        let owner_config = root.0.join("provision.json");
        let owner_command = |action: &str, cfg: &Value, role| {
            write_config(&owner_config, cfg);
            assign_role(&owner_config, role);
            let mut command = command_as(&merge, &root.0, Some(role));
            command.arg(action).arg(&owner_config);
            command
        };
        let provision =
            |cfg: &Value, role| owner_command("provision-pair", cfg, role).output().unwrap();
        let resolve = |cfg: &Value| owner_command("resolve-pair", cfg, 0).output().unwrap();
        let pin = |load: &Singleton, batch: &AcceptedCaptureBatch| {
            let mut invocation = load.id.clone();
            if sensor {
                invocation.run.clear(); // The owner command derives the trigger run.
            }
            json!({
                "invocation":invocation, "revision":batch.capture.revision().unwrap(),
                "commit":batch.commit, "materialization":load.intent.inputs()[0],
            })
        };
        let mut cfg = json!({
            "version":1, "authority_dir":root.0, "native_db":native, "artifact_root":cas,
            "namespace":deployment.namespace, "incarnation":deployment.incarnation,
            "group":GROUP, "roles":roles, "resource":TARGET,
            "selection":{
                "consumer":backlog.consumer, "target":backlog.target,
                "target_incarnation":backlog.target_incarnation, "generation":backlog.generation,
                "policy":backlog.policy, "source":source, "cut":backlog.cut,
                "limit":backlog.limit, "readers":readers,
            },
            "operations":[pin(&original, b1), pin(&successor, b3)],
        });
        if sensor {
            cfg["sensor_trigger"] = json!(SENSOR);
        }
        if let Some(pin) = &declaration_digest {
            cfg["initial_declaration_digest"] = json!(pin);
        }
        if let Some(daily) = &daily {
            cfg["daily_predecessor"] = json!(daily.policy);
        }
        if let Some(pass) = &required_pass {
            cfg["required_pass"] = json!(pass);
        }
        let mut wrong = cfg.clone();
        wrong["operations"][0]["commit"] = json!(empty_pin.commit);
        refused(provision(&wrong, 0), "MERGE_BINDING_REFUSED");
        refused(provision(&cfg, OPERATOR), "MERGE_BINDING_REFUSED");
        refused(resolve(&cfg), "MERGE_BINDING_REFUSED");
        assert_eq!(fs::read_dir(&root.0).unwrap().count(), 3);
        let lost = owner_command("provision-pair", &cfg, 0)
            .stdout(Stdio::null())
            .output()
            .unwrap();
        assert!(lost.status.success() && lost.stdout.is_empty(), "{lost:?}");
        let result = json_reply(resolve(&cfg));
        assert_eq!(result["status"], "provisioned");
        assert_eq!(json_reply(resolve(&cfg)), result);
        refused(resolve(&wrong), "MERGE_BINDING_REFUSED");
        if declaration_digest.is_some() {
            let mut changed = cfg.clone();
            changed["initial_declaration_digest"] = json!(blob_digest(b"another owner pin"));
            refused(resolve(&changed), "MERGE_BINDING_REFUSED");
            refused(provision(&changed, 0), "MERGE_BINDING_REFUSED");
        }
        if required_pass.is_some() {
            let mut downgraded = cfg.clone();
            downgraded.as_object_mut().unwrap().remove("required_pass");
            refused(resolve(&downgraded), "MERGE_BINDING_REFUSED");
        }
        refused(
            owner_command("resolve-pair", &cfg, OPERATOR)
                .output()
                .unwrap(),
            "MERGE_BINDING_REFUSED",
        );
        let dispatch = result["dispatch"][0].clone();
        let next_dispatch = result["dispatch"][1].clone();
        let dest = PathBuf::from(dispatch["merge_db"].as_str().unwrap());
        let pair_path = PathBuf::from(dispatch["target_manifest"].as_str().unwrap());
        let saved_target = dest.with_file_name("owner-test-original.sqlite");
        fs::rename(&dest, &saved_target).unwrap();
        fs::copy(&saved_target, &dest).unwrap();
        assign_role(&dest, OPERATOR);
        refused(resolve(&cfg), "MERGE_BINDING_REFUSED");
        fs::rename(&saved_target, &dest).unwrap();
        assert_eq!(json_reply(resolve(&cfg)), result);
        if audit_flow.is_some() {
            write_config(&audit_owner_config, &cfg);
        }
        for (config, load) in [(&dispatch, &original), (&next_dispatch, &successor)] {
            assert_eq!(config["binding"], load.binding);
            assert_eq!(config["exact_selection"], load.exact.canonical_json());
            assert_eq!(config["merge_db"], json!(dest));
            assert_eq!(config["target_manifest"], json!(pair_path));
        }
        let db_bytes = fs::read(&dest).unwrap();
        let pair_bytes = fs::read(&pair_path).unwrap();
        refused(provision(&cfg, 0), "MERGE_BINDING_REFUSED");
        refused(provision(&wrong, 0), "MERGE_BINDING_REFUSED");
        assert_eq!(fs::read(&dest).unwrap(), db_bytes);
        assert_eq!(fs::read(&pair_path).unwrap(), pair_bytes);
        let pair_meta = fs::symlink_metadata(&pair_path).unwrap();
        assert_eq!(
            (pair_meta.uid(), pair_meta.gid(), pair_meta.mode() & 0o7777),
            (0, GROUP, 0o440)
        );
        let pair: Value = serde_json::from_slice(&pair_bytes).unwrap();
        let dest_meta = fs::symlink_metadata(&dest).unwrap();
        assert_eq!(pair["device"], dest_meta.dev());
        assert_eq!(pair["inode"], dest_meta.ino());
        assert_eq!(
            (dest_meta.uid(), dest_meta.gid(), dest_meta.mode() & 0o7777),
            (OPERATOR, GROUP, 0o640)
        );
        // An empty target is the normal path. Seed only the lost-ACK zero-row control.
        let db = Connection::open(&dest).unwrap();
        if seed_noop {
            db.execute("INSERT INTO orders VALUES (1, ?1)", [first_body.as_bytes()])
                .unwrap();
        }
        install_apply_probe(&db);
        (dest, pair_path, pair, dispatch, next_dispatch)
    } else {
        fs::DirBuilder::new().mode(0o700).create(&target).unwrap();
        assign_role(&target, OPERATOR);
        fs::set_permissions(&target, fs::Permissions::from_mode(0o2750)).unwrap();
        let dest = target.join("orders.sqlite");
        seed_destination(&dest, &original.manifest, Some(OPERATOR));
        let dispatch = original.dispatch(&native, &dest, &cas);
        let next_dispatch = successor.dispatch(&native, &dest, &cas);
        (dest, PathBuf::new(), Value::Null, dispatch, next_dispatch)
    };
    let write_pair = |path: &Path, pair: &Value, owner: u32| {
        write_config(path, pair);
        assign_role(path, owner);
        fs::set_permissions(path, fs::Permissions::from_mode(0o440)).unwrap();
    };
    let wake_profile = |config: &Value, revision: i64| {
        json!({
            "dispatch":config, "expected_revision":revision, "source_cut":source_checkpoint.revision,
        })
    };
    let launch = |config: &Value, revision| {
        if sensor {
            invoke("sensor-wake", &wake_profile(config, revision))
        } else {
            invoke("run", config)
        }
    };
    let delivery = |response: Value| {
        if sensor {
            assert_eq!(response["status"], "admitted");
            response["delivery"].clone()
        } else {
            response
        }
    };
    if associated {
        let before = fs::read(&dest).unwrap();
        let mut unordered = dispatch.clone();
        unordered.as_object_mut().unwrap().remove("order");
        refused(invoke("submit", &unordered), "MERGE_BINDING_REFUSED");
        unordered.as_object_mut().unwrap().remove("target_manifest");
        refused(invoke("submit", &unordered), "MERGE_BINDING_REFUSED");
        refused(
            invoke("bind-order", &next_dispatch),
            "MERGE_BINDING_REFUSED",
        );
        if let Some(case @ (PassCase::Missing | PassCase::Fail)) = pass_case {
            if case == PassCase::Missing {
                refused(invoke("bind-order", &dispatch), "MERGE_BINDING_REFUSED");
                refused(launch(&dispatch, 0), "MERGE_BINDING_REFUSED");
            } else {
                assert_eq!(
                    json_reply(invoke("bind-order", &dispatch))["status"],
                    "bound"
                );
                assert_eq!(json_reply(launch(&dispatch, 0))["status"], "waiting");
                assert_eq!(
                    json_reply(invoke("sensor-resolve", &wake_profile(&dispatch, 0)))["status"],
                    "unadmitted"
                );
            }
            let reader = SqliteTaskStore::open_read_only(&native).unwrap();
            assert_eq!(reader.trigger_cursor(SENSOR).unwrap().revision, 0);
            assert!(
                reader
                    .read_catalog_invocation(&original.id)
                    .unwrap()
                    .is_none()
            );
            assert!(
                reader
                    .lookup_trigger_run(SENSOR, original.intent.operation())
                    .unwrap()
                    .is_none()
            );
            assert!(
                reader
                    .read_consumed_input_confirmation(&scope, &input1.id)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(reader.checkpoint(source).unwrap(), source_checkpoint);
            assert_eq!(fs::read(&dest).unwrap(), before);
            eprintln!("exact_pass_sensor {case:?}: no request, invocation, or delivery");
            return;
        }
        assert_eq!(
            json_reply(invoke("bind-order", &dispatch))["status"],
            "bound"
        );
        let mut wrong = next_dispatch.clone();
        wrong["order"]["prior"] = json!({"revision":2,"commit":empty_pin.commit});
        refused(invoke("submit", &wrong), "MERGE_BINDING_REFUSED");
        if sensor {
            refused(invoke("submit", &next_dispatch), "MERGE_BINDING_REFUSED");
            let mut crossed = wake_profile(&dispatch, 0);
            crossed["dispatch"]["exact_selection"] = next_dispatch["exact_selection"].clone();
            refused(invoke("sensor-wake", &crossed), "MERGE_BINDING_REFUSED");
            let mut other_workspace = wake_profile(&dispatch, 0);
            other_workspace["dispatch"]["artifact_root"] = json!(private);
            refused(
                invoke("sensor-wake", &other_workspace),
                "MERGE_BINDING_REFUSED",
            );
            let mut quoted = wake_profile(&dispatch, 0);
            quoted["dispatch"]["binding"]["run"] = json!(format!("{}'", original.id.run));
            refused(invoke("sensor-wake", &quoted), "MERGE_BINDING_REFUSED");
            assert_eq!(json_reply(launch(&next_dispatch, 0))["status"], "waiting");
            assert_eq!(
                json_reply(invoke("sensor-resolve", &wake_profile(&dispatch, 0)))["status"],
                "unadmitted"
            );
            let read = SqliteTaskStore::open_read_only(&native).unwrap();
            assert_eq!(read.trigger_cursor(SENSOR).unwrap().revision, 0);
            assert!(
                read.lookup_trigger_run(SENSOR, successor.intent.operation())
                    .unwrap()
                    .is_none()
            );
        } else {
            assert_eq!(
                json_reply(invoke("submit", &next_dispatch))["status"],
                "submitted"
            );
            // No P1 attempt or write hold yet: exercise the native gate itself.
            check_native_wait(&native, &successor);
            assert_eq!(
                json_reply(invoke("run", &next_dispatch))["status"],
                "not_admitted"
            );
        }
        let mut unordered = next_dispatch.clone();
        unordered.as_object_mut().unwrap().remove("order");
        refused(invoke("run", &unordered), "MERGE_BINDING_REFUSED");
        assert_eq!(fs::read(&dest).unwrap(), before);
    }
    if sensor {
        refused(invoke("submit", &dispatch), "MERGE_BINDING_REFUSED");
    } else {
        assert_eq!(
            json_reply(invoke("submit", &dispatch))["status"],
            "submitted"
        );
    }
    let reader_path = endpoint.join("reader.json");
    let reader_config = |load: &Singleton| {
        let mut cfg = json!({"binding":load.binding, "merge_db":dest});
        if associated {
            cfg["target_manifest"] = json!(pair_path);
        }
        write_config(&reader_path, &cfg);
        assign_role(&reader_path, READER);
    };
    let raced_admission = race.then(|| {
        reader_config(&original);
        let path = private.join("racing-wake.json");
        write_config(&path, &wake_profile(&dispatch, 0));
        assign_role(&path, OPERATOR);
        let mut cmd = command_as(&merge, &root.0, Some(OPERATOR));
        cmd.arg("sensor-wake").arg(path);
        sensor_race::lose_after_apply(
            cmd,
            ReceiptService::start(&merge, &root.0, &reader_path),
            &dest,
            &socket,
            original.intent.operation(),
        )
    });
    let acknowledged = if lose_ack {
        if !race {
            // With no listener, the real destination transaction leaves P1 held.
            refused(launch(&dispatch, 0), "MERGE_UNCONFIRMED_CHECK_HISTORY");
        }
        let mut store = SqliteTaskStore::open(&native).unwrap();
        assert_eq!(
            store.cancel(&original.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        None
    } else {
        reader_config(&original);
        let server = ReceiptService::start(&merge, &root.0, &reader_path);
        let response = delivery(json_reply(launch(&dispatch, 0)));
        assert_eq!(json_reply(server.finish())["status"], "served");
        assert!(!socket.exists());
        Some(response)
    };
    if sensor {
        let recovered = json_reply(invoke("sensor-resolve", &wake_profile(&dispatch, 0)));
        let admission = &recovered["admission"];
        assert_eq!(admission["revision"], 1);
        assert_eq!(admission["invocation"], json!(original.id));
        assert_eq!(admission["request"], original.intent.operation());
        if let Some(expected) = raced_admission {
            assert_eq!(*admission, expected);
            let observer = SqliteTaskStore::open_read_only(&native).unwrap();
            sensor_race::assert_single_request(
                &observer,
                SENSOR,
                admission["evaluation"].as_str().unwrap(),
                original.intent.operation(),
                &original.id,
            );
            let held_bytes = fs::read(&dest).unwrap();
            assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
            sensor_race::independent_daily(&native);
            assert_eq!(
                json_reply(invoke("sensor-resolve", &wake_profile(&dispatch, 0))),
                recovered
            );
            assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
            assert_eq!(observer.trigger_cursor(SENSOR).unwrap().revision, 1);
            assert!(
                observer
                    .read_catalog_invocation(&successor.id)
                    .unwrap()
                    .is_none()
            );
            assert_eq!(fs::read(&dest).unwrap(), held_bytes);
        }
        if let Some(response) = &acknowledged {
            assert_eq!(
                recovered["receipt"]["completion"]["commit"],
                response["commit"]
            );
            assert!(recovered["hold"].is_null());
        } else {
            assert!(recovered["receipt"].is_null());
            assert!(recovered["hold"]["attempt"].is_string());
        }
        let before = fs::read(&dest).unwrap();
        let repeat = json_reply(launch(&dispatch, 0));
        assert_eq!(repeat["admission"], *admission);
        assert_eq!(delivery(repeat)["status"], "not_admitted");
        assert_eq!(fs::read(&dest).unwrap(), before);
        let mut wrong_cut = wake_profile(&dispatch, 0);
        wrong_cut["source_cut"] = json!(if cross_run { 4 } else { 3 });
        refused(invoke("sensor-wake", &wrong_cut), "MERGE_BINDING_REFUSED");
    }
    let store = SqliteTaskStore::open_read_only(&native).unwrap();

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
    let confirmation = ConsumptionConfirmation::parse_retained(&raw, namespace).unwrap();
    assert_eq!(operation, original.intent.operation());
    assert!(original.intent.matches_confirmation(&confirmation));
    assert_eq!(confirmation.applied(), original.intent.inputs());
    assert_eq!(confirmation.changed_rows(), u64::from(!seed_noop));
    assert_eq!(applications, 1);
    assert_eq!(body, first_body.as_bytes());
    let (receipt, audit) = if let Some(response) = acknowledged {
        assert_eq!(response["status"], "accepted");
        let receipt = store
            .lookup(response["commit"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert!(
            store
                .lookup_consumption_reconciliation(&original.id)
                .unwrap()
                .is_none()
        );
        (receipt, None)
    } else {
        let held = store
            .inspect_held_consumption(&original.id)
            .unwrap()
            .unwrap();
        if let Some(checked) = &checked {
            checked.inspect(&native, true);
            ordered_restore::Restore {
                engine: capture_engine.unwrap(),
                native: &native,
                cas: &cas,
                deployment: &deployment,
            }
            .reject_deactivation();
        }
        assert_eq!(held.intent, original.intent);
        assert_eq!(store.checkpoint(source).unwrap(), source_checkpoint);
        assert_eq!(
            store.plan_pending_capture_inputs(&backlog).unwrap(),
            pending
        );
        check_successor(&store, &order, &successor, b1, b3, None);
        assert_eq!(
            json_reply(invoke("run", &dispatch))["status"],
            "not_admitted"
        );
        let recovery = json!({
            "binding":original.binding, "native_db":native, "attempt":held.hold.summary.attempt,
            "hold_generation":held.hold.summary.generation, "actor":"fixture-operator",
            "reason":"original-sparse-receipt",
        });
        if associated {
            // A target receipt alone is insufficient. Even the genuine receipt
            // account cannot settle P1 using the genuine P3 binding.
            if sensor {
                assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                assert_eq!(store.trigger_cursor(SENSOR).unwrap().revision, 1);
                assert!(
                    store
                        .lookup_trigger_run(SENSOR, successor.intent.operation())
                        .unwrap()
                        .is_none()
                );
            } else {
                assert_eq!(
                    json_reply(invoke("run", &next_dispatch))["status"],
                    "not_admitted"
                );
                check_native_wait(&native, &successor);
            }
            assert_eq!(
                saved(),
                (operation.clone(), raw.clone(), applications, body.clone())
            );
            assert_eq!(fs::read(&dest).unwrap(), before);
            reader_config(&successor);
            let crossed = ReceiptService::start(&merge, &root.0, &reader_path);
            refused(
                invoke("reconcile", &recovery),
                "MERGE_UNCONFIRMED_CHECK_HISTORY",
            );
            refused(crossed.finish(), "MERGE_UNCONFIRMED_CHECK_HISTORY");
            assert_eq!(
                store.inspect_held_consumption(&original.id).unwrap(),
                Some(held.clone())
            );
            assert!(!socket.exists());
        }
        reader_config(&original);
        let server = ReceiptService::start(&merge, &root.0, &reader_path);
        let response = json_reply(invoke("reconcile", &recovery));
        assert_eq!(response["status"], "accepted");
        assert_eq!(json_reply(server.finish())["status"], "served");
        assert!(!socket.exists());
        let audit = store
            .lookup_consumption_reconciliation(&original.id)
            .unwrap()
            .unwrap();
        assert_eq!(audit.original, held);
        assert_eq!(audit.confirmation.canonical_json(), raw);
        let receipt = audit.result.receipt.clone();
        assert_eq!(receipt.completion.commit, response["commit"]);
        assert_eq!(receipt.completion.fence.attempt, held.hold.summary.attempt);
        (receipt, Some(audit))
    };
    let commit = &receipt.completion.commit;
    assert_eq!(receipt.completion.fence.invocation, original.id);
    assert_eq!(receipt.completion.fence.epoch, 1);
    if race {
        let accepted = store
            .read_accepted_catalog_run(&original.id.run, &[])
            .unwrap();
        assert_eq!(accepted.tasks.len(), 1);
        assert_eq!(accepted.tasks[0].attempts.len(), 1);
        assert_eq!(accepted.tasks[0].receipt, receipt);
    }
    assert_eq!(receipt.completion.outcome, confirmation.outcome_digest());
    assert_eq!(
        store
            .read_consumed_input_confirmation(&scope, &original.intent.inputs()[0])
            .unwrap(),
        Some((receipt.clone(), confirmation.clone()))
    );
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
    if pass_case == Some(PassCase::Pass) {
        let initial = wake_profile(&dispatch, 0);
        let resolved = json_reply(invoke("sensor-resolve", &initial));
        assert_eq!(resolved["receipt"], json!(receipt));
        let mut downgraded = pair.clone();
        downgraded["publication"]["sensor"]
            .as_object_mut()
            .unwrap()
            .remove("required_pass");
        let other_manifest = root.0.join("downgraded-pair.json");
        write_pair(&other_manifest, &downgraded, 0);
        let mut alternate = dispatch.clone();
        alternate["target_manifest"] = json!(other_manifest);
        refused(invoke("bind-order", &alternate), "MERGE_BINDING_REFUSED");
        refused(launch(&alternate, 0), "MERGE_BINDING_REFUSED");
        refused(
            invoke("sensor-resolve", &wake_profile(&alternate, 0)),
            "MERGE_BINDING_REFUSED",
        );
        assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
        assert_eq!(
            json_reply(invoke("sensor-resolve", &wake_profile(&next_dispatch, 1)))["status"],
            "unadmitted"
        );
        assert_eq!(json_reply(invoke("sensor-resolve", &initial)), resolved);
        assert_eq!(store.trigger_cursor(SENSOR).unwrap().revision, 1);
        assert!(
            store
                .read_catalog_invocation(&successor.id)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .lookup_trigger_run(SENSOR, successor.intent.operation())
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .read_consumed_input_confirmation(&scope, &input3.id)
                .unwrap()
                .is_none()
        );
        assert_eq!(store.checkpoint(source).unwrap(), source_checkpoint);
        assert_eq!(fs::read(&dest).unwrap(), before);
        if let Some(catalog) = std::env::var_os("RUSTFLOW_TEST_ORDERED_PASS_CATALOG") {
            if lose_ack {
                let pins = json!({
                    "format": "rustflow.catalog-ordered-pass-pins/1",
                    "workspace": deployment.namespace, "incarnation": deployment.incarnation,
                    "run": original.id.run,
                    "confirmation_commit": commit,
                    "evaluation_commit": ordered_restore::CheckedLanding::EVALUATION,
                    "sensor_evaluation": resolved["admission"]["evaluation"],
                    "confirmed": {
                        "revision": original.id.revision, "task": original.id.task,
                        "operation": original.intent.operation(),
                        "producer_commit": first_commit, "recipe": original.exact.canonical_json(),
                    },
                });
                // Refuse any accidental live observation: neither target nor
                // artifact root is at its configured path during publication.
                fs::rename(&dest, dest.with_extension("offline")).unwrap();
                fs::rename(&cas, cas.with_extension("offline")).unwrap();
                managed_capture_catalog::publish_pass(
                    capture_engine.unwrap(),
                    &native,
                    Path::new(&catalog),
                    &pins,
                    &third_commit,
                );
            }
            return;
        }
        let restorer = ordered_restore::Restore {
            engine: capture_engine.unwrap(),
            native: &native,
            cas: &cas,
            deployment: &deployment,
        };
        let offline_target = dest.with_extension("offline");
        let offline_pair = pair_path.with_extension("offline");
        fs::rename(&dest, &offline_target).unwrap();
        fs::rename(&pair_path, &offline_pair).unwrap();
        let (_, later) = sensor_cut.as_ref().unwrap();
        let target = restorer.prove(
            (source, source_checkpoint.revision),
            &[
                &first_commit,
                &empty_receipt.completion.commit,
                &third_commit,
                &later.completion.commit,
                ordered_restore::CheckedLanding::EVALUATION,
                commit,
            ],
            &[&original],
            checked.as_ref(),
        );
        let restored = SqliteTaskStore::open_read_only(&target).unwrap();
        let evaluation = resolved["admission"]["evaluation"].as_str().unwrap();
        let request = original.intent.operation();
        assert_eq!(
            restored
                .lookup_trigger_evaluation(SENSOR, evaluation)
                .unwrap(),
            store.lookup_trigger_evaluation(SENSOR, evaluation).unwrap(),
        );
        assert_eq!(
            restored.lookup_trigger_run(SENSOR, request).unwrap(),
            store.lookup_trigger_run(SENSOR, request).unwrap(),
        );
        assert!(
            restored
                .lookup_trigger_run(SENSOR, successor.intent.operation())
                .unwrap()
                .is_none()
        );
        assert!(
            restored
                .read_consumed_input_confirmation(&scope, &input3.id)
                .unwrap()
                .is_none()
        );
        let pins = |path| {
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap().query_row(
                "SELECT s.policy, s.check_pin, s.check_commit, i.gated_recipe FROM ordered_capture_scope s
                 JOIN invocation i ON (i.run,i.revision,i.task) = (?1,?2,?3)",
                params![original.id.run, original.id.revision, original.id.task],
                |row| Ok([row.get::<_, String>(0)?, row.get(1)?, row.get(2)?, row.get(3)?]),
            ).unwrap()
        };
        assert_eq!(pins(&target), pins(&native));
        assert_eq!(fs::read(&offline_target).unwrap(), before);
        fs::rename(offline_target, &dest).unwrap();
        fs::rename(offline_pair, &pair_path).unwrap();
        refused(launch(&dispatch, 0), "MERGE_BINDING_REFUSED");
        let mut crossed = dispatch.clone();
        crossed["native_db"] = json!(target);
        refused(launch(&crossed, 0), "MERGE_BINDING_REFUSED");
        refused(
            invoke("sensor-resolve", &wake_profile(&crossed, 0)),
            "MERGE_BINDING_REFUSED",
        );
        assert_eq!(fs::read(&dest).unwrap(), before);
        eprintln!(
            "exact_pass_sensor PASS: exact inactive copy; original admission and receipt retained; lost_ack={lose_ack}"
        );
        return;
    }
    if associated {
        let unchanged_pair = fs::read(&pair_path).unwrap();
        let fake = root.0.join("not-owner.json");
        let invalid = root.0.join("invalid-owner-pair.json");
        write_pair(&fake, &pair, OPERATOR);
        let mut changed = next_dispatch.clone();
        changed["target_manifest"] = json!(fake);
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        changed["target_manifest"] = json!(invalid);
        write_pair(&invalid, &pair, 0);
        fs::set_permissions(&invalid, fs::Permissions::from_mode(0o460)).unwrap();
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        let mut wrong = pair.clone();
        wrong["bindings"][1] = original.binding.clone();
        write_pair(&invalid, &wrong, 0);
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        wrong = pair.clone();
        wrong["bindings"][1]["roles"]["receipt_uid"] = json!(READER + 2);
        write_pair(&invalid, &wrong, 0);
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        wrong = pair.clone();
        wrong["inode"] = json!(fs::metadata(&dest).unwrap().ino() + 1);
        write_pair(&invalid, &wrong, 0);
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        let cloned = dest.parent().unwrap().join("copy.sqlite");
        fs::copy(&dest, &cloned).unwrap();
        assign_role(&cloned, OPERATOR);
        changed = next_dispatch.clone();
        changed["merge_db"] = json!(cloned);
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        changed = next_dispatch.clone();
        changed["binding"]["run"] = json!("alternate-p3");
        refused(invoke("submit", &changed), "MERGE_BINDING_REFUSED");
        refused(
            invoke("submit", &successor.dispatch(&native, &dest, &cas)),
            "MERGE_BINDING_REFUSED",
        );
        let receipt_fake = root.0.join("not-owner-receipt.json");
        write_pair(&receipt_fake, &pair, READER);
        write_config(
            &reader_path,
            &json!({
                "binding":successor.binding, "merge_db":dest, "target_manifest":receipt_fake,
            }),
        );
        refused(
            command_as(&merge, &root.0, Some(READER))
                .arg("serve-receipt")
                .arg(&reader_path)
                .output()
                .unwrap(),
            "MERGE_BINDING_REFUSED",
        );
        assert!(!socket.exists());
        assert_eq!(
            store
                .plan_pending_capture_inputs(&backlog)
                .unwrap()
                .batches(),
            std::slice::from_ref(p3)
        );
        assert_eq!(fs::read(&dest).unwrap(), before);
        if !lose_ack && !sensor {
            // A manifest without the owner's publication record retains the
            // legacy audit-only predecessor gate.
            let mut legacy = pair.clone();
            legacy.as_object_mut().unwrap().remove("publication");
            let path = root.0.join("legacy-pair.json");
            write_pair(&path, &legacy, 0);
            let mut legacy_dispatch = next_dispatch.clone();
            legacy_dispatch["target_manifest"] = json!(path);
            assert_eq!(
                json_reply(invoke("run", &legacy_dispatch))["status"],
                "not_admitted"
            );
            // The native confirmation is exact; a target receipt with even
            // different formatting cannot authorize applying the successor.
            let writable = Connection::open(&dest).unwrap();
            let replace = |text: &str| {
                assert_eq!(
                    writable
                        .execute(
                            "UPDATE receipts SET confirmation = ?1 WHERE operation = ?2",
                            params![text, operation],
                        )
                        .unwrap(),
                    1
                );
            };
            replace(&format!("{raw}\n"));
            refused(invoke("run", &next_dispatch), "MERGE_BINDING_REFUSED");
            assert_eq!(saved().2, 1);
            replace(&raw);
        }
        if sensor {
            let mut crossed = wake_profile(&next_dispatch, 1);
            crossed["dispatch"]["order"]["prior"] = json!({"revision":2,"commit":empty_pin.commit});
            refused(invoke("sensor-wake", &crossed), "MERGE_BINDING_REFUSED");
            assert_eq!(store.trigger_cursor(SENSOR).unwrap().revision, 1);
        }
        if let Some((case, daily)) = daily_case.zip(daily) {
            let profile = wake_profile(&next_dispatch, 1);
            let head = store.trigger_cursor(SENSOR).unwrap();
            let target = fs::read(&dest).unwrap();
            let no_effect = |revision| {
                assert_eq!(store.trigger_cursor(SENSOR).unwrap().revision, revision);
                assert!(
                    store
                        .read_catalog_invocation(&successor.id)
                        .unwrap()
                        .is_none()
                );
                assert!(
                    store
                        .lookup_trigger_run(SENSOR, successor.intent.operation())
                        .unwrap()
                        .is_none()
                );
                assert_eq!(fs::read(&dest).unwrap(), target);
            };
            if case == DailyCase::OnceReconciled {
                // The predecessor is a once-only loader. Its acknowledgement
                // is lost while the body runs; the scoped hold survives lease
                // loss, its own relaunch and another schedule's wake of the
                // same day, and the merge waits until an explicit
                // reconciliation records the original's confirmed result.
                let loader = daily.original.as_ref().unwrap();
                daily.mode("hold");
                let mut child = loader
                    .command("launch-task")
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap();
                let entered = daily.workspace.join("daily-entries");
                let deadline = Instant::now() + Duration::from_secs(20);
                while !entered.exists() {
                    assert!(Instant::now() < deadline && child.try_wait().unwrap().is_none());
                    std::thread::sleep(Duration::from_millis(10));
                }
                assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                no_effect(head.revision);
                let mut writer = SqliteTaskStore::open(&native).unwrap();
                assert_eq!(
                    writer.cancel(&loader.id).unwrap(),
                    Cancellation::HeldForRecovery
                );
                drop(writer);
                fs::write(daily.workspace.join("daily-release"), []).unwrap();
                assert!(!child.wait_with_output().unwrap().status.success());
                let held = loader.resolve();
                assert_eq!(held["status"], "held", "{held}");
                assert_eq!(held["hold"]["epoch"], 1);
                assert_eq!(
                    held["once"]["scopes"],
                    json!([{"asset":"warehouse:orders-validation","partition":"day-1"}])
                );
                refused(
                    loader.command("launch-task").output().unwrap(),
                    "DAILY_TASK_ONCE_SCOPE_HELD",
                );
                let other = daily.other.as_ref().unwrap();
                refused(
                    daily_command("wake-once", other).output().unwrap(),
                    "DAILY_TASK_ONCE_SCOPE_HELD",
                );
                assert!(
                    store
                        .lookup_trigger_run("orders-daily-validation-other", &loader.request)
                        .unwrap()
                        .is_none()
                );
                assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                no_effect(head.revision);
                assert_eq!(fs::read_to_string(&entered).unwrap(), "hold\n");

                // The owner confirms the original effect without a repeat.
                let deployment = store.deployment().clone();
                let python = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_DAILY_PYTHON").unwrap());
                let attempt = held["hold"]["attempt"].as_str().unwrap().to_owned();
                let generation = held["hold"]["generation"].to_string();
                let reconciled = json_reply(
                    command_as(&python, &daily.workspace, Some(OPERATOR))
                        .args([
                            "-I",
                            "-m",
                            "flow_sdk._local_cli",
                            "recovery",
                            "reconcile-once",
                        ])
                        .arg(&native)
                        .args([
                            deployment.namespace.as_str(),
                            deployment.incarnation.as_str(),
                            loader.id.run.as_str(),
                            loader.id.revision.as_str(),
                            loader.id.task.as_str(),
                            attempt.as_str(),
                            generation.as_str(),
                            "false",
                            "operator:j",
                            "validation-confirmed",
                            "--json",
                        ])
                        .output()
                        .unwrap(),
                );
                assert!(reconciled["data"].is_object(), "{reconciled}");
                let accepted = loader.resolve();
                assert_eq!(accepted["status"], "accepted", "{accepted}");
                assert_eq!(accepted["returned"], false);
                assert_eq!(accepted["once_resolution"]["actor"], "operator:j");
                refused(
                    loader.command("launch-task").output().unwrap(),
                    "DAILY_TASK_NOT_CLAIMABLE",
                );
                // A fresh step of the other schedule drains its queue without
                // a cursor pin and still refuses the retained day.
                let mut step: Value = serde_json::from_slice(&fs::read(other).unwrap()).unwrap();
                let handoff = daily.workspace.join("orders-daily-validation-other-step");
                fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
                assign_role(&handoff, OPERATOR);
                step["commands_dir"] = json!(handoff);
                step["wake"]
                    .as_object_mut()
                    .unwrap()
                    .remove("expected_cursor_revision");
                let step_profile = daily
                    .workspace
                    .join("orders-daily-validation-other-step.json");
                write_config(&step_profile, &step);
                assign_role(&step_profile, OPERATOR);
                refused(
                    daily_command("wake-once", &step_profile).output().unwrap(),
                    "DAILY_TASK_ONCE_SCOPE_RETAINED",
                );

                // The reconciled success satisfies the prior-day policy and
                // the merge applies the sparse successor exactly once.
                reader_config(&successor);
                let server = ReceiptService::start(&merge, &root.0, &reader_path);
                let admitted = json_reply(launch(&next_dispatch, 1));
                assert_eq!(json_reply(server.finish())["status"], "served");
                assert_eq!(admitted["status"], "admitted", "{admitted}");
                assert_eq!(admitted["decision"]["disposition"], "satisfied");
                let original = &admitted["decision"]["original"];
                assert_eq!(original["evaluation"], daily.policy.original.evaluation);
                assert_eq!(
                    original["reason"]["receipt"],
                    accepted["receipt"]["completion"]["commit"]
                );
                assert_eq!(original["reason"]["invocation"], json!(loader.id));
                assert_eq!(original["reason"]["succeeded"], true);
                assert_eq!(admitted["admission"]["invocation"], json!(successor.id));
                assert_eq!(fs::read_to_string(&entered).unwrap(), "hold\n");
                return;
            }
            let original_receipt = if let Some(root) = &daily.original {
                assert_eq!(
                    root.resolve(),
                    json!({"status":"inconclusive","invocation":root.id})
                );
                assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                no_effect(head.revision);
                if case == DailyCase::Held {
                    daily.mode("hold");
                    let mut child = root
                        .command("launch-task")
                        .stderr(Stdio::piped())
                        .spawn()
                        .unwrap();
                    let entered = daily.workspace.join("daily-entries");
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while !entered.exists() {
                        assert!(Instant::now() < deadline && child.try_wait().unwrap().is_none());
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                    no_effect(head.revision);
                    let mut writer = SqliteTaskStore::open(&native).unwrap();
                    assert_eq!(
                        writer.cancel(&root.id).unwrap(),
                        Cancellation::HeldForRecovery
                    );
                    fs::write(daily.workspace.join("daily-release"), []).unwrap();
                    assert!(!child.wait_with_output().unwrap().status.success());
                    let resolved = root.resolve();
                    assert_eq!(resolved["status"], "held");
                    assert_eq!(resolved["hold"]["epoch"], 1);
                    assert!(
                        !root
                            .command("launch-task")
                            .output()
                            .unwrap()
                            .status
                            .success()
                    );
                    assert_eq!(fs::read_to_string(entered).unwrap(), "hold\n");
                    assert_eq!(json_reply(launch(&next_dispatch, 1))["status"], "waiting");
                    assert_eq!(
                        json_reply(invoke("sensor-resolve", &profile))["status"],
                        "unadmitted"
                    );
                    no_effect(head.revision);
                    return;
                }
                daily.mode("fail");
                let accepted = root.launch();
                let receipt: Receipt = serde_json::from_value(accepted["receipt"].clone()).unwrap();
                assert_eq!(receipt.completion.status, OutcomeStatus::Failed);
                assert_eq!(receipt.completion.fence.invocation, root.id);
                Some(receipt)
            } else {
                None
            };
            let report = json_reply(launch(&next_dispatch, 1));
            assert_eq!(report["status"], "before_execution");
            assert_eq!(
                report["decision"]["disposition"],
                match case {
                    DailyCase::Missing => "skipped",
                    DailyCase::Failed => "failed_before_execution",
                    DailyCase::Repaired => "wait_for_repair",
                    DailyCase::Held | DailyCase::OnceReconciled => unreachable!(),
                }
            );
            let original = &report["decision"]["original"];
            assert_eq!(original["evaluation"], daily.policy.original.evaluation);
            assert_eq!(original["day"], 1);
            if case == DailyCase::Missing {
                assert_eq!(
                    original["reason"],
                    json!({"kind":"missed_deadline", "due_utc":86_400})
                );
            } else if let Some(receipt) = original_receipt {
                assert_eq!(original["reason"]["receipt"], receipt.completion.commit);
                assert_eq!(
                    original["reason"]["invocation"],
                    json!(receipt.completion.fence.invocation)
                );
            }
            assert_eq!(json_reply(invoke("sensor-resolve", &profile)), report);
            assert_eq!(json_reply(launch(&next_dispatch, 1)), report);
            refused(invoke("run", &next_dispatch), "MERGE_BINDING_REFUSED");
            no_effect(head.revision + 1);
            if let Some(repair) = &daily.repair {
                daily.mode("success");
                assert_eq!(
                    daily.unapproved.as_ref().unwrap().launch()["returned"],
                    false
                );
                assert_eq!(json_reply(launch(&next_dispatch, 2))["status"], "waiting");
                no_effect(head.revision + 1);
                let repaired = repair.launch();
                assert_eq!(repaired["returned"], false);
                assert!(
                    !repair
                        .command("launch-task")
                        .output()
                        .unwrap()
                        .status
                        .success()
                );
                assert_eq!(
                    fs::read_to_string(daily.workspace.join("daily-entries")).unwrap(),
                    "fail\nsuccess\nsuccess\n"
                );
                reader_config(&successor);
                let server = ReceiptService::start(&merge, &root.0, &reader_path);
                let admitted = json_reply(launch(&next_dispatch, 2));
                assert_eq!(json_reply(server.finish())["status"], "served");
                assert_eq!(admitted["status"], "admitted");
                assert_eq!(admitted["decision"]["original"], *original);
                assert_eq!(
                    admitted["decision"]["repair"]["reason"]["invocation"],
                    json!(repair.id)
                );
                assert_eq!(
                    admitted["decision"]["repair"]["reason"]["receipt"],
                    repaired["receipt"]["completion"]["commit"]
                );
                assert_eq!(admitted["admission"]["invocation"], json!(successor.id));
                assert_eq!(
                    admitted["admission"]["request"],
                    successor.intent.operation()
                );
                assert_eq!(saved().2, 2);
                assert_eq!(json_reply(invoke("sensor-resolve", &profile)), report);
                let resolved =
                    json_reply(invoke("sensor-resolve", &wake_profile(&next_dispatch, 2)));
                assert_eq!(resolved["decision"], admitted["decision"]);
                assert!(resolved["receipt"].is_object());
            }
            return;
        }
        if cross_run {
            // P1 is normally confirmed. P3 applies on the same target but has
            // no receipt listener, leaving its distinct original attempt held.
            refused(launch(&next_dispatch, 1), "MERGE_UNCONFIRMED_CHECK_HISTORY");
            let mut writer = SqliteTaskStore::open(&native).unwrap();
            assert_eq!(
                writer.cancel(&successor.id).unwrap(),
                Cancellation::HeldForRecovery
            );
            drop(writer);
            let held = store
                .inspect_held_consumption(&successor.id)
                .unwrap()
                .unwrap();
            assert_eq!(held.intent, successor.intent);
            assert_eq!(held.hold.summary.invocation, successor.id);
            assert_eq!(held.hold.summary.epoch, 1);
            assert!(held.hold.summary.generation > 0);
            let (raw3, actual, applications, count): (String, Vec<u8>, u32, u32) = db
                .query_row(
                    "SELECT confirmation, body, n, (SELECT count(*) FROM receipts)
                 FROM receipts, orders, apply_probe WHERE operation = ?1 AND id = 1",
                    [successor.intent.operation()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            let confirmation3 = ConsumptionConfirmation::parse_retained(&raw3, namespace).unwrap();
            assert!(successor.intent.matches_confirmation(&confirmation3));
            assert_eq!(confirmation3.changed_rows(), 1);
            assert_eq!((applications, count), (2, 2));
            assert_eq!(actual, third_body.as_bytes());
            let target_bytes = fs::read(&dest).unwrap();
            let sensor_report = if sensor {
                let head = store.trigger_cursor(SENSOR).unwrap();
                assert_eq!(head.revision, 2);
                let profile = wake_profile(&next_dispatch, 1);
                let reply = json_reply(invoke("sensor-resolve", &profile));
                assert_eq!(reply["status"], "admitted");
                assert!(reply["receipt"].is_null());
                assert_eq!(
                    reply["hold"],
                    json!({"attempt": held.hold.summary.attempt, "generation": held.hold.summary.generation})
                );
                let request_key = successor.intent.operation();
                let run = store
                    .lookup_trigger_run(SENSOR, request_key)
                    .unwrap()
                    .unwrap();
                assert_eq!(run.id, successor.id.run);
                let admission = &reply["admission"];
                let evaluation = store
                    .lookup_trigger_evaluation(SENSOR, admission["evaluation"].as_str().unwrap())
                    .unwrap()
                    .unwrap();
                assert_eq!(evaluation.expected_revision, 1);
                assert_eq!(evaluation.next_cursor, head.value);
                assert_eq!(evaluation.requests, [run.request]);
                assert_eq!(admission["request"], request_key);
                assert_eq!(admission["invocation"], json!(successor.id));
                assert_eq!(admission["revision"], head.revision);
                assert_eq!(store.trigger_cursor(SENSOR).unwrap(), head);
                assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                let repeat = json_reply(launch(&next_dispatch, 1));
                assert_eq!(repeat["admission"], *admission);
                assert_eq!(delivery(repeat)["status"], "not_admitted");
                assert_eq!(store.trigger_cursor(SENSOR).unwrap(), head);
                Some((profile, reply, head))
            } else {
                assert_eq!(
                    json_reply(invoke("run", &next_dispatch))["status"],
                    "not_admitted"
                );
                None
            };
            assert_eq!(fs::read(&dest).unwrap(), target_bytes);
            assert!(!socket.exists());
            if let Some(restore) = &restore {
                restore.reject_deactivation();
                let native_before = ordered_restore::native_bytes(&native);
                let blob = cas
                    .join(namespace)
                    .join(input3.artifact.local_blob_name().unwrap());
                let backup = workspace.join("held-landing-backup");
                fs::rename(&blob, &backup).unwrap();
                refused(
                    restore.repair_landing(&p3.batch, &backup),
                    "native task coordination or inspection failed",
                );
                assert!(!blob.exists());
                assert!(ordered_restore::native_bytes(&native) == native_before);
                assert_eq!(
                    store
                        .inspect_held_consumption(&successor.id)
                        .unwrap()
                        .as_ref(),
                    Some(&held)
                );
                assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                fs::rename(backup, blob).unwrap();
            }
            let audit = audit_flow.as_deref().map(|flow| {
                let retained_pair = json_reply(
                    command_as(&merge, &root.0, Some(0))
                        .arg("resolve-pair")
                        .arg(&audit_owner_config)
                        .output()
                        .unwrap(),
                );
                assert_eq!(
                    retained_pair,
                    json!({
                        "version":1, "status":"provisioned", "dispatch":[dispatch, next_dispatch],
                    })
                );
                let listener =
                    hold_audit::Audit::new(flow, &root.0, &native, &deployment, &held.hold);
                let history = listener.keep_held(&original.id);
                // The restore variant intentionally keeps the workspace
                // limited to approved captures and settled sensor loads.
                if restore.is_none() {
                    let mut contender_store = SqliteTaskStore::open(&native).unwrap();
                    let contender = Invocation {
                        id: InvocationId {
                            run: "overlapping-after-keep-held".into(),
                            revision: "r1".into(),
                            task: "competing-write".into(),
                        },
                        definition: blob_digest(b"competing writer"),
                        inputs: blob_digest(b"competing inputs"),
                        output_contract: blob_digest(b"competing output"),
                        loss_policy: LossPolicy::Hold,
                    };
                    let worker = contender_store.register_worker("competing-worker").unwrap();
                    contender_store
                        .submit_scoped(&contender, &held.hold.writes)
                        .unwrap();
                    assert!(
                        contender_store
                            .claim(&contender.id, &worker, 60_000)
                            .unwrap()
                            .is_none()
                    );
                }
                let (_, report, head) = sensor_report.as_ref().unwrap();
                let repeated = json_reply(launch(&next_dispatch, 1));
                assert_eq!(repeated["admission"], report["admission"]);
                assert_eq!(delivery(repeated)["status"], "not_admitted");
                assert_eq!(&store.trigger_cursor(SENSOR).unwrap(), head);
                assert_eq!(
                    store.inspect_held_consumption(&successor.id).unwrap(),
                    Some(held.clone())
                );
                assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                (listener, history)
            });
            drop(db);
            drop(store);

            let [(later, later_receipt)] = capture_sequence(
                capture_engine.unwrap(),
                &workspace,
                &native,
                CaptureMode::Direct,
                [(4, LATER_EMPTY, 2, schema(&V2), None)],
            );
            let store = SqliteTaskStore::open_read_only(&native).unwrap();
            let cut = later.revision().unwrap();
            let checkpoint = store.checkpoint(source).unwrap();
            assert_eq!(checkpoint.revision, cut);
            assert_eq!(checkpoint.cursor, Some(later.next_cursor));
            if let Some((profile, report, head)) = sensor_report.as_ref() {
                assert_eq!(&json_reply(invoke("sensor-resolve", profile)), report);
                let mut changed_cut = profile.clone();
                changed_cut["source_cut"] = json!(cut);
                refused(
                    invoke("sensor-resolve", &changed_cut),
                    "MERGE_BINDING_REFUSED",
                );
                assert_eq!(&store.trigger_cursor(SENSOR).unwrap(), head);
                assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                let requests = store.discover_trigger_requests(0, 16).unwrap();
                assert_eq!(
                    requests
                        .iter()
                        .filter(|entry| entry.trigger == SENSOR)
                        .map(|entry| entry.request.key.as_str())
                        .collect::<Vec<_>>(),
                    [original.intent.operation(), successor.intent.operation()]
                );
            }
            let later_commit = &later_receipt.completion.commit;
            assert_eq!(
                store
                    .read_completed_empty_capture(
                        source,
                        InitialBoundary {
                            revision: cut,
                            commit: later_commit
                        },
                        &later.window
                    )
                    .unwrap(),
                Some(later_receipt.clone()),
            );
            assert_eq!(
                store
                    .read_completed_empty_capture(source, empty_pin, &empty.window)
                    .unwrap(),
                Some(empty_receipt.clone())
            );
            assert_eq!(
                store.inspect_held_consumption(&successor.id).unwrap(),
                Some(held.clone())
            );
            assert!(
                store
                    .read_catalog_invocation(&successor.id)
                    .unwrap()
                    .unwrap()
                    .accepted
                    .is_none()
            );
            assert!(
                store
                    .read_consumed_input_confirmation(&scope, &successor.intent.inputs()[0])
                    .unwrap()
                    .is_none()
            );
            let p1_receipt = store.lookup(&first_commit).unwrap().unwrap();
            let p3_receipt = store.lookup(&third_commit).unwrap().unwrap();
            let distinct_runs = [
                &p1_receipt.completion.fence.invocation.run,
                &empty_receipt.completion.fence.invocation.run,
                &p3_receipt.completion.fence.invocation.run,
                &later_receipt.completion.fence.invocation.run,
                &original.id.run,
                &successor.id.run,
            ];
            assert_eq!(
                std::collections::BTreeSet::from(distinct_runs).len(),
                distinct_runs.len()
            );
            let window_request = CaptureSelectionRequest { cut, ..backlog };
            let original_selection = store
                .plan_capture_inputs(&CaptureSelectionRequest {
                    exact_inputs: Some(original.intent.inputs()),
                    ..window_request
                })
                .unwrap();
            assert_eq!(original_selection.batches(), std::slice::from_ref(p1));
            let pending_selection = store.pending_capture_page(&window_request).unwrap();
            assert_eq!(
                pending_selection.selection.batches(),
                std::slice::from_ref(p3)
            );
            assert_eq!(pending_selection.selection.scope(), &scope);
            let independent = store
                .plan_pending_capture_inputs(&CaptureSelectionRequest {
                    consumer: "independent-merge-consumer",
                    ..window_request
                })
                .unwrap();
            assert_eq!(independent.batches(), pending.batches());
            assert_ne!(
                original_selection.digest(),
                original.intent.selection_digest()
            );
            let published_seal = if let Some(catalog) =
                std::env::var_os("RUSTFLOW_TEST_CROSS_RUN_CATALOG")
            {
                let configured_catalog = PathBuf::from(catalog);
                let managed = std::env::var_os("RUSTFLOW_TEST_MANAGED_CAPTURE_CATALOG").is_some();
                let catalog = if managed {
                    assert!(checked.is_some() && sensor);
                    let control = private.join("unregistered-catalog");
                    fs::DirBuilder::new().mode(0o700).create(&control).unwrap();
                    assign_role(&control, OPERATOR);
                    control
                } else {
                    configured_catalog.clone()
                };
                let selection = |digest: &str| {
                    json!({
                        "consumer": backlog.consumer, "target": backlog.target,
                        "target_incarnation": backlog.target_incarnation, "generation": backlog.generation,
                        "policy_digest": backlog.policy, "after": backlog.after, "limit": backlog.limit,
                        "readers": backlog.readers.iter().collect::<Vec<_>>(), "selection_digest": digest,
                    })
                };
                let consumer = |load: &Singleton, producer_commit: &str| {
                    json!({
                        "revision": load.id.revision, "task": load.id.task, "operation": load.intent.operation(),
                        "producer_commit": producer_commit, "recipe": load.exact.canonical_json(),
                    })
                };
                let mut pins = json!({
                    "format": "rustflow.catalog-cross-run-capture-window-delivery-pins/1",
                    "workspace": namespace, "incarnation": deployment.incarnation,
                    "run": original.id.run, "source": source, "source_revision_cut": cut,
                    "producer_commit": first_commit, "materialization": original.intent.inputs()[0],
                    "empty_commit": later_commit, "empty_window": later.window,
                    "original": selection(original_selection.digest()),
                    "pending": selection(pending_selection.selection.digest()),
                    "delivery": {
                        "producer_run": distinct_runs[0], "empty_run": distinct_runs[3],
                        "held_producer_run": distinct_runs[2], "held_run": successor.id.run,
                        "confirmation_commit": commit,
                        "confirmed": consumer(&original, &first_commit),
                        "held": consumer(&successor, &third_commit),
                        "held_attempt": held.hold.summary.attempt, "hold_generation": held.hold.summary.generation,
                    },
                });
                drop(store);
                let console = std::env::var_os("RUSTFLOW_TEST_CAPTURE_RECENCY_CONSOLE");
                let owner_console = || {
                    let mut command = command_as(
                        Path::new("/daily-venv/bin/python"),
                        &private,
                        Some(OPERATOR),
                    );
                    command.args(["-I", "-B"]).arg(console.as_ref().unwrap());
                    command
                };
                let profile = private.join("cross-run-pins.json");
                let export = |catalog: &Path, profile_pins: &Value| {
                    write_config(&profile, profile_pins);
                    assign_role(&profile, OPERATOR);
                    let mut command = if console.is_some() {
                        let mut command = owner_console();
                        command.args(["catalog", "export-capture"]);
                        command
                    } else {
                        let mut command =
                            command_as(capture_engine.unwrap(), &private, Some(OPERATOR));
                        command.arg("__catalog_export_capture");
                        command
                    };
                    command
                        .arg(&native)
                        .arg(catalog)
                        .args([original.id.run.as_str(), "--pins"])
                        .arg(&profile)
                        .output()
                        .unwrap()
                };
                let declaration_locator = |name: &str, event: &Value| {
                    let path = private.join(name);
                    fs::write(&path, serde_json::to_vec(event).unwrap()).unwrap();
                    assign_role(&path, OPERATOR);
                    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
                    json!(path)
                };
                let source_observation = |name: &str, bytes: &[u8], through| {
                    // The capture handoffs already resolved without their
                    // source files. The exporter verifies these copies.
                    let path = private.join(name);
                    fs::write(&path, bytes).unwrap();
                    assign_role(&path, OPERATOR);
                    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
                    json!({"snapshot":path,"snapshot_sha256":blob_digest(bytes),"through":through})
                };
                let expected_lineage = if sensor {
                    let event = declaration.as_ref().unwrap();
                    let pin = declaration_digest.as_ref().unwrap();
                    pins["source_observation"] =
                        source_observation("lineage-original.json", ORIGINAL, 1);
                    pins["target_observation_db"] = json!(dest);
                    pins["transform_declaration"] =
                        declaration_locator("original-job-event.json", event);
                    let db = Connection::open_with_flags(&dest, OpenFlags::SQLITE_OPEN_READ_ONLY)
                        .unwrap();
                    let (ddl, historical, live, target): (String, Vec<u8>, Vec<u8>, String) = db
                        .query_row(
                            "SELECT h.ddl, h.body, o.body, h.target
                             FROM initial_orders_observation h, orders o
                             WHERE h.operation = ?1 AND o.id = 1
                               AND h.ddl = (SELECT sql FROM sqlite_schema WHERE name = 'orders')",
                            [original.intent.operation()],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                        )
                        .unwrap();
                    assert_eq!(historical, first_body.as_bytes());
                    assert_eq!(live, third_body.as_bytes());
                    assert_ne!(historical, live);
                    assert_eq!(
                        db.query_row(
                            "SELECT operation, declaration FROM initial_orders_observation
                             WHERE (SELECT count(*) FROM initial_orders_observation) = 1",
                            [],
                            |r| { Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)) }
                        )
                        .unwrap(),
                        (original.intent.operation().to_string(), pin.clone())
                    );
                    let hash = |bytes: Vec<u8>| blob_digest(&bytes);
                    let schema = blob_digest(ddl.as_bytes());
                    let version = hash(
                        serde_json::to_vec(&(
                            "rustflow/orders-target-row/v1",
                            &schema,
                            1,
                            blob_digest(&historical),
                        ))
                        .unwrap(),
                    );
                    assert_eq!(
                        target,
                        hash(
                            serde_json::to_vec(&(
                                "rustflow/orders-owner-target/v1",
                                &dest,
                                pair["device"].as_u64().unwrap(),
                                pair["inode"].as_u64().unwrap(),
                                &original.manifest,
                            ))
                            .unwrap()
                        )
                    );
                    Some((
                        original.manifest.as_str(),
                        json!({
                            "version": version, "schema": schema,
                            "declared_transform": {"confidence": "reported", "event": event},
                            "observation": {
                                "identity": target, "receipt_digest": confirmation.receipt_digest(),
                                "changed_rows": confirmation.changed_rows(),
                                "declaration_digest": pin,
                            },
                        }),
                    ))
                } else {
                    None
                };
                let publication = json_reply(export(&catalog, &pins));
                assert!(publication["generation"].is_string(), "{publication}");
                let active = catalog.join("catalog-v1.json");
                let seal = fs::read(&active).unwrap();
                if let Some(checked) = &checked {
                    let writer = Connection::open(&native).unwrap();
                    let (commit, pin): (String, String) = writer
                        .query_row(
                            "SELECT check_commit, check_pin FROM ordered_capture_scope",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .unwrap();
                    let update = |commit: Option<&str>, pin: Option<&str>| {
                        assert_eq!(writer.execute(
                            "UPDATE ordered_capture_scope SET check_commit = ?1, check_pin = ?2",
                            params![commit, pin],
                        ).unwrap(), 1);
                    };
                    let crossed = blob_digest(b"another accepted check pin");
                    for (commit, pin) in [
                        (Some(commit.as_str()), Some(crossed.as_str())),
                        (None, None),
                    ] {
                        update(commit, pin);
                        refused(
                            export(&catalog, &pins),
                            "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                        );
                        assert_eq!(fs::read(&active).unwrap(), seal);
                    }
                    update(Some(&commit), Some(&pin));
                    // Keep the scope's original pin while making the accepted
                    // check receipt unavailable at the committed identity.
                    writer.pragma_update(None, "foreign_keys", false).unwrap();
                    let rename_receipt = |from: &str, to: &str| {
                        assert_eq!(
                            writer
                                .execute(
                                    "UPDATE accepted SET commit_id = ?2 WHERE commit_id = ?1",
                                    params![from, to],
                                )
                                .unwrap(),
                            1
                        );
                    };
                    rename_receipt(&commit, "wrong-evaluation-commit");
                    refused(
                        export(&catalog, &pins),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    assert_eq!(fs::read(&active).unwrap(), seal);
                    rename_receipt("wrong-evaluation-commit", &commit);
                    let detail = run_detail(&catalog, &seal);
                    let point = &detail["capture_window"]["bound_check"];
                    assert_eq!(point["scope_check_pin"], pin);
                    assert_eq!(point["scope_digest"], scope.digest());
                    checked.verify_catalog_check(point, input3);
                    assert_ne!(
                        point["subject"]["materialization_id"],
                        detail["consumption_evidence"]["materialization"]
                    );
                    assert!(
                        !detail
                            .to_string()
                            .contains("deliberately different from the accepted order")
                    );
                }
                let mut wrong = pins.clone();
                wrong["delivery"]["held_producer_run"] = json!(distinct_runs[1]);
                refused(
                    export(&catalog, &wrong),
                    "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                );
                if sensor {
                    let event = declaration.as_ref().unwrap();
                    let mut alternate_event = event.clone();
                    alternate_event
                        .pointer_mut("/outputs/0/facets/columnLineage/fields/body/inputFields")
                        .unwrap()
                        .as_array_mut()
                        .unwrap()
                        .pop()
                        .unwrap();
                    let mut wrong_job = pins.clone();
                    wrong_job["transform_declaration"] =
                        declaration_locator("other-job-event.json", &alternate_event);
                    refused(
                        export(&catalog, &wrong_job),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );

                    let mut without = pins.clone();
                    without
                        .as_object_mut()
                        .unwrap()
                        .remove("transform_declaration");
                    let unknown = private.join("catalog-without-declaration");
                    fs::create_dir(&unknown).unwrap();
                    assign_role(&unknown, OPERATOR);
                    json_reply(export(&unknown, &without));
                    let unknown_seal = fs::read(unknown.join("catalog-v1.json")).unwrap();
                    let (definition, target) = expected_lineage.as_ref().unwrap();
                    let mut unknown_target = target.clone();
                    unknown_target["declared_transform"] = Value::Null;
                    verify_cross_run_projection(
                        &unknown,
                        &unknown_seal,
                        &without,
                        &scope.digest(),
                        p1,
                        p3,
                        Some((definition, unknown_target)),
                    );
                    // The genuine later snapshot contains the original row
                    // too, but its whole sealed window is different.
                    let mut corrected = pins.clone();
                    corrected["source_observation"] =
                        source_observation("lineage-correction.json", CORRECTION, 3);
                    refused(
                        export(&catalog, &corrected),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    // The real later row has the same target schema. Keep
                    // the initial keys and receipt; replace just its bytes.
                    let alternate = private.join("alternate-orders.sqlite");
                    fs::copy(&dest, &alternate).unwrap();
                    assign_role(&alternate, OPERATOR);
                    fs::set_permissions(&alternate, fs::Permissions::from_mode(0o640)).unwrap();
                    // Establish that this locator is eligible before injecting
                    // the substitution; path or permission alone cannot refuse it.
                    flow_runtime::orders_target::verify(
                        &alternate,
                        OPERATOR,
                        &original.manifest,
                        &confirmation,
                    )
                    .unwrap();
                    let clone = Connection::open(&alternate).unwrap();
                    assert_eq!(
                        clone.execute(
                            "UPDATE initial_orders_observation SET body = (SELECT body FROM orders WHERE id = 1)",
                            [],
                        ).unwrap(),
                        1
                    );
                    drop(clone);
                    let mut substituted = pins.clone();
                    substituted["target_observation_db"] = json!(alternate);
                    refused(
                        export(&catalog, &substituted),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                    // Equal columns and projected rows cannot substitute
                    // for the exact snapshot bytes in the accepted window.
                    corrected["source_observation"] = source_observation(
                        "lineage-other-bytes.json",
                        &[ORIGINAL, b"\n"].concat(),
                        1,
                    );
                    refused(
                        export(&catalog, &corrected),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    assert_eq!(
                        fs::read_dir(catalog.join("generations")).unwrap().count(),
                        1
                    );
                }
                assert_eq!(fs::read(&active).unwrap(), seal);
                verify_cross_run_projection(
                    &catalog,
                    &seal,
                    &pins,
                    &scope.digest(),
                    p1,
                    p3,
                    expected_lineage,
                );
                if managed {
                    managed_capture_catalog::publish(
                        capture_engine.unwrap(),
                        &native,
                        &configured_catalog,
                        &pins,
                    );
                }
                if console.is_some() {
                    let materialization = &original.intent.inputs()[0];
                    let recency = json_reply(
                        owner_console()
                            .args(["capture", "freshness"])
                            .arg(&workspace)
                            .arg(source)
                            .args([
                                "--revision",
                                "1",
                                "--commit",
                                &first_commit,
                                "--materialization",
                                materialization,
                                "--at-ms",
                                "0",
                                "--max-age-ms",
                                "3600000",
                            ])
                            .output()
                            .unwrap(),
                    );
                    let accepted = recency["evidence"]["accepted_ms"].as_str().unwrap();
                    let deadline = accepted.parse::<i64>().unwrap() + 3_600_000;
                    let with_policy = |at_ms, max_age_ms| {
                        let mut selected = pins.clone();
                        selected["capture_recency"] =
                            json!({"at_ms":at_ms, "max_age_ms":max_age_ms});
                        selected
                    };
                    let alternate = private.join("recency-control");
                    fs::create_dir(&alternate).unwrap();
                    assign_role(&alternate, OPERATOR);
                    for (cut, status) in [(0, "unknown"), (deadline - 1, "fresh")] {
                        json_reply(export(&alternate, &with_policy(cut, 3_600_000)));
                        let root = fs::read(alternate.join("catalog-v1.json")).unwrap();
                        let point =
                            &run_detail(&alternate, &root)["capture_window"]["capture_recency"];
                        assert_eq!(point["status"], status);
                        assert_eq!(point["accepted_ms"], accepted);
                        assert_eq!(point["fresh_until_ms"], deadline.to_string());
                    }
                    let selected = with_policy(deadline, 3_600_000);
                    let mut crossed = selected.clone();
                    crossed["materialization"] = json!(successor.intent.inputs()[0]);
                    refused(
                        export(&catalog, &crossed),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    refused(
                        export(&catalog, &with_policy(deadline, i64::MAX)),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    let mut malformed = selected.clone();
                    malformed["capture_recency"]["at_ms"] = json!(1.5);
                    refused(
                        export(&catalog, &malformed),
                        "INVALID_CATALOG_CAPTURE_WINDOW_PINS",
                    );
                    assert_eq!(fs::read(&active).unwrap(), seal);

                    let writer = Connection::open(&native).unwrap();
                    let trigger = writer.query_row(
                        "SELECT sql FROM sqlite_schema WHERE name='capture_landing_clock_delete'",
                        [], |row| row.get::<_, String>(0),
                    ).unwrap();
                    writer
                        .execute_batch("DROP TRIGGER capture_landing_clock_delete")
                        .unwrap();
                    assert_eq!(
                        writer
                            .execute(
                                "DELETE FROM capture_landing_clock WHERE commit_id=?1",
                                [&first_commit]
                            )
                            .unwrap(),
                        1
                    );
                    writer.execute_batch(&trigger).unwrap();
                    refused(
                        export(&catalog, &selected),
                        "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
                    );
                    assert_eq!(fs::read(&active).unwrap(), seal);
                    writer
                        .execute(
                            "INSERT INTO capture_landing_clock VALUES (?1, ?2)",
                            params![first_commit, accepted.parse::<i64>().unwrap()],
                        )
                        .unwrap();
                    drop(writer);

                    json_reply(export(&catalog, &selected));
                    let current = fs::read(&active).unwrap();
                    let point =
                        &run_detail(&catalog, &current)["capture_window"]["capture_recency"];
                    assert_eq!(
                        *point,
                        json!({
                            "basis":"native_materialization_recency", "status":"stale",
                            "commit":first_commit, "materialization":materialization, "at_ms":deadline.to_string(),
                            "accepted_ms":accepted, "fresh_until_ms":deadline.to_string(), "max_age_ms":"3600000",
                        })
                    );
                    assert!(
                        run_detail(&catalog, &seal)["capture_window"]
                            .get("capture_recency")
                            .is_none()
                    );
                    Some((active, current))
                } else {
                    Some((active, seal))
                }
            } else {
                None
            };
            if let Some((listener, history)) = audit {
                // P4 finished after keep-held. Reopen passive history, then
                // require the original receipt role for its separate decision.
                listener.stopped_history(&history);
                let recovery = json!({
                    "binding":successor.binding, "native_db":native,
                    "attempt":held.hold.summary.attempt, "hold_generation":held.hold.summary.generation,
                    "actor":"orders-receipt-operator", "reason":"confirmed-original-correction",
                });
                refused(
                    invoke("reconcile", &recovery),
                    "MERGE_UNCONFIRMED_CHECK_HISTORY",
                );
                assert!(!socket.exists());
                listener.stopped_history(&history);
                reader_config(&successor);
                let server = ReceiptService::start(&merge, &root.0, &reader_path);
                let result = json_reply(invoke("reconcile", &recovery));
                assert_eq!(result["status"], "accepted");
                assert_eq!(json_reply(server.finish())["status"], "served");
                assert!(!socket.exists());
                let store = SqliteTaskStore::open_read_only(&native).unwrap();
                let recovered = store
                    .lookup_consumption_reconciliation(&successor.id)
                    .unwrap()
                    .unwrap();
                assert_eq!(recovered.authority, deployment);
                assert_eq!(recovered.original, held);
                assert_eq!(recovered.confirmation, confirmation3);
                assert_eq!(recovered.result.receipt.completion.commit, result["commit"]);
                assert_eq!(
                    recovered.result.receipt.completion.outcome,
                    confirmation3.outcome_digest()
                );
                let fence = &recovered.result.receipt.completion.fence;
                assert_eq!(&fence.deployment, &deployment);
                assert_eq!(&fence.invocation, &held.hold.summary.invocation);
                assert_eq!(&fence.attempt, &held.hold.summary.attempt);
                assert_eq!(fence.epoch, held.hold.summary.epoch);
                let resolved =
                    json_reply(invoke("sensor-resolve", &wake_profile(&next_dispatch, 1)));
                assert_eq!(resolved["receipt"], json!(recovered.result.receipt));
                assert!(resolved["hold"].is_null());
                assert_eq!(
                    resolved["admission"],
                    sensor_report.as_ref().unwrap().1["admission"]
                );
                assert_eq!(
                    store
                        .read_consumed_input_confirmation(&scope, &successor.intent.inputs()[0])
                        .unwrap(),
                    Some((recovered.result.receipt, confirmation3))
                );
                assert_eq!(
                    store
                        .read_consumed_input_confirmation(&scope, &original.intent.inputs()[0])
                        .unwrap(),
                    Some((receipt.clone(), confirmation))
                );
                listener.after_reconciliation(&history);
                assert_eq!(
                    json_reply(launch(&next_dispatch, 1))["delivery"]["status"],
                    "not_admitted"
                );
                assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                let (active, seal) = published_seal.unwrap();
                if let Some(restore) = restore {
                    let target = restore.prove(
                        (source, cut),
                        &[
                            &first_commit,
                            &empty_receipt.completion.commit,
                            &third_commit,
                            later_commit,
                            commit,
                            result["commit"].as_str().unwrap(),
                        ],
                        &[&original, &successor],
                        None,
                    );
                    refused(launch(&next_dispatch, 1), "MERGE_BINDING_REFUSED");
                    let mut old_profile = next_dispatch.clone();
                    old_profile["native_db"] = json!(target);
                    refused(launch(&old_profile, 1), "MERGE_BINDING_REFUSED");
                    assert_eq!(fs::read(&dest).unwrap(), target_bytes);
                }
                assert_eq!(fs::read(active).unwrap(), seal);
                eprintln!(
                    "ordered_hold_audit keep_held={} reconciliation={} unrelated_empty={later_commit}",
                    history["records"][0]["audit_generation"], result["commit"]
                );
            }
            eprintln!(
                "cross_run_hold sensor={sensor} cut={cut} p1_producer={} p2_empty_producer={} p3_producer={} p4_empty_producer={} confirmed_run={} held_run={} p1_capture={first_commit} p3_capture={third_commit} p4_capture={later_commit} confirmation_commit={commit} p1_materialization={} p3_materialization={} held_attempt={} hold_generation={} scope={} policy={policy}",
                distinct_runs[0],
                distinct_runs[1],
                distinct_runs[2],
                distinct_runs[3],
                original.id.run,
                successor.id.run,
                original.intent.inputs()[0],
                successor.intent.inputs()[0],
                held.hold.summary.attempt,
                held.hold.summary.generation,
                scope.digest(),
            );
            return;
        }
        reader_config(&successor);
        let server = ReceiptService::start(&merge, &root.0, &reader_path);
        let response = delivery(json_reply(launch(&next_dispatch, 1)));
        assert_eq!(response["status"], "accepted");
        assert_eq!(json_reply(server.finish())["status"], "served");
        assert!(!socket.exists());
        let commit3 = response["commit"].as_str().unwrap();
        let raw3: String = db
            .query_row(
                "SELECT confirmation FROM receipts WHERE operation = ?1",
                [successor.intent.operation()],
                |r| r.get(0),
            )
            .unwrap();
        let exact3 = ConsumptionConfirmation::parse_retained(&raw3, namespace).unwrap();
        assert!(successor.intent.matches_confirmation(&exact3));
        assert_eq!(exact3.applied(), successor.intent.inputs());
        assert_eq!(exact3.changed_rows(), 1);
        let native3 = store.lookup(commit3).unwrap().unwrap();
        assert_eq!(native3.completion.fence.invocation, successor.id);
        assert_eq!(native3.completion.fence.epoch, 1);
        assert_eq!(native3.completion.outcome, exact3.outcome_digest());
        assert!(store.materializations(commit3).unwrap().is_empty());
        assert_eq!(
            store
                .consumed_input(&scope, &original.intent.inputs()[0])
                .unwrap()
                .as_deref(),
            Some(commit.as_str())
        );
        assert_eq!(
            store
                .consumed_input(&scope, &successor.intent.inputs()[0])
                .unwrap()
                .as_deref(),
            Some(commit3)
        );
        assert!(
            store
                .plan_pending_capture_inputs(&backlog)
                .unwrap()
                .batches()
                .is_empty()
        );
        assert_eq!(store.checkpoint(source).unwrap(), source_checkpoint);
        let independent = store
            .plan_pending_capture_inputs(&CaptureSelectionRequest {
                consumer: "independent-merge-consumer",
                cut: source_checkpoint.revision,
                ..backlog
            })
            .unwrap();
        assert_eq!(independent.batches(), pending.batches());
        assert_eq!(
            store
                .lookup_consumption_reconciliation(&original.id)
                .unwrap(),
            audit
        );
        assert_eq!(
            store
                .read_completed_empty_capture(source, empty_pin, &empty.window)
                .unwrap(),
            Some(empty_receipt.clone())
        );
        let (anchor, preserved, applied, actual, count): (String, String, u32, Vec<u8>, u32) = db
            .query_row(
                "SELECT identity, confirmation, n, body, (SELECT count(*) FROM receipts)
             FROM merge_binding, receipts, apply_probe, orders
             WHERE singleton=1 AND operation=?1 AND id=1",
                [original.intent.operation()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(anchor, original.manifest);
        assert_eq!(preserved, raw);
        assert_eq!(applied, 2);
        assert_eq!(count, 2);
        assert_eq!(actual, third_body.as_bytes());
        let applied_in_order = db
            .prepare("SELECT operation, confirmation FROM receipts ORDER BY rowid")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            applied_in_order,
            [
                (original.intent.operation().to_owned(), raw),
                (successor.intent.operation().to_owned(), raw3)
            ]
        );
        assert_eq!(fs::read(&pair_path).unwrap(), unchanged_pair);
        let final_db = fs::read(&dest).unwrap();
        if sensor {
            let requests = store.discover_trigger_requests(0, 16).unwrap();
            let requests: Vec<_> = requests
                .iter()
                .filter(|row| row.trigger == SENSOR)
                .collect();
            assert_eq!(requests.len(), 2);
            assert_eq!(store.trigger_cursor(SENSOR).unwrap().revision, 2);
            for (index, (load, config)) in [(&original, &dispatch), (&successor, &next_dispatch)]
                .into_iter()
                .enumerate()
            {
                let resolved = json_reply(invoke(
                    "sensor-resolve",
                    &wake_profile(config, index as i64),
                ));
                let admission = &resolved["admission"];
                assert_eq!(admission["invocation"], json!(load.id));
                assert_eq!(admission["request"], requests[index].request.key);
                assert_eq!(admission["revision"], index + 1);
                let event = store
                    .lookup_trigger_evaluation(SENSOR, admission["evaluation"].as_str().unwrap())
                    .unwrap()
                    .unwrap();
                assert_eq!(event.requests, [requests[index].request.clone()]);
                let run = store
                    .lookup_trigger_run(SENSOR, &requests[index].request.key)
                    .unwrap()
                    .unwrap();
                assert_eq!(run.id, load.id.run);
                let replay = json_reply(launch(config, index as i64));
                assert_eq!(replay["admission"], *admission);
                assert_eq!(delivery(replay)["status"], "not_admitted");
            }
            assert!(
                store
                    .pending_trigger_requests(16)
                    .unwrap()
                    .iter()
                    .all(|row| row.trigger != SENSOR)
            );
            let mut writer = SqliteTaskStore::open(&native).unwrap();
            assert!(
                writer
                    .create_or_get_trigger_run(SENSOR, &requests[0].request)
                    .is_err()
            );
            let run = store
                .lookup_trigger_run(SENSOR, &requests[0].request.key)
                .unwrap()
                .unwrap();
            assert!(writer.acknowledge_trigger_request(&run).is_err());
            assert_eq!(fs::read(&dest).unwrap(), final_db);
            eprintln!(
                "ordered_capture_sensor cut=4 wakes=2 durable_requests=2 effects=2 lost_ack={lose_ack}"
            );
        }
        assert_eq!(
            json_reply(invoke("run", &dispatch))["status"],
            "not_admitted"
        );
        assert_eq!(
            json_reply(invoke("run", &next_dispatch))["status"],
            "not_admitted"
        );
        assert_eq!(fs::read(&dest).unwrap(), final_db);
        let replay = SqliteTaskStore::open_read_only(&native).unwrap();
        assert_eq!(replay.lookup(commit).unwrap().as_ref(), Some(&receipt));
        assert_eq!(replay.lookup(commit3).unwrap().as_ref(), Some(&native3));
        eprintln!(
            "sparse_owner_pair distinct_coordinates={} p1_blob={} p3_blob={} receipt_order=1,3 replay=exact",
            input1.coordinate != input3.coordinate,
            input1.artifact.blob_digest(),
            input3.artifact.blob_digest(),
        );
        if let Some(checked) = &checked {
            checked.verify_after_ordered_binding(&native);
            let (_, later) = sensor_cut.as_ref().unwrap();
            let target = ordered_restore::Restore {
                engine: capture_engine.unwrap(),
                native: &native,
                cas: &cas,
                deployment: &deployment,
            }
            .prove(
                (source, source_checkpoint.revision),
                &[
                    &first_commit,
                    &empty_receipt.completion.commit,
                    &third_commit,
                    &later.completion.commit,
                    commit,
                    commit3,
                ],
                &[&original, &successor],
                Some(checked),
            );
            checked.inspect(&target, true);
            assert_eq!(fs::read(&dest).unwrap(), final_db);
        }
        eprintln!(
            "sparse_owner_pair installed_capture={} lost_ack={lose_ack} cut=3 empty_revision=2 p1_capture={first_commit} p1={} p1_native_commit={commit} p1_changed={} p3_capture={third_commit} p3={} p3_native_commit={commit3} p3_changed=1 receipts=2 apply_calls=2",
            capture_engine.is_some(),
            original.intent.inputs()[0],
            confirmation.changed_rows(),
            successor.intent.inputs()[0],
        );
        return;
    }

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
        audit.as_ref()
    );
    assert_eq!(
        store
            .read_completed_empty_capture(source, empty_pin, &empty.window)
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

fn run_detail(catalog: &Path, seal: &[u8]) -> Value {
    let read = |reference: &Value| -> Value {
        let path = reference["path"].as_str().unwrap();
        serde_json::from_slice(&fs::read(catalog.join(path)).unwrap()).unwrap()
    };
    let root: Value = serde_json::from_slice(seal).unwrap();
    let [range] = root["indexes"]["run"].as_array().unwrap().as_slice() else {
        panic!("expected one selected run shard");
    };
    let index = read(&range["ref"]);
    let [row] = index["data"].as_array().unwrap().as_slice() else {
        panic!("expected one selected consumer run");
    };
    read(&row["detail"])["data"].take()
}

fn verify_cross_run_projection(
    catalog: &Path,
    seal: &[u8],
    pins: &Value,
    scope: &str,
    first: &flow_model::native_selection::SelectedCapture,
    held_input: &flow_model::native_selection::SelectedCapture,
    expected_lineage: Option<(&str, Value)>,
) {
    let detail = run_detail(catalog, seal);
    if let Some((definition, target)) = expected_lineage {
        let lineage = &detail["capture_lineage"];
        let landing_columns = [
            ["order", "string"],
            ["quantity", "integer"],
            ["seq", "integer"],
        ];
        assert_eq!(
            lineage["source"],
            json!({
                "revision":"1", "commit":first.batch.commit, "window":first.batch.capture.window,
                "snapshot_digest":blob_digest(ORIGINAL), "schema":schema(&V1),
                "columns":V1,
            })
        );
        assert_eq!(
            lineage["landing"],
            json!({
                "materialization":first.batch.materializations[0].id,
                "artifact_digest":blob_digest(ORIGINAL_ROWS.as_bytes()),
                "schema":blob_digest(&serde_json::to_vec(&("json-row-shape-v1", landing_columns)).unwrap()),
                "columns":landing_columns,
            })
        );
        assert_eq!(
            lineage["producer"]["invocation"]["run"],
            pins["delivery"]["producer_run"]
        );
        assert_eq!(
            lineage["producer"]["definition"],
            blob_digest(b"rustflow/scheduled-orders-batch-reader/v1")
        );
        assert_eq!(lineage["consumer"]["definition"], definition);
        assert_eq!(
            lineage["consumer"]["invocation"],
            detail["consumption_evidence"]["consumer_invocation"]
        );
        assert_eq!(lineage["target"], target);
    } else {
        assert!(detail.get("capture_lineage").is_none());
    }
    assert_eq!(detail["id"], pins["run"]);
    let point = &detail["consumption_evidence"];
    assert_eq!(point["source_revision_cut"], "3");
    assert_eq!(point["scope_digest"], scope);
    assert_eq!(point["producer_commit"], pins["producer_commit"]);
    assert_eq!(point["materialization"], pins["materialization"]);
    assert_eq!(
        point["retained_confirmation"]["commit"],
        pins["delivery"]["confirmation_commit"]
    );

    let window = &detail["capture_window"];
    assert_eq!(window["source_revision_cut"], "4");
    assert_eq!(window["completed_empty"]["commit"], pins["empty_commit"]);
    assert!(window["completed_empty"]["landing_materialization"].is_null());
    assert_eq!(window["original"]["batch"]["reader"], first.reader);
    assert_eq!(
        window["original"]["batch"]["materializations"],
        json!([pins["materialization"]])
    );
    assert_eq!(
        window["original"]["selection_digest"],
        pins["original"]["selection_digest"]
    );
    assert_eq!(window["pending"]["scope"]["digest"], scope);
    assert_eq!(
        window["pending"]["policy_digest"],
        pins["pending"]["policy_digest"]
    );
    assert_eq!(
        window["pending"]["selection_digest"],
        pins["pending"]["selection_digest"]
    );
    let [pending] = window["pending"]["batches"].as_array().unwrap().as_slice() else {
        panic!("expected only the held materialization to remain pending");
    };
    assert_eq!(pending["reader"], held_input.reader);
    assert_eq!(pending["commit"], held_input.batch.commit);
    assert_eq!(
        pending["materializations"],
        json!([held_input.batch.materializations[0].id])
    );
    let cross_run = &detail["cross_run_delivery"];
    for field in ["producer_run", "empty_run", "held_producer_run"] {
        assert_eq!(cross_run[field], pins["delivery"][field], "{field}");
    }
    assert_eq!(cross_run["held_producer_commit"], pending["commit"]);
    let held = &cross_run["held"];
    assert_eq!(held["invocation"]["run"], pins["delivery"]["held_run"]);
    assert_eq!(
        held["invocation"]["revision"],
        pins["delivery"]["held"]["revision"]
    );
    assert_eq!(held["invocation"]["task"], pins["delivery"]["held"]["task"]);
    assert!(held["accepted"].is_null());
    assert_eq!(
        held["recovery_hold"]["attempt"],
        pins["delivery"]["held_attempt"]
    );
    assert_eq!(
        held["recovery_hold"]["reservation_generation"],
        pins["delivery"]["hold_generation"]
            .as_i64()
            .unwrap()
            .to_string()
    );
}
