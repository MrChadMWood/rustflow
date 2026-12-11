//! Two owner-provisioned targets with independent progress on one scheduled source.
use super::*;

struct Consumer<'a> {
    request: CaptureSelectionRequest<'a>,
    scope: ConsumptionScope,
    trigger: String,
    endpoint: PathBuf,
    dispatch: [Value; 2],
    target: PathBuf,
    intent: [ProtectedConsumptionIntent; 2],
}

impl Consumer<'_> {
    fn wake(&self, member: usize, revision: i64, cut: i64) -> Value {
        json!({
            "dispatch": self.dispatch[member], "expected_revision": revision, "source_cut": cut,
        })
    }

    fn pending(&self, store: &SqliteTaskStore, cut: i64) -> Vec<AcceptedCaptureBatch> {
        let selected = store
            .plan_pending_capture_inputs(&CaptureSelectionRequest {
                cut,
                ..self.request
            })
            .unwrap();
        assert_eq!(selected.scope(), &self.scope);
        selected.batches().iter().map(|b| b.batch.clone()).collect()
    }

    fn destination(
        &self,
        namespace: &str,
        expected: usize,
        body: &str,
    ) -> Vec<ConsumptionConfirmation> {
        let db =
            Connection::open_with_flags(&self.target, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let (applied, rows): (i64, i64) = db
            .query_row(
                "SELECT n, (SELECT count(*) FROM receipts) FROM apply_probe",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((applied, rows), (expected as i64, expected as i64));
        assert_eq!(
            db.query_row("SELECT body FROM orders WHERE id = 1", [], |row| row
                .get::<_, Vec<u8>>(0))
                .unwrap(),
            body.as_bytes()
        );
        self.intent[..expected]
            .iter()
            .map(|intent| {
                let raw: String = db
                    .query_row(
                        "SELECT confirmation FROM receipts WHERE operation = ?1",
                        [intent.operation()],
                        |row| row.get(0),
                    )
                    .unwrap();
                let confirmation =
                    ConsumptionConfirmation::parse_retained(&raw, namespace).unwrap();
                assert!(intent.matches_confirmation(&confirmation));
                assert_eq!(confirmation.applied(), intent.inputs());
                assert_eq!(confirmation.changed_rows(), 1);
                confirmation
            })
            .collect()
    }
}

pub(crate) fn check(engine: &Path) {
    let merge = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE").unwrap());
    let root =
        Scratch(std::env::temp_dir().join(format!("rf-two-consumers-{}", std::process::id())));
    let private = root.0.join("private");
    fs::create_dir(&root.0).unwrap();
    fs::set_permissions(&root.0, fs::Permissions::from_mode(0o755)).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&private).unwrap();
    assign_role(&private, OPERATOR);
    let workspace = private.join("capture");
    let native = workspace.join("native.sqlite");
    let cas = workspace.join("cas");
    let console = std::env::var_os("RUSTFLOW_TEST_CAPTURE_BACKFILL_CONSOLE").map(PathBuf::from);
    let mode = console
        .as_deref()
        .map_or(CaptureMode::Direct, CaptureMode::Backfill);
    let ([first, empty, third], commits, empty_receipt) =
        installed_captures(engine, &workspace, &native, mode);
    for day in 1..=3 {
        assert!(!private.join(format!("orders-{day}.json")).exists());
    }
    let readers = [
        (first.schema.clone(), blob_digest(b"P1 reader")),
        (third.schema.clone(), blob_digest(b"P3 reader")),
    ]
    .into();
    let policy = blob_digest(b"strict previous nonempty orders capture");
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let deployment = store.deployment().clone();
    let namespace = &deployment.namespace;
    let captures = store.capture_batches(STREAM, 3, 0, 2).unwrap().batches;
    let [p1, p3] = captures.as_slice() else {
        panic!("expected both nonempty batches")
    };
    for ((batch, capture), rows) in [p1, p3]
        .into_iter()
        .zip([&first, &third])
        .zip([ORIGINAL_ROWS, CORRECTION_ROWS])
    {
        assert_eq!(&batch.capture, capture);
        let [member] = batch.materializations.as_slice() else {
            panic!("expected exactly one landing per nonempty batch");
        };
        assert_eq!(member.artifact.blob_digest(), blob_digest(rows.as_bytes()));
        assert_eq!(member.artifact.byte_count(), rows.len() as u64);
    }
    let [input1, input3] = [p1, p3].map(|batch| &batch.materializations[0].id);
    assert_ne!(input1, input3);
    assert_eq!([&p1.commit, &p3.commit], commits.each_ref());
    assert_eq!(
        [p1.capture.revision(), p3.capture.revision()],
        [Some(1), Some(3)]
    );
    let operations = [p1, p3].map(|batch| {
        json!({
            "invocation": {"run":"", "revision":"cut-3", "task":"merge"},
            "revision":batch.capture.revision().unwrap(),
            "commit":batch.commit, "materialization":batch.materializations[0].id,
        })
    });

    let invoke = |action: &str, config: &Value, role: u32| {
        let path = if role == 0 {
            root.0.join("owner.json")
        } else {
            private.join("operator.json")
        };
        write_config(&path, config);
        assign_role(&path, role);
        command_as(&merge, &root.0, Some(role))
            .arg(action)
            .arg(path)
            .output()
            .unwrap()
    };
    let [a, b] = [
        ("merge-a", "warehouse-a", "ordered-capture-sensor:orders-a"),
        ("merge-b", "warehouse-b", "ordered-capture-sensor:orders-b"),
    ].map(|(consumer, target, trigger)| {
        let request = CaptureSelectionRequest {
            consumer, target, target_incarnation: "warehouse-v1", generation: NonZeroU64::MIN,
            policy: &policy, source: STREAM, cut: 3, after: 0, limit: 2,
            readers: &readers, exact_inputs: None,
        };
        let scope = ConsumptionScope::new(
            namespace, consumer, target, request.target_incarnation, request.generation,
        ).unwrap();
        let endpoint = root.0.join(consumer);
        fs::DirBuilder::new().mode(0o700).create(&endpoint).unwrap();
        assign_role(&endpoint, READER);
        fs::set_permissions(&endpoint, fs::Permissions::from_mode(0o2710)).unwrap();
        let socket = endpoint.join("original.sock");
        let cfg = json!({
            "version":1, "authority_dir":root.0, "native_db":native, "artifact_root":cas,
            "namespace":namespace, "incarnation":deployment.incarnation, "group":GROUP,
            "roles":{"operator_uid":OPERATOR, "receipt_uid":READER, "receipt_socket":socket},
            "resource":target, "sensor_trigger":trigger, "operations":operations,
            "selection":{
                "consumer":consumer, "target":target, "target_incarnation":request.target_incarnation,
                "generation":request.generation, "policy":policy, "source":STREAM,
                "cut":request.cut, "limit":request.limit, "readers":readers,
            },
        });
        let report = json_reply(invoke("provision-pair", &cfg, 0));
        assert_eq!(report["status"], "provisioned");
        assert_eq!(json_reply(invoke("resolve-pair", &cfg, 0)), report);
        let dispatch: [Value; 2] = serde_json::from_value(report["dispatch"].clone()).unwrap();
        let target = PathBuf::from(dispatch[0]["merge_db"].as_str().unwrap());
        install_apply_probe(&Connection::open(&target).unwrap());
        let intent = dispatch.each_ref().map(|config| ProtectedConsumptionIntent::parse_retained(
            config["binding"]["intent"].as_str().unwrap(), namespace,
        ).unwrap());
        for (intent, input) in intent.iter().zip([input1, input3]) {
            assert_eq!(intent.scope(), &scope);
            assert_eq!(intent.inputs(), std::slice::from_ref(input));
            assert_eq!(intent.operation(), scope.application_digest(input).unwrap());
        }
        assert_eq!(json_reply(invoke("bind-order", &dispatch[0], OPERATOR))["status"], "bound");
        Consumer { request, scope, trigger: trigger.into(), endpoint, dispatch, target, intent }
    });
    assert_ne!(a.scope, b.scope);
    assert_ne!(
        fs::metadata(&a.target).unwrap().ino(),
        fs::metadata(&b.target).unwrap().ino()
    );
    assert_ne!(a.intent[0].operation(), b.intent[0].operation());
    for consumer in [&a, &b] {
        assert_eq!(consumer.pending(&store, 2), std::slice::from_ref(p1));
        assert_eq!(consumer.pending(&store, 3), captures);
    }

    let wake = |config: &Value| invoke("sensor-wake", config, OPERATOR);
    let resolve = |config: &Value| json_reply(invoke("sensor-resolve", config, OPERATOR));
    let a_first = a.wake(0, 0, 3);
    let b_first = b.wake(0, 0, 3);
    for key in ["target_manifest", "merge_db", "exact_selection", "binding"] {
        let mut crossed = b_first.clone();
        crossed["dispatch"][key] = a_first["dispatch"][key].clone();
        refused(wake(&crossed), "MERGE_BINDING_REFUSED");
    }
    refused(
        invoke("submit", &b.dispatch[0], OPERATOR),
        "MERGE_BINDING_REFUSED",
    );
    assert_eq!(store.trigger_cursor(&b.trigger).unwrap().revision, 0);

    // A commits its real target transaction with no receipt listener. It has
    // no native confirmation, even though the target contains the exact receipt.
    refused(wake(&a_first), "MERGE_UNCONFIRMED_CHECK_HISTORY");
    let a_confirmation = a.destination(namespace, 1, ORIGINAL_ROWS);
    let unresolved = resolve(&a_first);
    assert!(unresolved["receipt"].is_null());
    let a_id: InvocationId =
        serde_json::from_value(unresolved["admission"]["invocation"].clone()).unwrap();
    assert_eq!(
        SqliteTaskStore::open(&native)
            .unwrap()
            .cancel(&a_id)
            .unwrap(),
        Cancellation::HeldForRecovery
    );
    let a_admission = resolve(&a_first);
    assert_eq!(a_admission["admission"], unresolved["admission"]);
    assert!(a_admission["receipt"].is_null());
    let held = store.inspect_held_consumption(&a_id).unwrap().unwrap();
    assert_eq!(a_admission["hold"]["attempt"], held.hold.summary.attempt);
    assert_eq!(held.intent, a.intent[0]);
    let accept_b = |member: usize, observation: &Value| {
        let dispatch = &b.dispatch[member];
        let profile = b.endpoint.join("reader.json");
        write_config(
            &profile,
            &json!({
                "binding":dispatch["binding"], "merge_db":b.target,
                "target_manifest":dispatch["target_manifest"],
            }),
        );
        assign_role(&profile, READER);
        let server = ReceiptService::start(&merge, &root.0, &profile);
        let reply = json_reply(wake(observation));
        assert_eq!(reply["delivery"]["status"], "accepted");
        assert_eq!(json_reply(server.finish())["status"], "served");
        let retained = resolve(observation);
        assert_eq!(retained["admission"], reply["admission"]);
        assert_eq!(
            retained["admission"]["request"],
            b.intent[member].operation()
        );
        assert!(retained["hold"].is_null());
        let receipt: Receipt = serde_json::from_value(retained["receipt"].clone()).unwrap();
        assert_eq!(receipt.completion.commit, reply["delivery"]["commit"]);
        receipt
    };
    let b_receipt1 = accept_b(0, &b_first);
    let b_confirmation1 = b.destination(namespace, 1, ORIGINAL_ROWS).remove(0);
    assert_eq!(a.pending(&store, 3), captures);
    assert_eq!(b.pending(&store, 3), std::slice::from_ref(p3));
    assert_eq!(resolve(&a_first), a_admission);
    let [(later, later_empty_receipt)] = scheduled_captures(
        engine,
        &workspace,
        &native,
        CaptureMode::Direct,
        [(4, LATER_EMPTY, 2, schema(&V2), None)],
    );
    assert_eq!(a.pending(&store, 4), captures);
    assert_eq!(b.pending(&store, 4), std::slice::from_ref(p3));
    let b_receipt3 = accept_b(1, &b.wake(1, 1, 4));
    let b_confirmations = b.destination(namespace, 2, CORRECTION_ROWS);
    assert_eq!(b_confirmations[0], b_confirmation1);
    assert_eq!(json_reply(wake(&a.wake(1, 1, 4)))["status"], "waiting");
    refused(
        invoke("run", &a.dispatch[1], OPERATOR),
        "MERGE_BINDING_REFUSED",
    );
    assert_eq!(
        json_reply(wake(&a_first))["delivery"]["status"],
        "not_admitted"
    );
    assert_eq!(resolve(&a_first), a_admission);
    assert_eq!(a.destination(namespace, 1, ORIGINAL_ROWS), a_confirmation);
    drop(store);

    // Scheduled capture already removed all source snapshots. Leave only the
    // native database available to the reopened retained-progress reads.
    fs::rename(&cas, root.0.join("offline-cas")).unwrap();
    for consumer in [&a, &b] {
        fs::rename(&consumer.target, consumer.endpoint.join("offline-target")).unwrap();
    }
    let stopped = SqliteTaskStore::open_read_only(&native).unwrap();
    let checkpoint = stopped.checkpoint(STREAM).unwrap();
    assert_eq!(checkpoint.revision, 4);
    assert_eq!(
        checkpoint.cursor.as_deref(),
        Some(later.next_cursor.as_str())
    );
    assert_eq!(
        stopped.capture_batches(STREAM, 4, 0, 2).unwrap().batches,
        captures
    );
    for (capture, receipt) in [(&empty, &empty_receipt), (&later, &later_empty_receipt)] {
        let boundary = InitialBoundary {
            revision: capture.revision().unwrap(),
            commit: &receipt.completion.commit,
        };
        assert_eq!(
            stopped
                .read_completed_empty_capture(STREAM, boundary, &capture.window)
                .unwrap()
                .as_ref(),
            Some(receipt),
        );
    }
    for cut in [3, 4] {
        assert_eq!(a.pending(&stopped, cut), captures);
        assert!(b.pending(&stopped, cut).is_empty());
    }
    assert_eq!(stopped.inspect_held_consumption(&a_id).unwrap(), Some(held));
    assert_eq!(stopped.trigger_cursor(&a.trigger).unwrap().revision, 1);
    assert_eq!(stopped.trigger_cursor(&b.trigger).unwrap().revision, 2);
    assert!(
        stopped
            .lookup_trigger_run(&a.trigger, a.intent[1].operation())
            .unwrap()
            .is_none()
    );
    for (((input, receipt), confirmation), intent) in [input1, input3]
        .into_iter()
        .zip([b_receipt1, b_receipt3])
        .zip(b_confirmations)
        .zip(&b.intent)
    {
        let run = stopped
            .lookup_trigger_run(&b.trigger, intent.operation())
            .unwrap()
            .unwrap();
        assert_eq!(run.id, receipt.completion.fence.invocation.run);
        assert!(
            stopped
                .read_consumed_input_confirmation(&a.scope, input)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            stopped
                .read_consumed_input_confirmation(&b.scope, input)
                .unwrap(),
            Some((receipt, confirmation)),
        );
    }
    let source_route = if console.is_some() {
        "public backfill"
    } else {
        "direct daily"
    };
    eprintln!(
        "two_ordered_consumers ({source_route}, cut=4): A retained one applied hold and both pending inputs; B confirmed both exact inputs; source-free reads matched original receipts"
    );
}
