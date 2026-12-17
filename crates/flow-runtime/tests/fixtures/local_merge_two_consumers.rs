//! Two owner-provisioned targets with independent progress on the same accepted source.
use super::*;
use flow_model::native_task::Rejection;
use flow_store::native_task::{
    CommandError, OrderedCaptureBoundary, OrderedCaptureLoad, OrderedCaptureWake,
    OrderedSensorDecision,
};

struct Consumer<'a> {
    request: CaptureSelectionRequest<'a>,
    scope: ConsumptionScope,
    trigger: String,
    endpoint: PathBuf,
    dispatch: [Value; 2],
    target: PathBuf,
    intent: [ProtectedConsumptionIntent; 2],
}

// Damage only a test copy: retain the original admission and dispatch, but
// remove its confirmed result to exercise unapproved holds.
fn remove_confirmation(db: &Connection, receipt: &Receipt) {
    let commit = &receipt.completion.commit;
    let run = &receipt.completion.fence.invocation.run;
    for sql in [
        "DELETE FROM consumed_input WHERE commit_id = ?1",
        "DELETE FROM outcome_outbox WHERE commit_id = ?1",
        "DELETE FROM accepted WHERE commit_id = ?1",
    ] {
        assert_eq!(db.execute(sql, [commit]).unwrap(), 1);
    }
    for sql in [
        "UPDATE invocation SET state = 'cancel_held' WHERE run = ?1",
        "UPDATE attempt SET state = 'held' WHERE run = ?1",
        "UPDATE write_reservation SET released = 0 WHERE run = ?1",
    ] {
        assert_eq!(db.execute(sql, [run]).unwrap(), 1);
    }
}

impl Consumer<'_> {
    fn catalog_pass_pins(
        &self,
        member: usize,
        deployment: &Deployment,
        batch: &AcceptedCaptureBatch,
        evaluation_commit: &str,
        resolved: &Value,
    ) -> Value {
        let id = self.invocation(member);
        assert_eq!(resolved["admission"]["invocation"], json!(id));
        json!({
            "format": "rustflow.catalog-ordered-pass-pins/1",
            "workspace": deployment.namespace, "incarnation": deployment.incarnation,
            "run": id.run, "confirmation_commit": resolved["receipt"]["completion"]["commit"],
            "evaluation_commit": evaluation_commit, "sensor_evaluation": resolved["admission"]["evaluation"],
            "confirmed": {
                "revision": id.revision, "task": id.task,
                "operation": self.intent[member].operation(),
                "producer_commit": batch.commit, "recipe": self.dispatch[member]["exact_selection"],
            },
        })
    }

    fn invocation(&self, member: usize) -> InvocationId {
        let binding = &self.dispatch[member]["binding"];
        InvocationId {
            run: binding["run"].as_str().unwrap().into(),
            revision: binding["revision"].as_str().unwrap().into(),
            task: binding["task"].as_str().unwrap().into(),
        }
    }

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

fn native_wake(
    native: &Path,
    consumer: &Consumer<'_>,
    trigger: &str,
    member: usize,
    required_pass: Option<&OrderedCapturePass>,
) -> Result<Option<OrderedSensorDecision>, CommandError> {
    let mut store = SqliteTaskStore::open(native).unwrap();
    let namespace = &store.deployment().namespace;
    let mut id = consumer.invocation(member);
    id.run = ordered_sensor_run_id(
        namespace,
        trigger,
        &consumer.scope,
        &consumer.intent[member].inputs()[0],
    )
    .unwrap();
    let exact = ExactCaptureRequest::parse_retained(
        consumer.dispatch[member]["exact_selection"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let writes = WriteSet::new(
        StableKey::new(namespace).unwrap(),
        &[WriteScope::Resource(
            StableKey::new(consumer.request.target).unwrap(),
        )],
    )
    .unwrap();
    let order = &consumer.dispatch[member]["order"];
    let pin = |name: &str| InitialBoundary {
        revision: order[name]["revision"].as_i64().unwrap(),
        commit: order[name]["commit"].as_str().unwrap(),
    };
    let boundary = if member == 0 {
        OrderedCaptureBoundary::Initial
    } else {
        OrderedCaptureBoundary::After(flow_store::native_task::capture_order::CaptureOrderSuffix {
            prior: pin("prior"),
            first: pin("first"),
        })
    };
    store.wake_ordered_capture_sensor(
        &OrderedCaptureWake {
            trigger,
            expected_revision: member as i64,
            source_cut: if member == 0 { 3 } else { 4 },
            daily: None,
            required_pass,
        },
        OrderedCaptureLoad {
            id: &id,
            definition: &blob_digest(b"native refusal probe"),
            scope: &consumer.scope,
            exact: &exact,
            boundary,
            writes: &writes,
        },
    )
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
    let ordinary = std::env::var_os("RUSTFLOW_TEST_ORDINARY_CAPTURE").is_some();
    let mode = match (ordinary, console.as_deref()) {
        (true, Some(console)) => CaptureMode::Ordinary(console),
        (false, Some(console)) => CaptureMode::Backfill(console),
        (false, None) => CaptureMode::Direct,
        (true, None) => panic!("ordinary capture requires the installed console"),
    };
    let ([first, empty, third], commits, empty_receipt) =
        installed_captures(engine, &workspace, &native, mode);
    for day in 1..=3 {
        assert!(!private.join(format!("orders-{day}.json")).exists());
    }
    let readers = ["a", "b"].map(|role| {
        [
            (
                first.schema.clone(),
                blob_digest(format!("P1 reader {role}").as_bytes()),
            ),
            (
                third.schema.clone(),
                blob_digest(format!("P3 reader {role}").as_bytes()),
            ),
        ]
        .into()
    });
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
    let checked_route = std::env::var_os("RUSTFLOW_TEST_TWO_ORDERED_PASS_SENSORS").is_some();
    let correction = std::env::var("RUSTFLOW_TEST_ORDERED_CORRECTION").ok();
    let correction_passes = correction.as_deref() == Some("PASS");
    let correction_expected = correction_passes.then_some(CORRECTION_ROWS);
    let correction_pass = correction.as_ref().map(|_| {
        ordered_restore::CheckedLanding::pass_pin(
            &p3.materializations[0],
            ordered_restore::CheckedLanding::CORRECTION,
            correction_expected,
        )
    });
    let initial = InitialBoundary {
        revision: 1,
        commit: &p1.commit,
    };
    let checked = checked_route.then(|| {
        let absent = OrderedCapturePass {
            slot: CheckSlot {
                contract: format!("contract:{}", blob_digest(b"missing evaluator")),
                subject_commit: p1.commit.clone(),
                subject: p1.materializations[0].check_subject(),
            },
            evaluation_commit: ordered_restore::CheckedLanding::EVALUATION.into(),
        };
        assert!(absent.is_valid());
        let mut unbound = SqliteTaskStore::open(&native).unwrap();
        for (consumer, target) in [("merge-a", "warehouse-a"), ("merge-b", "warehouse-b")] {
            let scope =
                ConsumptionScope::new(namespace, consumer, target, "warehouse-v1", NonZeroU64::MIN)
                    .unwrap();
            assert!(
                unbound
                    .bind_ordered_capture_scope_with_pass(
                        &deployment,
                        &scope,
                        STREAM,
                        &policy,
                        initial,
                        &absent,
                    )
                    .is_err()
            );
        }
        drop(unbound);
        ordered_restore::CheckedLanding::accept(
            engine,
            &native,
            &cas,
            &p1.materializations[0],
            Some(ORIGINAL_ROWS),
        )
    });
    let required_pass = checked.as_ref().map(|_| {
        let evaluation = store
            .read_scheduled_capture_local_text_check()
            .unwrap()
            .unwrap();
        OrderedCapturePass {
            slot: evaluation.contract.check_slots()[0].clone(),
            evaluation_commit: ordered_restore::CheckedLanding::EVALUATION.into(),
        }
    });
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
        ("merge-a", "warehouse-a", "ordered-capture-sensor:orders-a", &readers[0]),
        ("merge-b", "warehouse-b", "ordered-capture-sensor:orders-b", &readers[1]),
    ].map(|(consumer, target, trigger, readers)| {
        let request = CaptureSelectionRequest {
            consumer, target, target_incarnation: "warehouse-v1", generation: NonZeroU64::MIN,
            policy: &policy, source: STREAM, cut: 3, after: 0, limit: 2,
            readers, exact_inputs: None,
        };
        let scope = ConsumptionScope::new(
            namespace, consumer, target, request.target_incarnation, request.generation,
        ).unwrap();
        let endpoint = root.0.join(consumer);
        fs::DirBuilder::new().mode(0o700).create(&endpoint).unwrap();
        assign_role(&endpoint, READER);
        fs::set_permissions(&endpoint, fs::Permissions::from_mode(0o2710)).unwrap();
        let socket = endpoint.join("original.sock");
        let mut cfg = json!({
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
        if let Some(pass) = &required_pass {
            cfg["required_pass"] = json!(pass);
        }
        if let Some(pass) = &correction_pass {
            cfg["required_correction_pass"] = json!(pass);
            let mut crossed = cfg.clone();
            crossed["required_correction_pass"] = cfg["required_pass"].clone();
            refused(invoke("provision-pair", &crossed, 0), "MERGE_BINDING_REFUSED");
        }
        let report = json_reply(invoke("provision-pair", &cfg, 0));
        assert_eq!(report["status"], "provisioned");
        assert_eq!(json_reply(invoke("resolve-pair", &cfg, 0)), report);
        if correction_pass.is_some() {
            let mut changed = cfg.clone();
            changed.as_object_mut().unwrap().remove("required_correction_pass");
            refused(invoke("resolve-pair", &changed, 0), "MERGE_BINDING_REFUSED");
        }
        if let Some(pass) = &required_pass {
            let mut changed = cfg.clone();
            changed.as_object_mut().unwrap().remove("required_pass");
            refused(invoke("resolve-pair", &changed, 0), "MERGE_BINDING_REFUSED");
            changed["required_pass"] = json!(OrderedCapturePass {
                evaluation_commit: "different-evaluation".into(),
                ..pass.clone()
            });
            refused(invoke("resolve-pair", &changed, 0), "MERGE_BINDING_REFUSED");
            if consumer == "merge-b" {
                let mut native_store = SqliteTaskStore::open(&native).unwrap();
                assert!(native_store
                    .bind_ordered_capture_scope(&deployment, &scope, STREAM, &policy, initial)
                    .is_err());
            }
        }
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
    if let Some(pass) = &required_pass {
        let third = ConsumptionScope::new(
            namespace,
            "merge-c",
            "warehouse-c",
            "warehouse-v1",
            NonZeroU64::MIN,
        )
        .unwrap();
        assert!(
            SqliteTaskStore::open(&native)
                .unwrap()
                .bind_ordered_capture_scope_with_pass(
                    &deployment,
                    &third,
                    STREAM,
                    &policy,
                    initial,
                    pass
                )
                .is_err()
        );
        checked
            .as_ref()
            .unwrap()
            .verify_after_ordered_binding(&native);
    }

    let wake = |config: &Value| invoke("sensor-wake", config, OPERATOR);
    let resolve = |config: &Value| json_reply(invoke("sensor-resolve", config, OPERATOR));
    let a_first = a.wake(0, 0, 3);
    let b_first = b.wake(0, 0, 3);
    let capture_checkpoint = store.checkpoint(STREAM).unwrap();
    for (consumer, observation, other) in [(&a, &a_first, &b_first), (&b, &b_first, &a_first)] {
        let original_bytes = fs::read(&consumer.target).unwrap();
        for key in ["target_manifest", "merge_db", "exact_selection", "binding"] {
            let mut crossed = observation.clone();
            crossed["dispatch"][key] = other["dispatch"][key].clone();
            refused(wake(&crossed), "MERGE_BINDING_REFUSED");
        }
        if let Some(pass) = &required_pass {
            let mut crossed = pass.clone();
            crossed.slot.subject_commit = p3.commit.clone();
            crossed.slot.subject = p3.materializations[0].check_subject();
            let wrong_check = OrderedCapturePass {
                evaluation_commit: "different-evaluation".into(),
                ..pass.clone()
            };
            let mut wrong_contract = pass.clone();
            wrong_contract.slot.contract = format!("contract:{}", blob_digest(b"wrong contract"));
            for supplied in [
                None,
                Some(&crossed),
                Some(&wrong_check),
                Some(&wrong_contract),
            ] {
                assert!(supplied.is_none_or(OrderedCapturePass::is_valid));
                assert!(matches!(
                    native_wake(&native, consumer, &consumer.trigger, 0, supplied),
                    Err(CommandError::Rejected(Rejection::Invalid))
                ));
            }
        }
        assert_eq!(resolve(observation)["status"], "unadmitted");
        assert_eq!(store.trigger_cursor(&consumer.trigger).unwrap().revision, 0);
        assert!(
            store
                .lookup_trigger_run(&consumer.trigger, consumer.intent[0].operation())
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .read_catalog_invocation(&consumer.invocation(0))
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .read_consumed_input_confirmation(&consumer.scope, input1)
                .unwrap()
                .is_none()
        );
        assert_eq!(fs::read(&consumer.target).unwrap(), original_bytes);
    }
    assert_eq!(store.checkpoint(STREAM).unwrap(), capture_checkpoint);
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
    let accept = |consumer: &Consumer<'_>, member: usize, observation: &Value| {
        let dispatch = &consumer.dispatch[member];
        let profile = consumer.endpoint.join("reader.json");
        write_config(
            &profile,
            &json!({
                "binding":dispatch["binding"], "merge_db":consumer.target,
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
            consumer.intent[member].operation()
        );
        assert!(retained["hold"].is_null());
        let receipt: Receipt = serde_json::from_value(retained["receipt"].clone()).unwrap();
        assert_eq!(receipt.completion.commit, reply["delivery"]["commit"]);
        receipt
    };
    let b_receipt1 = accept(&b, 0, &b_first);
    let b_initial = resolve(&b_first);
    let b_confirmation1 = b.destination(namespace, 1, ORIGINAL_ROWS).remove(0);
    assert_eq!(a.pending(&store, 3), captures);
    assert_eq!(b.pending(&store, 3), std::slice::from_ref(p3));
    assert_eq!(resolve(&a_first), a_admission);
    let [(later, later_empty_receipt)] = capture_sequence(
        engine,
        &workspace,
        &native,
        if ordinary { mode } else { CaptureMode::Direct },
        [(4, LATER_EMPTY, 2, schema(&V2), None)],
    );
    if let CaptureMode::Ordinary(console) = mode {
        let plan = private.join("ordinary-orders-refused.json");
        let snapshot = private.join("ordinary-orders-refused-input.json");
        let expected = store.checkpoint(STREAM).unwrap();
        write_config(
            &plan,
            &json!({
                "version": 1, "deployment": deployment, "expected_revision": expected.revision,
                "after": 4, "through": 5, "schema": schema(&V2), "coverage": "batch",
                "snapshot_sha256": blob_digest(b"owner-pinned expected snapshot"),
            }),
        );
        fs::write(&snapshot, b"substituted source bytes").unwrap();
        for path in [&plan, &snapshot] {
            assign_role(path, OPERATOR);
        }
        let invoke = |source| ordinary_capture_command(console, &workspace, &plan, source);
        refused(
            invoke(Some(&snapshot)),
            "invalid or mismatched orders snapshot",
        );
        assert_eq!(json_reply(invoke(None))["status"], "held");
        let held_state = ordered_restore::native_bytes(&native);
        refused(invoke(Some(&snapshot)), "completion not confirmed");
        assert!(ordered_restore::native_bytes(&native) == held_state);
        assert_eq!(store.checkpoint(STREAM).unwrap(), expected);
    }
    assert_eq!(a.pending(&store, 4), captures);
    assert_eq!(b.pending(&store, 4), std::slice::from_ref(p3));
    let b_receipt3 = if let Some(pass) = &required_pass {
        assert_eq!(json_reply(wake(&b.wake(1, 1, 4)))["status"], "waiting");
        assert_eq!(resolve(&b.wake(1, 1, 4))["status"], "unadmitted");
        assert!(matches!(
            native_wake(
                &native,
                &b,
                "ordered-capture-sensor:replacement-b",
                0,
                Some(pass)
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        None
    } else {
        Some(accept(&b, 1, &b.wake(1, 1, 4)))
    };
    let b_confirmations = if checked_route {
        b.destination(namespace, 1, ORIGINAL_ROWS)
    } else {
        b.destination(namespace, 2, CORRECTION_ROWS)
    };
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
    for consumer in [&a, &b] {
        fs::rename(&consumer.target, consumer.endpoint.join("offline-target")).unwrap();
    }
    let landing = &p1.materializations[0].artifact;
    let blob = cas.join(namespace).join(landing.local_blob_name().unwrap());
    let backup = workspace.join("independent-landing-backup");
    fs::rename(&blob, &backup).unwrap();
    let repair = ordered_restore::Restore {
        engine,
        native: &native,
        cas: &cas,
        deployment: &deployment,
    };
    let native_before = ordered_restore::native_bytes(&native);
    refused(
        repair.repair_landing(p1, &backup),
        "native task coordination or inspection failed",
    );
    assert!(!blob.exists());
    assert!(ordered_restore::native_bytes(&native) == native_before);
    fs::rename(&backup, blob).unwrap();
    fs::rename(&cas, root.0.join("offline-cas")).unwrap();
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
        assert_eq!(
            b.pending(&stopped, cut),
            if checked_route { &captures[1..] } else { &[] }
        );
    }
    assert_eq!(
        stopped.inspect_held_consumption(&a_id).unwrap().as_ref(),
        Some(&held)
    );
    assert_eq!(stopped.trigger_cursor(&a.trigger).unwrap().revision, 1);
    assert_eq!(
        stopped.trigger_cursor(&b.trigger).unwrap().revision,
        if checked_route { 1 } else { 2 }
    );
    assert!(
        stopped
            .lookup_trigger_run(&a.trigger, a.intent[1].operation())
            .unwrap()
            .is_none()
    );
    for (((input, receipt), confirmation), intent) in [input1, input3]
        .into_iter()
        .zip(std::iter::once(&b_receipt1).chain(b_receipt3.as_ref()))
        .zip(&b_confirmations)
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
            Some((receipt.clone(), confirmation.clone())),
        );
    }
    if checked_route {
        assert!(
            stopped
                .lookup_trigger_run(&b.trigger, b.intent[1].operation())
                .unwrap()
                .is_none()
        );
        assert!(
            stopped
                .read_consumed_input_confirmation(&b.scope, input3)
                .unwrap()
                .is_none()
        );
    }
    let catalog = std::env::var_os("RUSTFLOW_TEST_INDEPENDENT_DELIVERY_CATALOG").map(PathBuf::from);
    let held_passive = std::env::var_os("RUSTFLOW_TEST_TWO_ORDERED_HELD_PASSIVE").is_some();
    let mut catalog_db = native.clone();
    if held_passive {
        use flow_model::native_consumption::{
            ProtectedConsumptionReconciliation, ReconcileConsumption,
        };
        let destinations = [&a, &b].map(|consumer| consumer.endpoint.join("offline-target"));
        let destination_bytes = destinations.each_ref().map(|path| fs::read(path).unwrap());
        fs::rename(root.0.join("offline-cas"), &cas).unwrap();
        let target = workspace.join("independent-held-copy.sqlite");
        let copy = |authority: &str| {
            command_as(engine, &workspace, Some(OPERATOR))
                .args(["recovery-copy", "--db"])
                .arg(&native)
                .args(["--expect-incarnation", authority, "--target-db"])
                .arg(&target)
                .arg("--artifact-root")
                .arg(&cas)
                .output()
                .unwrap()
        };
        let recover = |op, db: &Path| {
            repair
                .pinned(op, db)
                .arg("--artifact-root")
                .arg(&cas)
                .output()
                .unwrap()
        };
        let refused_recovery = |out| refused(out, "local recovery could not be confirmed");
        refused_recovery(copy(&deployment.incarnation)); // Still active.
        let blob = cas.join(namespace).join(landing.local_blob_name().unwrap());
        refused(
            repair.repair_landing(p1, &blob),
            "native task coordination or inspection failed",
        );
        let inactive = json_reply(
            repair
                .pinned("recovery-deactivate", &native)
                .output()
                .unwrap(),
        );
        assert_eq!(inactive["active"], false);
        assert_eq!(inactive["incarnation"], deployment.incarnation);
        refused_recovery(copy("crossed-incarnation"));
        fs::rename(&blob, &backup).unwrap();
        refused_recovery(copy(&deployment.incarnation));
        assert!(!target.exists());

        let native_before = ordered_restore::native_bytes(&native);
        let sibling = cas
            .join(namespace)
            .join(p3.materializations[0].artifact.local_blob_name().unwrap());
        let sibling_before = (
            fs::metadata(&sibling).unwrap().ino(),
            fs::read(&sibling).unwrap(),
        );
        let head = || {
            catalog
                .as_ref()
                .and_then(|root| fs::read(root.join("catalog-v1.json")).ok())
        };
        let head_before = head();
        let mut crossed = p1.clone();
        crossed.commit = p3.commit.clone();
        refused(
            repair.repair_landing(&crossed, &backup),
            "native task coordination or inspection failed",
        );
        assign_role(&cas, READER);
        refused(
            repair.repair_landing(p1, &backup),
            "local artifacts require",
        );
        assign_role(&cas, OPERATOR);
        assert!(!blob.exists());
        let wrong_bytes = vec![b'x'; landing.byte_count() as usize];
        fs::write(&blob, &wrong_bytes).unwrap();
        assign_role(&blob, OPERATOR);
        fs::set_permissions(&blob, fs::Permissions::from_mode(0o400)).unwrap();
        let occupied = fs::metadata(&blob).unwrap().ino();
        refused(
            repair.repair_landing(p1, &backup),
            "local artifacts require",
        );
        assert_eq!(fs::read(&blob).unwrap(), wrong_bytes);
        assert_eq!(fs::metadata(&blob).unwrap().ino(), occupied);
        fs::rename(&blob, workspace.join("corrupt-backup")).unwrap();
        refused(
            repair.repair_landing(p1, &workspace.join("corrupt-backup")),
            "local artifacts require",
        );
        assert!(!blob.exists());
        let db_mode = fs::metadata(&native).unwrap().permissions();
        fs::set_permissions(&native, fs::Permissions::from_mode(0o400)).unwrap();
        let output = match &console {
            Some(console) => command_as(
                Path::new("/daily-venv/bin/python"),
                &private,
                Some(OPERATOR),
            )
            .args(["-I", "-B"])
            .arg(console)
            .args(["capture", "repair-landing"])
            .arg(&workspace)
            .args([
                STREAM,
                "--revision",
                "1",
                "--commit",
                &p1.commit,
                "--materialization",
                input1,
                "--file",
            ])
            .arg(&backup)
            .output()
            .unwrap(),
            None => repair.repair_landing(p1, &backup),
        };
        fs::set_permissions(&native, db_mode).unwrap();
        let repaired = json_reply(output);
        assert_eq!(
            repaired,
            json!({
                "version":1, "source":STREAM, "revision":1,
                "commit":p1.commit, "materialization":input1, "artifact":landing.to_value(),
            })
        );
        assert_eq!(fs::read(&blob).unwrap(), ORIGINAL_ROWS.as_bytes());
        assert_eq!(
            (
                fs::metadata(&sibling).unwrap().ino(),
                fs::read(&sibling).unwrap()
            ),
            sibling_before
        );
        assert_eq!(head(), head_before);
        assert!(ordered_restore::native_bytes(&native) == native_before);
        assert_eq!(json_reply(copy(&deployment.incarnation)), inactive);
        assert_eq!(json_reply(recover("recovery-validate", &target)), inactive);
        refused_recovery(recover("recovery-activate", &target));

        let retained_bytes = ordered_restore::native_bytes(&target);
        let mut copied = SqliteTaskStore::open(&target).unwrap();
        assert_eq!(copied.deployment(), &deployment);
        assert_eq!(
            copied.inspect_held_consumption(&a_id).unwrap().as_ref(),
            Some(&held)
        );
        assert!(
            copied
                .lookup_consumption_reconciliation(&a_id)
                .unwrap()
                .is_none()
        );
        assert_eq!(copied.checkpoint(STREAM).unwrap(), checkpoint);
        assert_eq!(
            copied.capture_batches(STREAM, 4, 0, 2).unwrap().batches,
            captures
        );
        for consumer in [&a, &b] {
            assert_eq!(
                copied.trigger_cursor(&consumer.trigger).unwrap(),
                stopped.trigger_cursor(&consumer.trigger).unwrap()
            );
            assert_eq!(consumer.pending(&copied, 4), consumer.pending(&stopped, 4));
            for input in [input1, input3] {
                assert_eq!(
                    copied
                        .read_consumed_input_confirmation(&consumer.scope, input)
                        .unwrap(),
                    stopped
                        .read_consumed_input_confirmation(&consumer.scope, input)
                        .unwrap()
                );
            }
        }
        let attempt_to_reconcile = ReconcileConsumption {
            authority: deployment.clone(),
            held: held.clone(),
            actor: StableKey::new("fixture-reconciler").unwrap(),
            reason: StableKey::new("original-a-receipt").unwrap(),
            commit: StableKey::new("must-not-accept-on-copy").unwrap(),
            confirmation: a_confirmation[0].clone(),
        };
        assert!(attempt_to_reconcile.is_valid());
        let fenced = |err| {
            matches!(
                err,
                flow_store::native_task::CommandError::Rejected(
                    flow_model::native_task::Rejection::Inactive
                )
            )
        };
        assert!(fenced(
            copied
                .reconcile_consumption(&attempt_to_reconcile, |_| {
                    panic!("inactive copy must not contact the destination")
                })
                .unwrap_err()
        ));
        assert!(fenced(copied.cancel(&a_id).unwrap_err()));
        assert!(fenced(copied.register_worker("copy-probe").unwrap_err()));
        assert!(fenced(
            copied
                .claim(
                    &a_id,
                    &b_receipt1.completion.fence.worker_incarnation,
                    60_000,
                )
                .unwrap_err()
        ));
        assert!(ordered_restore::native_bytes(&target) == retained_bytes);
        drop(copied);

        let refuse_damaged = |label: &str, mutate: &dyn Fn(&Connection)| {
            let damaged_workspace = workspace.join(label);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&damaged_workspace)
                .unwrap();
            assign_role(&damaged_workspace, OPERATOR);
            let damaged = damaged_workspace.join("native.sqlite");
            repair.alter_copy(&target, &damaged, mutate);
            refused_recovery(recover("recovery-validate", &damaged));
            let damaged_cas = damaged_workspace.join("cas");
            fs::rename(&cas, &damaged_cas).unwrap();
            let damaged_repair = ordered_restore::Restore {
                engine,
                native: &damaged,
                cas: &damaged_cas,
                deployment: &deployment,
            };
            refused(
                damaged_repair.repair_landing(p1, &backup),
                "native task coordination or inspection failed",
            );
            fs::rename(damaged_cas, &cas).unwrap();
        };
        let change = |label, sql: &str| {
            refuse_damaged(label, &|db| {
                assert_eq!(db.execute(sql, [&a_id.run]).unwrap(), 1);
            });
        };
        change(
            "not-dispatched",
            "UPDATE attempt SET dispatch_gate = 'reserved' WHERE run = ?1",
        );
        change(
            "missing-reservation",
            "DELETE FROM write_reservation WHERE run = ?1",
        );
        change(
            "crossed-cursor",
            "UPDATE trigger_evaluation SET cursor = CAST(json_set(
            CAST(cursor AS TEXT), '$.scope', (SELECT json_extract(CAST(cursor AS TEXT), '$.scope')
            FROM trigger_evaluation WHERE trigger_key = 'ordered-capture-sensor:orders-b'
            AND revision = 1)) AS BLOB) WHERE trigger_key =
            (SELECT trigger_key FROM trigger_logical_run WHERE run_id = ?1)",
        );
        change(
            "active-attempt",
            "UPDATE attempt SET state = 'dispatch' WHERE run = ?1",
        );
        refuse_damaged("multiple-held", &|db| {
            remove_confirmation(db, b_receipt3.as_ref().unwrap())
        });

        // An actual unrelated claim in a disposable active copy must prevent
        // deactivation rather than being implicitly converted into a hold.
        let live = workspace.join("unrelated-live.sqlite");
        repair.alter_copy(&target, &live, |db| {
            db.execute("UPDATE deployment SET active = 1", []).unwrap();
        });
        let mut writer = SqliteTaskStore::open(&live).unwrap();
        let extra = Invocation {
            id: InvocationId {
                run: "unrelated-live".into(),
                revision: "r1".into(),
                task: "other".into(),
            },
            definition: blob_digest(b"unrelated definition"),
            inputs: blob_digest(b"unrelated input"),
            output_contract: blob_digest(b"unrelated output"),
            loss_policy: LossPolicy::Hold,
        };
        writer.submit(&extra).unwrap();
        let worker = writer.register_worker("unrelated-worker").unwrap();
        let fence = writer
            .claim(&extra.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let live_before = ordered_restore::native_bytes(&live);
        refused_recovery(
            repair
                .pinned("recovery-deactivate", &live)
                .output()
                .unwrap(),
        );
        assert!(ordered_restore::native_bytes(&live) == live_before);
        writer.renew(&fence, 60_000).unwrap();
        assert_eq!(
            destinations.each_ref().map(|path| fs::read(path).unwrap()),
            destination_bytes
        );
        eprintln!(
            "two_ordered_held_passive: repaired a missing landing and preserved A's exact unresolved hold and B's independent confirmations; mutation fenced"
        );
        catalog_db = target;
    }
    if let Some(catalog) = catalog {
        let console = console
            .as_ref()
            .expect("requires the installed public console");
        let producer = stopped.lookup(&p1.commit).unwrap().unwrap();
        drop(stopped);
        if held_passive {
            // Move all original custody out of reach of the mapped publisher.
            // Its only native input is the verified inactive database copy.
            let offline = root.0.join("offline-originals");
            fs::DirBuilder::new().mode(0o700).create(&offline).unwrap();
            let view = private.join("held-copy-view");
            fs::DirBuilder::new().mode(0o700).create(&view).unwrap();
            assign_role(&view, OPERATOR);
            let copy_name = catalog_db.file_name().unwrap().to_str().unwrap();
            for suffix in ["", "-wal", "-shm", "-journal"] {
                let name = format!("{copy_name}{suffix}");
                let path = workspace.join(&name);
                if path.exists() {
                    fs::rename(path, view.join(name)).unwrap();
                }
            }
            catalog_db = view.join(copy_name);
            fs::rename(&workspace, offline.join("source-workspace")).unwrap();
            for consumer in [&a, &b] {
                fs::rename(
                    consumer.endpoint.join("offline-target"),
                    offline.join(consumer.request.target),
                )
                .unwrap();
            }
            for path in [
                &native,
                &cas,
                &a.target,
                &b.target,
                &private.join("orders-4.json"),
            ] {
                assert!(!path.exists(), "{path:?} is still available");
            }
            fs::set_permissions(&catalog_db, fs::Permissions::from_mode(0o400)).unwrap();
        }
        let b_id = &b_receipt1.completion.fence.invocation;
        let catalog_command = |operation: &str, db: &Path| {
            let mut command = command_as(
                Path::new("/daily-venv/bin/python"),
                &private,
                Some(OPERATOR),
            );
            command
                .args(["-I", "-B"])
                .arg(console)
                .args(["catalog", operation])
                .arg(db)
                .arg(&catalog)
                .arg(&b_id.run)
                .stdin(Stdio::null());
            command
        };
        let native_before = ordered_restore::native_bytes(&catalog_db);
        let active = catalog.join("catalog-v1.json");
        let predecessor = if held_passive {
            assert!(!active.exists());
            None
        } else {
            let old = json_reply(
                catalog_command("export-sqlite", &catalog_db)
                    .output()
                    .unwrap(),
            );
            let generation = old["generation"].as_str().unwrap().to_owned();
            Some((generation, fs::read(&active).unwrap()))
        };
        let selection = |consumer: &Consumer<'_>, id: &InvocationId| {
            json!({
                "revision": id.revision, "task": id.task, "operation": consumer.intent[0].operation(),
                "producer_commit": p1.commit, "recipe": consumer.dispatch[0]["exact_selection"],
            })
        };
        let pins = json!({
            "format": "rustflow.catalog-independent-delivery-pins/1",
            "workspace": namespace, "incarnation": deployment.incarnation, "run": b_id.run,
            "producer_run": producer.completion.fence.invocation.run, "held_run": a_id.run,
            "confirmed": selection(&b, b_id), "held": selection(&a, &a_id),
            "confirmation_commit": b_receipt1.completion.commit,
            "held_attempt": held.hold.summary.attempt, "hold_generation": held.hold.summary.generation,
        });
        let profile = private.join("independent-delivery.json");
        let export = |db: &Path, pins: &Value| {
            write_config(&profile, pins);
            assign_role(&profile, OPERATOR);
            catalog_command("export-capture", db)
                .arg("--pins")
                .arg(&profile)
                .output()
                .unwrap()
        };
        let mut missing = pins.clone();
        missing.as_object_mut().unwrap().remove("held");
        refused(
            export(&catalog_db, &missing),
            "INVALID_CATALOG_CAPTURE_WINDOW_PINS",
        );
        assert_eq!(
            fs::read(&active).ok().as_ref(),
            predecessor.as_ref().map(|(_, bytes)| bytes)
        );
        let published = json_reply(export(&catalog_db, &pins));
        let head = fs::read(&active).unwrap();
        if let Some((generation, bytes)) = predecessor {
            assert_ne!(published["generation"], generation);
            assert_eq!(
                fs::read(catalog.join(format!("generations/{generation}/root.json"))).unwrap(),
                bytes
            );
        }

        let read_json =
            |path: &Path| serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap();
        let index = read_json(
            &catalog.join(
                read_json(&active)["indexes"]["run"][0]["ref"]["path"]
                    .as_str()
                    .unwrap(),
            ),
        );
        let detail = read_json(&catalog.join(index["data"][0]["detail"]["path"].as_str().unwrap()));
        let point = &detail["data"]["independent_delivery"];
        assert_eq!(point["producer_run"], pins["producer_run"]);
        assert_eq!(point["source_schema"], first.schema);
        for (role, consumer, id) in [("held", &a, &a_id), ("confirmed", &b, b_id)] {
            let delivery = &point[role];
            let selected = &delivery["consumption"];
            assert_eq!(delivery["scope"]["target"], consumer.request.target);
            assert_eq!(delivery["scope"]["digest"], consumer.scope.digest());
            assert_eq!(delivery["reader"], consumer.request.readers[&first.schema]);
            assert_eq!(selected["source"], STREAM);
            assert_eq!(selected["source_revision_cut"], "3");
            assert_eq!(selected["producer_commit"], p1.commit);
            assert_eq!(selected["materialization"], *input1);
            assert_eq!(selected["consumer_invocation"], json!(id));
            assert_eq!(selected["operation"], consumer.intent[0].operation());
            assert_eq!(
                selected["input_selection_digest"],
                consumer.intent[0].selection_digest()
            );
        }
        assert!(point["held"]["consumption"]["retained_confirmation"].is_null());
        assert_eq!(
            point["confirmed"]["consumption"]["retained_confirmation"],
            json!({
                "commit": b_receipt1.completion.commit, "outcome_digest": b_receipt1.completion.outcome,
            })
        );
        assert!(point["hold"]["accepted"].is_null());
        assert_eq!(point["hold"]["invocation"], json!(a_id));
        assert_eq!(point["hold"]["recovery_hold"]["kind"], "scoped");
        assert_eq!(
            point["hold"]["recovery_hold"]["attempt"],
            held.hold.summary.attempt
        );
        assert_eq!(
            point["hold"]["recovery_hold"]["reservation_generation"],
            held.hold.summary.generation.to_string()
        );

        let crossed_reader = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            readers: b.request.readers,
            exact_inputs: Some(std::slice::from_ref(input1)),
            ..a.request
        })
        .unwrap();
        let crossed_scope = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            readers: a.request.readers,
            exact_inputs: Some(std::slice::from_ref(input1)),
            ..b.request
        })
        .unwrap();
        for crossed in [
            ("held", "recipe", pins["confirmed"]["recipe"].clone()),
            ("held", "recipe", json!(crossed_reader.canonical_json())),
            ("held", "recipe", json!(crossed_scope.canonical_json())),
            ("held", "operation", pins["confirmed"]["operation"].clone()),
            ("held", "producer_commit", json!(p3.commit)),
        ] {
            let mut wrong = pins.clone();
            wrong[crossed.0][crossed.1] = crossed.2;
            refused(
                export(&catalog_db, &wrong),
                "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
            );
        }
        for (key, value) in [
            ("held_attempt", json!("missing-attempt")),
            ("hold_generation", json!(held.hold.summary.generation + 1)),
            ("held_run", json!("missing-run")),
            (
                "confirmation_commit",
                json!(b_receipt3.as_ref().unwrap().completion.commit),
            ),
        ] {
            let mut wrong = pins.clone();
            wrong[key] = value;
            refused(
                export(&catalog_db, &wrong),
                "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
            );
        }
        if held_passive {
            let missing_hold = catalog_db.with_file_name("missing-published-hold.sqlite");
            repair.alter_copy(&catalog_db, &missing_hold, |db| {
                assert_eq!(
                    db.execute("DELETE FROM write_reservation WHERE run = ?1", [&a_id.run])
                        .unwrap(),
                    1
                );
            });
            refused(
                export(&missing_hold, &pins),
                "CATALOG_CAPTURE_WINDOW_UNAVAILABLE",
            );
            assert!(ordered_restore::native_bytes(&catalog_db) == native_before);
            eprintln!(
                "Independent delivery published from the validated inactive copy with original native custody offline"
            );
        }
        assert_eq!(fs::read(&active).unwrap(), head);
        eprintln!(
            "Independent delivery publication retained the original scoped hold and exact confirmation; crossed and missing pins preserved the serving head"
        );
    } else if !held_passive {
        drop(stopped);
        fs::rename(root.0.join("offline-cas"), &cas).unwrap();
        if checked_route {
            refused(
                repair
                    .pinned("recovery-deactivate", &native)
                    .output()
                    .unwrap(),
                "local recovery could not be confirmed",
            );
        }
        let [offline_a, offline_b] =
            [&a, &b].map(|consumer| consumer.endpoint.join("offline-target"));
        let mut destination_bytes = [&offline_a, &offline_b].map(|path| fs::read(path).unwrap());
        fs::rename(&offline_a, &a.target).unwrap();
        let reader = a.endpoint.join("reader.json");
        write_config(
            &reader,
            &json!({
                "binding": a.dispatch[0]["binding"], "merge_db": a.target,
                "target_manifest": a.dispatch[0]["target_manifest"],
            }),
        );
        assign_role(&reader, READER);
        let server = ReceiptService::start(&merge, &root.0, &reader);
        let result = json_reply(invoke(
            "reconcile",
            &json!({
                "binding": a.dispatch[0]["binding"], "native_db": native,
                "attempt": held.hold.summary.attempt, "hold_generation": held.hold.summary.generation,
                "actor": "independent-receipt-operator", "reason": "confirm-original-a",
            }),
            OPERATOR,
        ));
        assert_eq!(result["status"], "accepted");
        assert_eq!(json_reply(server.finish())["status"], "served");
        if checked_route {
            let correction = a.wake(1, 1, 4);
            assert_eq!(json_reply(wake(&correction))["status"], "waiting");
            assert_eq!(resolve(&correction)["status"], "unadmitted");
        }
        fs::rename(&a.target, &offline_a).unwrap();
        assert_eq!(
            [&offline_a, &offline_b].map(|path| fs::read(path).unwrap()),
            destination_bytes
        );

        let original = SqliteTaskStore::open_read_only(&native).unwrap();
        let audit = original
            .lookup_consumption_reconciliation(&a_id)
            .unwrap()
            .unwrap();
        assert_eq!(audit.original, held);
        assert_eq!(audit.confirmation, a_confirmation[0]);
        assert_eq!(audit.result.receipt.completion.commit, result["commit"]);
        assert_eq!(
            original
                .read_consumed_input_confirmation(&a.scope, input1)
                .unwrap(),
            Some((audit.result.receipt.clone(), a_confirmation[0].clone())),
        );
        assert_ne!(
            original.trigger_cursor(&a.trigger).unwrap(),
            original.trigger_cursor(&b.trigger).unwrap(),
        );
        assert_eq!(a.pending(&original, 4), std::slice::from_ref(p3));
        assert_eq!(
            b.pending(&original, 4),
            if checked_route { &captures[1..] } else { &[] }
        );
        assert!(original.inspect_held_consumption(&a_id).unwrap().is_none());

        let catalog =
            std::env::var_os("RUSTFLOW_TEST_ORDERED_CORRECTION_CATALOG").map(PathBuf::from);
        let mut catalog = catalog.as_deref().map(|directory| {
            let offline = cas.with_extension("catalog-offline");
            fs::rename(&cas, &offline).unwrap();
            assert!(!a.target.exists() && !b.target.exists());
            let a_retained =
                json!({"admission":a_admission["admission"], "receipt":audit.result.receipt});
            let pins = [(&a, a_retained), (&b, b_initial.clone())].map(|(consumer, retained)| {
                consumer.catalog_pass_pins(
                    0,
                    &deployment,
                    p1,
                    ordered_restore::CheckedLanding::EVALUATION,
                    &retained,
                )
            });
            let mut catalog =
                managed_capture_catalog::PassCatalog::new(engine, &native, directory, &pins[0]);
            let first = pins.map(|pins| catalog.archive(pins));
            let head = catalog.publish("ordered-pass-a-first", &first[0], 1);
            catalog.publish("ordered-pass-b-first", &first[1], 1);
            let evaluation = &correction_pass.as_ref().unwrap().evaluation_commit;
            assert!(
                original
                    .read_scheduled_capture_local_text_check_at(evaluation)
                    .unwrap()
                    .is_none()
            );
            catalog.refuse_evaluation("absent-correction-check", &first[0], evaluation);
            fs::rename(offline, &cas).unwrap();
            (catalog, first, head)
        });

        let correction_check = correction_pass.as_ref().map(|pass| {
            for (consumer, offline) in [(&a, &offline_a), (&b, &offline_b)] {
                fs::rename(offline, &consumer.target).unwrap();
                assert_eq!(
                    json_reply(wake(&consumer.wake(1, 1, 4)))["status"],
                    "waiting"
                );
                assert_eq!(resolve(&consumer.wake(1, 1, 4))["status"], "unadmitted");
            }
            let a_initial = resolve(&a_first);
            let scope_pins = || {
                let db =
                    Connection::open_with_flags(&native, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
                [&a, &b].map(|consumer| {
                    db.query_row(
                    "SELECT check_commit, check_pin FROM ordered_capture_scope WHERE scope = ?1",
                    [consumer.scope.digest()],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                ).unwrap()
                })
            };
            let original_pins = scope_pins();
            let check = ordered_restore::CheckedLanding::accept_at(
                engine,
                &native,
                &cas,
                &p3.materializations[0],
                &pass.evaluation_commit,
                correction_expected,
            );
            let exact = original
                .read_scheduled_capture_local_text_check_at(&pass.evaluation_commit)
                .unwrap()
                .unwrap();
            assert_eq!(
                exact.contract.check_slots(),
                std::slice::from_ref(&pass.slot)
            );
            let original_pass = required_pass.as_ref().unwrap();
            let crossed = OrderedCapturePass {
                evaluation_commit: original_pass.evaluation_commit.clone(),
                ..pass.clone()
            };
            let wrong_check = OrderedCapturePass {
                slot: original_pass.slot.clone(),
                ..pass.clone()
            };
            for consumer in [&a, &b] {
                for supplied in [
                    None,
                    Some(original_pass),
                    Some(&crossed),
                    Some(&wrong_check),
                ] {
                    assert!(matches!(
                        native_wake(&native, consumer, &consumer.trigger, 1, supplied),
                        Err(CommandError::Rejected(Rejection::Invalid))
                    ));
                }
                assert_eq!(
                    original.trigger_cursor(&consumer.trigger).unwrap().revision,
                    1
                );
                assert!(
                    original
                        .read_catalog_invocation(&consumer.invocation(1))
                        .unwrap()
                        .is_none()
                );
            }
            assert_eq!(a_initial["admission"], a_admission["admission"]);
            assert_eq!(a_initial["receipt"], json!(audit.result.receipt));
            assert_eq!(resolve(&a_first), a_initial);
            assert_eq!(resolve(&b_first), b_initial);

            let correction_resolved = if correction_passes {
                let a_correction = a.wake(1, 1, 4);
                let b_correction = b.wake(1, 1, 4);
                let b_corrected = accept(&b, 1, &b_correction);
                assert_eq!(a.pending(&original, 4), std::slice::from_ref(p3));
                assert!(b.pending(&original, 4).is_empty());
                assert_eq!(original.trigger_cursor(&a.trigger).unwrap().revision, 1);
                assert_eq!(original.trigger_cursor(&b.trigger).unwrap().revision, 2);
                assert_eq!(a.destination(namespace, 1, ORIGINAL_ROWS), a_confirmation);
                let a_corrected = accept(&a, 1, &a_correction);
                // The sidecar can register a worker before dispatch refuses a
                // settled request. Count admissions and effects, not workers.
                let native_counts = || {
                    let db =
                        Connection::open_with_flags(&native, OpenFlags::SQLITE_OPEN_READ_ONLY)
                            .unwrap();
                    db.query_row(
                        "SELECT json_array(
                            (SELECT count(*) FROM trigger_request_intent),
                            (SELECT count(*) FROM attempt),
                            (SELECT count(*) FROM write_reservation),
                            (SELECT count(*) FROM accepted),
                            (SELECT count(*) FROM consumed_input),
                            (SELECT count(*) FROM outcome_outbox)
                        )",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .unwrap()
                };
                let native_after_apply = native_counts();
                let destination_after_apply =
                    [&a, &b].map(|consumer| fs::read(&consumer.target).unwrap());
                let retained = [
                    (&a, &a_correction, a_corrected, &a_confirmation[0]),
                    (&b, &b_correction, b_corrected, &b_confirmation1),
                ]
                .map(|(consumer, observation, receipt, initial_confirmation)| {
                    let confirmations = consumer.destination(namespace, 2, CORRECTION_ROWS);
                    assert_eq!(&confirmations[0], initial_confirmation);
                    let accepted = resolve(observation);
                    assert_eq!(accepted["admission"]["request"], consumer.intent[1].operation());
                    assert_eq!(accepted["receipt"], json!(receipt));
                    assert!(accepted["hold"].is_null());

                    let replay = json_reply(wake(observation));
                    assert_eq!(replay["admission"], accepted["admission"]);
                    assert_eq!(replay["delivery"]["status"], "not_admitted");
                    assert_eq!(resolve(observation), accepted);
                    assert_eq!(consumer.destination(namespace, 2, CORRECTION_ROWS), confirmations);
                    assert_eq!(
                        original
                            .read_consumed_input_confirmation(&consumer.scope, input3)
                            .unwrap(),
                        Some((receipt, confirmations[1].clone()))
                    );
                    assert!(consumer.pending(&original, 4).is_empty());
                    assert_eq!(original.trigger_cursor(&consumer.trigger).unwrap().revision, 2);
                    accepted
                });
                assert_eq!(native_counts(), native_after_apply);
                assert_eq!(
                    [&a, &b].map(|consumer| fs::read(&consumer.target).unwrap()),
                    destination_after_apply
                );
                eprintln!("Exact correction wake replay preserved both admissions and receipts without repeat");
                Some(retained)
            } else {
                for consumer in [&a, &b] {
                    assert_eq!(
                        json_reply(wake(&consumer.wake(1, 1, 4)))["status"],
                        "waiting"
                    );
                    assert_eq!(resolve(&consumer.wake(1, 1, 4))["status"], "unadmitted");
                    assert_eq!(consumer.pending(&original, 4), std::slice::from_ref(p3));
                    assert_eq!(
                        original.trigger_cursor(&consumer.trigger).unwrap().revision,
                        1
                    );
                    assert!(
                        original
                            .read_catalog_invocation(&consumer.invocation(1))
                            .unwrap()
                            .is_none()
                    );
                }
                assert_eq!(
                    [&a, &b].map(|consumer| fs::read(&consumer.target).unwrap()),
                    destination_bytes
                );
                None
            };
            let destinations = [&a, &b].map(|consumer| fs::read(&consumer.target).unwrap());
            for (observation, retained) in [(&a_first, &a_initial), (&b_first, &b_initial)] {
                let replay = json_reply(wake(observation));
                assert_eq!(replay["admission"], retained["admission"]);
                assert_eq!(replay["delivery"]["status"], "not_admitted");
            }
            assert_eq!(
                [&a, &b].map(|consumer| fs::read(&consumer.target).unwrap()),
                destinations
            );
            assert_eq!(scope_pins(), original_pins);
            let history = ordered_restore::native_bytes(&native);
            checked
                .as_ref()
                .unwrap()
                .verify_after_ordered_binding(&native);
            check.verify_after_ordered_binding(&native);
            assert_eq!(resolve(&a_first), a_initial);
            assert_eq!(resolve(&b_first), b_initial);
            assert!(ordered_restore::native_bytes(&native) == history);
            assert_eq!(original.checkpoint(STREAM).unwrap(), checkpoint);
            for (consumer, offline) in [(&a, &offline_a), (&b, &offline_b)] {
                fs::rename(&consumer.target, offline).unwrap();
            }
            destination_bytes = [&offline_a, &offline_b].map(|path| fs::read(path).unwrap());
            if let Some((catalog, first, head)) = &mut catalog {
                let offline = cas.with_extension("catalog-offline");
                fs::rename(&cas, &offline).unwrap();
                if let Some(resolved) = correction_resolved {
                    let later =
                        [(&a, &resolved[0]), (&b, &resolved[1])].map(|(consumer, retained)| {
                            catalog.archive(consumer.catalog_pass_pins(
                                1,
                                &deployment,
                                p3,
                                &pass.evaluation_commit,
                                retained,
                            ))
                        });
                    catalog.publish("ordered-pass-a-correction", &later[0], 2);
                    catalog.publish("ordered-pass-b-correction", &later[1], 2);
                    catalog.refuse_crossed("first-with-correction", &first[0], &later[0]);
                    catalog.refuse_crossed("correction-with-first", &later[0], &first[0]);
                    catalog.refuse_crossed("correction-with-other-scope", &later[0], &later[1]);
                } else {
                    assert!(matches!(
                        exact.state,
                        flow_store::native_task::PreviewTextCheckState::Accepted {
                            verdict: flow_model::check::Verdict::Fail,
                            ..
                        }
                    ));
                    catalog.refuse_evaluation(
                        "failed-correction-check",
                        &first[0],
                        &pass.evaluation_commit,
                    );
                }
                assert_eq!(
                    catalog.publish("ordered-pass-first-rechecked", &first[0], 1),
                    *head
                );
                fs::rename(offline, &cas).unwrap();
            }
            check
        });
        if catalog.is_some() {
            eprintln!(
                "Stopped ordered correction {verdict}: exact native and archive pins preserved",
                verdict = correction.as_deref().unwrap()
            );
            return;
        }

        let inactive = json_reply(
            repair
                .pinned("recovery-deactivate", &native)
                .output()
                .unwrap(),
        );
        assert_eq!(inactive["active"], false);
        let target = workspace.join("independent-inactive.sqlite");
        let copy = || {
            repair
                .pinned("recovery-copy", &native)
                .arg("--target-db")
                .arg(&target)
                .arg("--artifact-root")
                .arg(&cas)
                .output()
                .unwrap()
        };
        let recover = |op, db: &Path| {
            repair
                .pinned(op, db)
                .arg("--artifact-root")
                .arg(&cas)
                .output()
                .unwrap()
        };
        let correction = &p3.materializations[0].artifact;
        let blob = cas
            .join(namespace)
            .join(correction.local_blob_name().unwrap());
        fs::rename(&blob, &backup).unwrap();
        refused(copy(), "local recovery could not be confirmed");
        assert!(!target.exists());
        let native_before = ordered_restore::native_bytes(&native);
        let repaired = json_reply(repair.repair_landing(p3, &backup));
        assert_eq!(repaired["artifact"], correction.to_value());
        assert_eq!(fs::read(&blob).unwrap(), CORRECTION_ROWS.as_bytes());
        assert!(ordered_restore::native_bytes(&native) == native_before);
        assert_eq!(json_reply(copy()), inactive);
        assert_eq!(json_reply(recover("recovery-validate", &target)), inactive);
        refused(
            recover("recovery-activate", &target),
            "local recovery could not be confirmed",
        );

        let restored = SqliteTaskStore::open_read_only(&target).unwrap();
        if let Some(check) = &correction_check {
            check.inspect(&target, true);
            let report = restored
                .materializations(ordered_restore::CheckedLanding::CORRECTION)
                .unwrap()
                .remove(0);
            let report_blob = cas
                .join(namespace)
                .join(report.artifact.local_blob_name().unwrap());
            fs::rename(&report_blob, &backup).unwrap();
            refused(
                recover("recovery-validate", &target),
                "local recovery could not be confirmed",
            );
            fs::rename(&backup, &report_blob).unwrap();
            assert_eq!(json_reply(recover("recovery-validate", &target)), inactive);
            if correction_passes {
                let crossed = workspace.join("crossed-correction-pass.sqlite");
                repair.alter_copy(&target, &crossed, |db| {
                    assert_eq!(db.execute(
                        "UPDATE invocation SET gated_recipe = json_set(gated_recipe, '$[1].pass',
                            (SELECT json_extract(gated_recipe, '$[1].pass') FROM invocation WHERE run = ?1))
                         WHERE run = ?2",
                        [&b.invocation(0).run, &b.invocation(1).run],
                    ).unwrap(), 1);
                });
                refused(
                    recover("recovery-validate", &crossed),
                    "local recovery could not be confirmed",
                );
            }
        }
        if let Some(checked) = &checked {
            checked.inspect(&target, true);
            let damaged = workspace.join("missing-pass-policy.sqlite");
            repair.alter_copy(&target, &damaged, |db| {
                assert_eq!(db.execute(
                    "UPDATE ordered_capture_scope SET check_commit = NULL, check_pin = NULL WHERE scope = ?1",
                    [b.scope.digest()],
                ).unwrap(), 1);
            });
            refused(
                recover("recovery-validate", &damaged),
                "local recovery could not be confirmed",
            );
        }
        assert_eq!(restored.checkpoint(STREAM).unwrap(), checkpoint);
        assert_eq!(
            restored.capture_batches(STREAM, 4, 0, 2).unwrap().batches,
            captures
        );
        for consumer in [&a, &b] {
            assert_eq!(
                restored.trigger_cursor(&consumer.trigger).unwrap(),
                original.trigger_cursor(&consumer.trigger).unwrap()
            );
            assert_eq!(
                consumer.pending(&restored, 4),
                consumer.pending(&original, 4)
            );
            for input in [input1, input3] {
                assert_eq!(
                    restored
                        .read_consumed_input_confirmation(&consumer.scope, input)
                        .unwrap(),
                    original
                        .read_consumed_input_confirmation(&consumer.scope, input)
                        .unwrap()
                );
            }
        }
        assert_eq!(
            restored.lookup_consumption_reconciliation(&a_id).unwrap(),
            Some(audit)
        );
        assert!(restored.inspect_held_consumption(&a_id).unwrap().is_none());
        assert_eq!(
            restored
                .lookup_trigger_run(&a.trigger, a.intent[1].operation())
                .unwrap()
                .is_some(),
            correction_passes,
        );
        drop(restored);

        for (name, sql) in [
            ("crossed-scope", "UPDATE trigger_evaluation SET cursor = CAST(json_set(
               CAST(cursor AS TEXT), '$.scope', (SELECT json_extract(CAST(cursor AS TEXT), '$.scope')
                 FROM trigger_evaluation WHERE trigger_key = 'ordered-capture-sensor:orders-b'
                 AND revision = 1)) AS BLOB) WHERE trigger_key = ?1"),
            ("wrong-ordinal", "UPDATE trigger_evaluation_request SET ordinal = 1 WHERE trigger_key = ?1"),
            ("missing-request", "DELETE FROM trigger_evaluation_request WHERE trigger_key = ?1"),
            ("mixed-scope-recipe", "UPDATE invocation SET gated_recipe = (
               SELECT i.gated_recipe FROM invocation i JOIN trigger_logical_run r ON r.run_id = i.run
               JOIN trigger_evaluation_request q USING (trigger_key, request_key)
               JOIN trigger_evaluation e USING (trigger_key, evaluation_id)
               WHERE r.trigger_key = 'ordered-capture-sensor:orders-b' AND e.revision = 1)
               WHERE run = (SELECT run_id FROM trigger_logical_run WHERE trigger_key = ?1)"),
        ] {
            let damaged = workspace.join(format!("{name}.sqlite"));
            repair.alter_copy(&target, &damaged, |db| {
                // Only copies of genuine receipts are changed, for refusal controls.
                assert!(db.execute(sql, [&a.trigger]).unwrap() >= 1);
            });
            refused(recover("recovery-validate", &damaged), "local recovery could not be confirmed");
        }
        let nonterminal = workspace.join("nonterminal-held.sqlite");
        repair.alter_copy(&target, &nonterminal, |db| {
            remove_confirmation(db, &b_receipt1)
        });
        refused(
            recover("recovery-validate", &nonterminal),
            "local recovery could not be confirmed",
        );
        assert_eq!(
            [&offline_a, &offline_b].map(|path| fs::read(path).unwrap()),
            destination_bytes
        );
        if !checked_route {
            eprintln!(
                "two_ordered_passive: A retained its reconciled first receipt and pending correction; B retained both confirmations"
            );
        }
    }
    let source_route = match mode {
        CaptureMode::Ordinary(_) => "ordinary task",
        CaptureMode::Backfill(_) => "public backfill",
        CaptureMode::Direct => "direct daily",
    };
    if let Some(verdict) = correction {
        eprintln!(
            "two_ordered_correction ({source_route}, cut=4): exact correction {verdict} and both original admissions survived inactive copy"
        );
    } else if checked_route {
        eprintln!(
            "two_ordered_pass_sensors ({source_route}, cut=4): B confirmed while A was held; after reconciliation, both original confirmations and the shared PASS survived passive copy; the correction remains pending in both scopes"
        );
    } else {
        eprintln!(
            "two_ordered_consumers ({source_route}, cut=4): A retained one applied hold and both pending inputs; B confirmed both exact inputs; source-free reads matched original receipts"
        );
    }
}
