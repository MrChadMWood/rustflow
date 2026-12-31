//! Private fixture: a native capture selection is the input to an exact quality gate.
use super::*;
use flow_core::{capture_order::InitialBoundary, check};
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    check::{CONTRACT_KIND, CheckContract, Predicate, Verdict},
    identity::{canonical, content_id},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{PredecessorEvidence, Receipt},
    result_bundle::{CheckSlot, CheckedOutputContract, NativeMaterialization, ProposedCheck},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::native_task::{CatalogExactCheckSelection, CatalogVersionCheckEvidence};
use std::{collections::BTreeMap, num::NonZeroU64};

// A new source change republishes the same order and quantity under schema v2.
const LATE: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":3,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":2}]}"#;
const LANDED: &[u8] = br#"{"order":"A-17","quantity":2}"#;
const RUN: &str = "sample-orders-quality";
const LIMITS: Limits = Limits {
    bytes: LIMIT as usize,
    depth: 16,
    nodes: 256,
    integer_digits: 32,
};

fn deadline() -> Instant {
    unbounded_deadline()
}

fn invocation(
    task: &str,
    definition: String,
    inputs: String,
    output_contract: String,
) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: "v1".into(),
            task: task.into(),
        },
        definition,
        inputs,
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn output(asset: &str, binding: &[u8]) -> (EmptyOutputSlot, MaterializedOutputContract) {
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(asset.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(binding)),
        asset: asset.into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    (slot, contract)
}

fn bundle(
    slot: EmptyOutputSlot,
    artifact: ArtifactRef,
    checks: Vec<ProposedCheck>,
) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
            checks,
        },
    )
    .unwrap()
}

struct Journey<'a> {
    store: SqliteTaskStore,
    artifacts: &'a LocalArtifacts,
    worker: String,
    source: &'a Path,
}

impl Journey<'_> {
    fn capture(&mut self, task: &str, snapshot: &[u8], after: u64, through: u64) -> Receipt {
        fs::write(self.source, snapshot).unwrap();
        let plan = PollPlan {
            head: self.store.checkpoint(STREAM).unwrap(),
            snapshot_pin: &blob_digest(snapshot),
            after,
            through,
            schema: if after == 0 { schema(&V1) } else { schema(&V2) },
        };
        let (slot, outputs) = output("sample-landing", b"sample-business-fields-v1");
        let mut poll = invocation(
            task,
            blob_digest(STOCK_ORDINARY_ORDERS_POLL),
            plan.capture().outcome_digest().unwrap(),
            outputs.digest(),
        );
        let commit = format!("{task}-commit");
        if task == "empty-poll" {
            poll.output_contract = EmptyCapture::contract_for(STREAM, plan.head.revision).unwrap();
            self.store.submit(&poll).unwrap();
        } else {
            self.store
                .submit_capture_batch(&poll, &outputs, STREAM, plan.head.revision)
                .unwrap();
        }
        let admitted = self
            .store
            .claim(&poll.id, &self.worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admitted.invocation, poll);
        let observation = plan.read_for(&admitted, self.source).unwrap();
        let capture = &observation.observed.capture;
        let receipt = if task == "empty-poll" {
            assert!(observation.observed.rows.is_none());
            self.store.complete_empty_capture(
                &Completion {
                    fence: admitted.fence.clone(),
                    commit,
                    status: OutcomeStatus::Succeeded,
                    outcome: capture.outcome_digest().unwrap(),
                },
                capture,
            )
        } else {
            // Trusted fixture projection: source sequence/currency are not
            // landing business fields. The reader still saw distinct changes.
            let rows: Vec<Value> =
                serde_json::from_str(observation.observed.rows.as_deref().unwrap()).unwrap();
            let [row] = rows.as_slice() else {
                panic!("one observed order expected")
            };
            assert_eq!(row["seq"], through);
            let bytes = serde_json::to_vec(&json!({
                "order": row["order"].as_str().unwrap(),
                "quantity": row["quantity"].as_u64().unwrap()
            }))
            .unwrap();
            assert_eq!(bytes, LANDED);
            let artifact = self
                .artifacts
                .install(bytes.as_slice(), LIMIT, deadline())
                .unwrap();
            let bundle = bundle(slot, artifact, vec![]);
            self.store.complete_local_capture_batch(
                &observation.completion(&commit, &bundle),
                &bundle,
                capture,
                self.artifacts,
                LIMIT,
                deadline(),
            )
        }
        .unwrap();
        assert_eq!(receipt.completion.fence, admitted.fence);
        assert_eq!(
            self.store.checkpoint(STREAM).unwrap(),
            Checkpoint {
                revision: plan.head.revision + 1,
                cursor: Some(cursor(through)),
            }
        );
        receipt
    }

    fn evaluate(
        &mut self,
        task: &str,
        selected: &CaptureSelection,
        contract: &CheckContract,
    ) -> (Receipt, ProposedCheck) {
        let materialization = materialization(selected);
        let required = required_slot(selected, contract);
        let (slot, outputs) = output("sample-check-report", b"sample-quantity-check-report-v1");
        let pin = CheckedOutputContract::new(outputs, vec![required.clone()]).unwrap();
        let implementation = check::implementation_id(LIMITS).unwrap();
        let evaluator = invocation(
            task,
            blob_digest(implementation.as_bytes()),
            selected.digest().into(),
            pin.digest(),
        );
        self.store.submit_checked_outputs(&evaluator, &pin).unwrap();
        let admission = self
            .store
            .claim(&evaluator.id, &self.worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admission.invocation, evaluator);

        // The trusted evaluator reads the exact selected artifact, not the
        // source, a latest pointer, or a supplied verdict. Lower the entire
        // one-order quantity to the native deterministic predicate's input.
        let bytes = self
            .artifacts
            .read_verified(&materialization.artifact, LIMIT, deadline())
            .unwrap();
        let row: Value = serde_json::from_slice(&bytes).unwrap();
        let value = json!({"tag":"int","decimal":row["quantity"].as_u64().unwrap().to_string()});
        let payload = json!({
            "codec":"json", "codec_version":"1", "schema_id":null, "blob_digest":null,
            "byte_count":canonical(&value, LIMITS).unwrap().len().to_string(), "value":value
        });
        let quantity = json!({
            "schema_version":1, "record_type":"result",
            "record_id":content_id("result", &payload, LIMITS).unwrap(), "payload":payload
        });
        let verdict = check::evaluate(
            contract,
            &BTreeMap::from([("quantity".into(), quantity)]),
            LIMITS,
        )
        .unwrap();
        let evidence = ProposedCheck {
            contract: required.contract,
            subject: required.subject,
            verdict,
        };
        let report = serde_json::to_vec(&json!({
            "implementation":implementation, "selection":selected.digest(),
            "subject_commit":required.subject_commit, "contract":evidence.contract,
            "subject":evidence.subject, "verdict":evidence.verdict
        }))
        .unwrap();
        let artifact = self
            .artifacts
            .install(report.as_slice(), LIMIT, deadline())
            .unwrap();
        let bundle = bundle(slot, artifact, vec![evidence.clone()]);
        let completion = Completion {
            fence: admission.fence,
            commit: format!("{task}-commit"),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        let receipt = self
            .store
            .complete_local_materializations(
                &completion,
                &bundle,
                self.artifacts,
                LIMIT,
                deadline(),
            )
            .unwrap();
        assert_eq!(receipt.completion, completion);
        (receipt, evidence)
    }
}

fn select(store: &SqliteTaskStore, receipt: &Receipt, cut: i64) -> CaptureSelection {
    let found = store.materializations(&receipt.completion.commit).unwrap();
    let [materialization] = found.as_slice() else {
        panic!("one accepted landing expected")
    };
    let readers = BTreeMap::from([
        (schema(&V1), blob_digest(b"sample-v1-business-reader")),
        (schema(&V2), blob_digest(b"sample-v2-business-reader")),
    ]);
    let selection = store
        .plan_capture_inputs(&CaptureSelectionRequest {
            consumer: "apply-sample-orders",
            target: "warehouse",
            target_incarnation: "v1",
            generation: NonZeroU64::MIN,
            policy: &blob_digest(b"sample-quality-policy"),
            source: STREAM,
            cut,
            after: 0,
            limit: 3,
            readers: &readers,
            exact_inputs: Some(std::slice::from_ref(&materialization.id)),
        })
        .unwrap();
    let [selected] = selection.batches() else {
        panic!("one exact selection expected")
    };
    assert_eq!(selected.batch.capture.revision(), Some(cut));
    assert_eq!(selected.batch.commit, receipt.completion.commit);
    assert_eq!(selected.batch.materializations, found);
    assert_eq!(selected.reader, readers[&selected.batch.capture.schema]);
    selection
}

fn materialization(selection: &CaptureSelection) -> &NativeMaterialization {
    &selection.batches()[0].batch.materializations[0]
}

fn required_slot(selection: &CaptureSelection, contract: &CheckContract) -> CheckSlot {
    let m = materialization(selection);
    CheckSlot {
        contract: content_id("contract", &serde_json::to_value(contract).unwrap(), LIMITS).unwrap(),
        subject_commit: m.commit.clone(),
        subject: m.check_subject(),
    }
}

fn metadata(
    reader: &SqliteTaskStore,
    slot: &CheckSlot,
    eval: &str,
) -> Option<CatalogVersionCheckEvidence> {
    reader
        .read_catalog_export_with_exact_check(
            RUN,
            &[],
            &[],
            &[],
            &CatalogExactCheckSelection {
                subject_commit: slot.subject_commit.clone(),
                materialization_id: slot.subject.materialization_id.clone(),
                evaluation_commit: eval.into(),
            },
        )
        .unwrap()
        .2
}

fn admit(
    store: &mut SqliteTaskStore,
    worker: &str,
    load: &Invocation,
    slot: &CheckSlot,
    checked: &Receipt,
) {
    let eval = &checked.completion;
    assert!(
        store
            .submit_after_exact_check(load, slot, &eval.commit)
            .unwrap()
    );
    let admitted = store.claim(&load.id, worker, 60_000).unwrap().unwrap();
    let mut expected = b"rustflow/native-exact-check-prerequisite/v1\0".to_vec();
    expected.extend(serde_json::to_vec(&(&load.inputs, slot, &eval.commit)).unwrap());
    assert_eq!(
        admitted.invocation,
        Invocation {
            inputs: blob_digest(&expected),
            ..load.clone()
        }
    );
    assert_eq!(
        admitted.predecessors,
        [PredecessorEvidence {
            task: eval.fence.invocation.task.clone(),
            commit: eval.commit.clone(),
            outcome: eval.outcome.clone(),
        }]
    );
    // Stop at the native claim. There is no loader body or destination here.
}

#[test]
fn exact_sample_capture_quality_gate() {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-sample-quality-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let source = root.0.join("source.json");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let worker = store.register_worker("sample-quality-worker").unwrap();
    let mut journey = Journey {
        store,
        worker,
        artifacts: &artifacts,
        source: &source,
    };
    let contract = CheckContract {
        kind: CONTRACT_KIND.into(),
        revision: "sample-quantity-v1".into(),
        subjects: vec!["quantity".into()],
        predicate: Predicate::ValueEquals {
            subject: "quantity".into(),
            expected: json!({"tag":"int","decimal":"2"}),
        },
    };
    let downstream = |task, selected: &CaptureSelection| {
        invocation(
            task,
            blob_digest(b"sample-loader"),
            selected.digest().into(),
            blob_digest(b"ordinary-return"),
        )
    };
    let original_receipt = journey.capture("original-poll", ORIGINAL, 0, 1);
    let original = select(&journey.store, &original_receipt, 1);
    let original_slot = required_slot(&original, &contract);
    let (original_pass, original_check) = journey.evaluate("check-original", &original, &contract);
    assert_eq!(original_check.verdict, Verdict::Pass);
    admit(
        &mut journey.store,
        &journey.worker,
        &downstream("load-original", &original),
        &original_slot,
        &original_pass,
    );

    let empty = journey.capture("empty-poll", SCHEMA_CHANGE, 1, 2);
    let corrected_receipt = journey.capture("corrected-poll", LATE, 2, 3);
    fs::remove_file(&source).unwrap();
    let corrected = select(&journey.store, &corrected_receipt, 3);
    let (a, b) = (materialization(&original), materialization(&corrected));
    assert_eq!(
        (&a.coordinate, &a.binding, &a.artifact),
        (&b.coordinate, &b.binding, &b.artifact)
    );
    assert_ne!(a.id, b.id);
    assert_ne!(a.check_subject().result_id, b.check_subject().result_id);
    assert_ne!(original.digest(), corrected.digest());
    assert_eq!(original.batches()[0].batch.capture.schema, schema(&V1));
    assert_eq!(corrected.batches()[0].batch.capture.schema, schema(&V2));
    let required = required_slot(&corrected, &contract);
    let load = downstream("load-corrected", &corrected);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let before = durable_database_bytes(&db);
    let missing = "no-evaluation";
    let old = &original_pass.completion.commit;
    assert_eq!(
        metadata(&reader, &original_slot, old),
        Some((
            a.clone(),
            Some((original_pass.clone(), vec![original_check.clone()]))
        ))
    );
    assert_eq!(
        metadata(&reader, &required, missing),
        Some((b.clone(), None))
    );
    assert_eq!(
        metadata(&reader, &required, old),
        Some((b.clone(), Some((original_pass.clone(), vec![]))))
    );
    let empty_pin = InitialBoundary {
        revision: 2,
        commit: &empty.completion.commit,
    };
    let empty_window = window(1, 2, &blob_digest(SCHEMA_CHANGE));
    assert_eq!(
        reader
            .read_completed_empty_capture(STREAM, empty_pin, &empty_window)
            .unwrap(),
        Some(empty.clone())
    );
    assert_eq!(
        reader
            .read_completed_empty_capture(
                STREAM,
                empty_pin,
                &corrected.batches()[0].batch.capture.window
            )
            .unwrap(),
        None
    );
    let mixed = CheckSlot {
        subject_commit: required.subject_commit.clone(),
        ..original_slot.clone()
    };
    assert!(metadata(&reader, &mixed, old).is_none());
    for (slot, evaluation) in [
        (&required, missing),
        (&required, old.as_str()),
        (&mixed, old.as_str()),
        (&required, empty.completion.commit.as_str()),
        (&required, corrected_receipt.completion.commit.as_str()),
    ] {
        assert!(
            !journey
                .store
                .submit_after_exact_check(&load, slot, evaluation)
                .unwrap()
        );
    }
    assert!(
        !journey
            .store
            .ready(None, 32)
            .unwrap()
            .ready
            .contains(&load.id)
    );
    assert_eq!(durable_database_bytes(&db), before);

    let (corrected_pass, corrected_check) =
        journey.evaluate("check-corrected", &corrected, &contract);
    assert_eq!(corrected_check.verdict, Verdict::Pass);
    let eval = &corrected_pass.completion.commit;
    let wrong_contract = CheckSlot {
        contract: format!("contract:{}", blob_digest(b"wrong-rule")),
        ..required.clone()
    };
    let wrong_result = CheckSlot {
        subject: flow_model::check::CheckSubject {
            result_id: original_slot.subject.result_id.clone(),
            ..required.subject.clone()
        },
        ..required.clone()
    };
    let before = durable_database_bytes(&db);
    for slot in [&wrong_contract, &wrong_result, &original_slot] {
        assert!(
            !journey
                .store
                .submit_after_exact_check(&load, slot, eval)
                .unwrap()
        );
    }
    for (run, revision) in [("other-run", "v1"), (RUN, "v2")] {
        let off_scope = Invocation {
            id: InvocationId {
                run: run.into(),
                revision: revision.into(),
                ..load.id.clone()
            },
            ..load.clone()
        };
        assert!(
            !journey
                .store
                .submit_after_exact_check(&off_scope, &required, eval)
                .unwrap()
        );
        assert!(
            !journey
                .store
                .ready(None, 32)
                .unwrap()
                .ready
                .contains(&off_scope.id)
        );
    }
    assert!(
        !journey
            .store
            .ready(None, 32)
            .unwrap()
            .ready
            .contains(&load.id)
    );
    assert_eq!(durable_database_bytes(&db), before);
    admit(
        &mut journey.store,
        &journey.worker,
        &load,
        &required,
        &corrected_pass,
    );

    drop(reader);
    drop(journey);
    fs::remove_dir_all(cas).unwrap();
    assert_eq!(
        artifacts.read_verified(&b.artifact, LIMIT, deadline()),
        Err(flow_model::Error("ARTIFACT_UNAVAILABLE"))
    );
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let before = durable_database_bytes(&db);
    assert_eq!(select(&reader, &original_receipt, 1), original);
    assert_eq!(select(&reader, &corrected_receipt, 3), corrected);
    assert_eq!(
        metadata(&reader, &original_slot, old),
        Some((
            a.clone(),
            Some((original_pass.clone(), vec![original_check]))
        ))
    );
    assert_eq!(
        metadata(&reader, &required, eval),
        Some((
            b.clone(),
            Some((corrected_pass.clone(), vec![corrected_check]))
        ))
    );
    assert_eq!(
        metadata(&reader, &required, old),
        Some((b.clone(), Some((original_pass, vec![]))))
    );
    for (selection, batch) in [(&original, a), (&corrected, b)] {
        assert_eq!(
            reader.consumed_input(selection.scope(), &batch.id).unwrap(),
            None
        );
    }
    assert_eq!(
        reader.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 3,
            cursor: Some(cursor(3))
        }
    );
    assert_eq!(durable_database_bytes(&db), before);
}
