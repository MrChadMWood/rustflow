use super::*;
use crate::{destination_inbox::Inbox, native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    identity::blob_digest,
    native_consumption::{DestinationEvidence, ProtectedConsumptionIntent, contract_digest},
    native_selection::CaptureSelectionRequest,
    native_task::EmptyCapture,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use std::{collections::BTreeMap, num::NonZeroU64, os::unix::fs::DirBuilderExt, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const RUN: &str = "incremental";

fn invocation(task: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
fn exact_consumption_uses_the_catalog_snapshot_not_a_later_confirmation() {
    let scratch = Scratch::new("catalog-consumption");
    let db = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let deployment = writer.deployment().clone();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let cas_path = scratch.path().join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_path)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, WS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = cas.install(&b"{}"[..], 2, deadline()).unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"orders coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"orders binding")),
        asset: "orders".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let schema = blob_digest(b"schema");
    let mut capture = |expected_revision: i64, commit: &str| {
        let envelope = EmptyCapture {
            source: "orders".into(),
            expected_revision,
            next_cursor: blob_digest(&expected_revision.to_le_bytes()),
            window: blob_digest(format!("window-{expected_revision}").as_bytes()),
            schema: schema.clone(),
        };
        let task = invocation(commit, outputs.digest());
        writer
            .submit_capture_batch(&task, &outputs, "orders", expected_revision)
            .unwrap();
        let admission = writer.claim(&task.id, &worker, 60_000).unwrap().unwrap();
        writer
            .complete_local_capture_batch(
                &Completion {
                    fence: admission.fence,
                    commit: commit.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: envelope
                        .batch_outcome_digest(&bundle.outcome_digest())
                        .unwrap(),
                },
                &bundle,
                &envelope,
                &cas,
                2,
                deadline(),
            )
            .unwrap()
    };
    let first = capture(0, "capture-original");
    let sibling = capture(1, "capture-sibling");
    let original = reader
        .materializations(&first.completion.commit)
        .unwrap()
        .remove(0);
    let other = reader
        .materializations(&sibling.completion.commit)
        .unwrap()
        .remove(0);
    assert_eq!(original.artifact, other.artifact);
    assert_ne!(original.id, other.id);

    let inputs = [original.id.clone()];
    let reader_digest = blob_digest(b"normalizer");
    let readers = BTreeMap::from([(schema, reader_digest)]);
    let policy = blob_digest(b"processing-policy");
    let request = CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: "orders",
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(&inputs),
    };
    let plan = writer.plan_capture_inputs(&request).unwrap();
    let operation = "write-original";
    let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("inbox"))]).unwrap();
    let mut load = invocation("load", contract_digest(&plan, operation).unwrap());
    load.inputs = plan.digest().into();
    writer
        .submit_consumption(&load, &request, operation, &writes)
        .unwrap();
    let fence = writer
        .claim(&load.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let selection = CatalogConsumptionSelection {
        deployment: deployment.clone(),
        capture: ExactCaptureRequest::from_request(&request).unwrap(),
        producer_commit: first.completion.commit.clone(),
        consumer_invocation: load.id.clone(),
        operation: operation.into(),
    };
    let ids = std::slice::from_ref(&load.id);
    let export = |selection: &CatalogConsumptionSelection| {
        reader.read_catalog_export_with_consumption(RUN, &[], &[], ids, selection)
    };
    assert_eq!(
        export(&selection).unwrap().2.evidence,
        CatalogConsumptionEvidence::Unknown
    );
    assert!(matches!(
        writer.read_catalog_export_with_consumption(RUN, &[], &[], ids, &selection),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    // Deterministic interleaving on real WAL connections: the export has
    // already read the accepted run and invocation when the writer commits.
    let inbox_path = scratch.path().join("inbox.sqlite");
    let mut inbox = Inbox::initialize(&inbox_path, &intent.scope_digest(), &writes).unwrap();
    let (old_run, old_invocations, (old_point, confirmation, accepted)) = reader
        .read_catalog_run_selection(RUN, &[], &[], ids, |pinned| {
            let confirmation = inbox.apply(&intent, &writes).unwrap();
            let accepted = writer
                .complete_consumption(
                    &Completion {
                        fence,
                        commit: "load-confirmed".into(),
                        status: OutcomeStatus::Succeeded,
                        outcome: confirmation.outcome_digest(),
                    },
                    &request,
                    &DestinationEvidence {
                        scope: confirmation.scope(),
                        operation,
                        selection_digest: plan.digest(),
                        applied: &inputs,
                        receipt_digest: confirmation.receipt_digest(),
                        changed_rows: confirmation.changed_rows(),
                    },
                    |retained| {
                        if inbox.lookup(&intent).unwrap().as_ref() == Some(retained) {
                            Ok(())
                        } else {
                            Err(flow_model::Error("UNCONFIRMED"))
                        }
                    },
                )
                .unwrap();
            let old_point = reader.read_catalog_consumption_at(pinned, &selection)?;
            Ok((old_point, confirmation, accepted))
        })
        .unwrap();
    assert_eq!(old_point.evidence, CatalogConsumptionEvidence::Unknown);
    assert_eq!(old_point.producer_receipt, first);
    assert_eq!(old_run.tasks.len(), 2);
    assert!(old_invocations[0].as_ref().unwrap().accepted.is_none());
    assert_eq!(inbox.effect_count().unwrap(), 1);
    drop(inbox);
    drop(writer);
    drop(cas);
    // The catalog cannot contact the destination or CAS for its positive.
    std::fs::remove_file(&inbox_path).unwrap();
    std::fs::remove_dir_all(&cas_path).unwrap();

    let (new_run, new_invocations, new_point) = export(&selection).unwrap();
    assert_eq!(new_run.deployment, deployment);
    assert_eq!(new_point.requested, selection);
    assert_eq!(new_point.input_selection_digest, plan.digest());
    assert_eq!(new_point.producer_receipt, first);
    assert_eq!(new_point.materialization, original);
    assert_eq!(new_run.tasks.len(), 3);
    assert!(new_run.tasks.iter().any(|row| row.receipt == first));
    assert!(new_run.tasks.iter().any(|row| row.receipt == accepted));
    assert_eq!(
        new_invocations[0].as_ref().unwrap().accepted.as_ref(),
        Some(&accepted)
    );
    assert_eq!(
        new_point.evidence,
        CatalogConsumptionEvidence::Confirmed(Box::new(CatalogConfirmedConsumption {
            consumer_receipt: accepted,
            confirmation,
        }))
    );

    let unknown_request =
        |req: CaptureSelectionRequest<'_>| ExactCaptureRequest::from_request(&req).unwrap();
    let sibling_inputs = [other.id];
    let sibling_selection = CatalogConsumptionSelection {
        capture: unknown_request(CaptureSelectionRequest {
            exact_inputs: Some(&sibling_inputs),
            ..request
        }),
        producer_commit: sibling.completion.commit,
        ..selection.clone()
    };
    assert_eq!(
        export(&sibling_selection).unwrap().2.evidence,
        CatalogConsumptionEvidence::Unknown
    );
    let grouped = [inputs[0].clone(), sibling_inputs[0].clone()];
    assert!(matches!(
        export(&CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                exact_inputs: Some(&grouped),
                ..request
            }),
            ..selection.clone()
        }),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        export(&CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                consumer: "independent",
                ..request
            }),
            ..selection.clone()
        })
        .unwrap()
        .2
        .evidence,
        CatalogConsumptionEvidence::Unknown
    );
    for wrong in [
        CatalogConsumptionSelection {
            capture: sibling_selection.capture.clone(),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            consumer_invocation: first.completion.fence.invocation,
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            operation: "other-operation".into(),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            capture: unknown_request(CaptureSelectionRequest {
                policy: &blob_digest(b"other-policy"),
                ..request
            }),
            ..selection.clone()
        },
        CatalogConsumptionSelection {
            // The original is present even at this cut. Presence is not a
            // substitute for the native confirmation's exact selection.
            capture: unknown_request(CaptureSelectionRequest { cut: 1, ..request }),
            ..selection.clone()
        },
    ] {
        assert!(matches!(
            export(&wrong),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(matches!(
        export(&CatalogConsumptionSelection {
            deployment: Deployment {
                incarnation: "other-deployment".into(),
                ..deployment
            },
            ..selection
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Even an index row pointing at a genuine, valid receipt cannot confer
    // consumption on a same-byte sibling missing from that receipt.
    SqliteTaskStore::open(&db)
        .unwrap()
        .conn
        .execute(
            "INSERT INTO consumed_input VALUES (?1, ?2, 'load-confirmed')",
            params![plan.scope().digest(), sibling_inputs[0]],
        )
        .unwrap();
    assert!(matches!(
        export(&sibling_selection),
        Err(CommandError::Format)
    ));
}
