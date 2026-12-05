//! The installed source/backlog fixture's operands in one native catalog cut.
use super::{Completed, STREAM, schema, window};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::blob_digest,
    native_consumption::ConsumptionScope,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{OutcomeStatus, Rejection, TaskCommands},
};
use flow_store::native_task::{CatalogCaptureWindowSelection, CommandError, SqliteTaskStore};
use serde_json::{Value, json};
use std::num::NonZeroU64;

pub(super) fn check(
    store: &SqliteTaskStore,
    (first, first_receipt, reader1): (&Completed, &Value, &str),
    (empty, empty_receipt): (&Completed, &Value),
    (later, later_receipt, reader2): (&Completed, &Value, &str),
    installed_pending: &Value,
) {
    // Select a historical cut after the fixture has already admitted revision
    // 3 and removed both source files. Installed CLI responses only nominate keys.
    let text = |field: &Value| field.as_str().unwrap().to_string();
    let original = text(&first_receipt["commit"]);
    let materialization = [text(&first_receipt["materializations"][0])];
    let empty_commit = text(&empty_receipt["commit"]);
    let later_commit = text(&later_receipt["commit"]);
    let run = &store
        .lookup(&original)
        .unwrap()
        .unwrap()
        .completion
        .fence
        .invocation
        .run;
    let readers = [
        (first.capture.schema.clone(), reader1.to_string()),
        (later.capture.schema.clone(), reader2.to_string()),
    ]
    .into();
    let policy = blob_digest(b"orders-policy");
    let pending = CaptureSelectionRequest {
        consumer: "apply-orders",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: STREAM,
        cut: 2,
        after: 0,
        limit: 4,
        readers: &readers,
        exact_inputs: None,
    };
    let exact = |cut| {
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer: "catalog-original",
            cut,
            exact_inputs: Some(&materialization),
            ..pending
        })
        .unwrap()
    };
    let original_at_2 = exact(2);
    let pins = CatalogCaptureWindowSelection {
        deployment: store.deployment(),
        original: &original_at_2,
        producer_commit: &original,
        empty: InitialBoundary {
            commit: &empty_commit,
            revision: 2,
        },
        empty_window: &empty.capture.window,
    };
    let (read, point) = store
        .read_catalog_export_with_capture_window(run, &pins, &pending)
        .unwrap();
    assert_eq!(&read.deployment, store.deployment());
    assert!(
        read.tasks
            .iter()
            .any(|task| task.receipt == point.producer_receipt)
    );
    // Run discovery represents the native snapshot, not the source scan.
    assert!(
        read.tasks
            .iter()
            .any(|task| task.receipt.completion.commit == later_commit)
    );
    assert_eq!(point.producer_receipt.completion.commit, original);
    let [input] = point.original.batches() else {
        panic!("expected the original accepted batch")
    };
    assert_eq!(input.batch.capture, first.capture);
    assert_eq!(
        input.batch.capture.window,
        window(0, 1, &first.snapshot_pin)
    );
    assert_eq!(input.batch.capture.schema, schema(&first.columns));
    assert_eq!(input.batch.materializations[0].id, materialization[0]);
    assert_eq!(input.reader, reader1);
    assert_eq!(point.completed_empty, empty.capture);
    assert_eq!(
        point.completed_empty.window,
        window(1, 2, &empty.snapshot_pin)
    );
    assert_eq!(point.completed_empty.schema, schema(&empty.columns));
    assert_ne!(point.completed_empty.schema, input.batch.capture.schema);
    assert_eq!(point.empty_receipt.completion.commit, empty_commit);
    assert_eq!(
        point.empty_receipt.completion.status,
        OutcomeStatus::Succeeded
    );
    assert_eq!(
        point.empty_receipt.completion.outcome,
        point.completed_empty.outcome_digest().unwrap(),
    );
    assert!(store.materializations(&empty_commit).unwrap().is_empty());
    assert!(point.pending.gaps.is_empty());
    assert_eq!(point.pending_policy, policy);
    assert_eq!((point.pending_after, point.pending_limit), (0, 4));
    let page = &point.pending.selection;
    assert_eq!(
        page.scope(),
        &ConsumptionScope::new(
            &store.deployment().namespace,
            pending.consumer,
            pending.target,
            pending.target_incarnation,
            pending.generation,
        )
        .unwrap()
    );
    assert_ne!(point.original.scope(), page.scope());
    assert_eq!(page.batches(), point.original.batches());
    assert_eq!(page.next_after(), None);
    assert_eq!(
        installed_pending,
        &json!({
            "version":1, "status":"pending_page", "source":STREAM,
            "cut":point.completed_empty.revision(), "after":point.pending_after,
            "next_after":page.next_after(), "scope":page.scope().digest(), "digest":page.digest(),
            "batches":[{
                "revision":input.batch.capture.revision(),
                "schema":input.batch.capture.schema,"commit":input.batch.commit,
                "reader":input.reader,"materializations":materialization,
            }],
        }),
    );
    assert_eq!(
        &point.pending,
        &store.pending_capture_page(&pending).unwrap()
    );
    let other_scope = CaptureSelectionRequest {
        consumer: "independent-loader",
        ..pending
    };
    let (_, independent) = store
        .read_catalog_export_with_capture_window(run, &pins, &other_scope)
        .unwrap();
    assert_eq!(independent.pending.selection.batches(), page.batches());
    assert_ne!(independent.pending.selection.scope(), page.scope());
    assert_ne!(independent.pending.selection.digest(), page.digest());

    // Both neighboring cut reads are genuine. Cut 1 contains the original
    // exact input; cut 3 has a later same-schema nonempty capture.
    let original_at_1 = exact(1);
    let (_, at_1, receipt) = store
        .read_catalog_export_with_capture(run, store.deployment(), &original_at_1, &original)
        .unwrap();
    assert_eq!(receipt, point.producer_receipt);
    assert_eq!(at_1.batches(), point.original.batches());
    assert_ne!(at_1.digest(), point.original.digest());
    let pending_at_3 = CaptureSelectionRequest { cut: 3, ..pending };
    let at_3 = store.pending_capture_page(&pending_at_3).unwrap();
    assert_eq!(at_3.selection.batches().len(), 2);
    assert_eq!(later.capture.schema, empty.capture.schema);
    let conflict = |wrong: &CatalogCaptureWindowSelection<'_>,
                    request: &CaptureSelectionRequest<'_>| {
        assert!(matches!(
            store.read_catalog_export_with_capture_window(run, wrong, request),
            Err(CommandError::Rejected(Rejection::Conflict)),
        ));
    };
    conflict(
        &CatalogCaptureWindowSelection {
            original: &original_at_1,
            ..pins
        },
        &pending,
    );
    conflict(&pins, &pending_at_3);
    conflict(
        &CatalogCaptureWindowSelection {
            empty_window: &later.capture.window,
            ..pins
        },
        &pending,
    );
    let original_at_3 = exact(3);
    conflict(
        &CatalogCaptureWindowSelection {
            original: &original_at_3,
            empty: InitialBoundary {
                commit: &later_commit,
                revision: 3,
            },
            empty_window: &later.capture.window,
            ..pins
        },
        &pending_at_3,
    );
    let other_deployment = flow_model::native_task::Deployment {
        incarnation: "wrong-incarnation".into(),
        ..store.deployment().clone()
    };
    assert!(matches!(
        store.read_catalog_export_with_capture_window(
            run,
            &CatalogCaptureWindowSelection {
                deployment: &other_deployment,
                ..pins
            },
            &pending,
        ),
        Err(CommandError::Rejected(Rejection::Stale)),
    ));
    eprintln!(
        "Verified original capture and schema, exact completed-empty without landing, and independent scoped pending evidence at source cut 2"
    );
}
