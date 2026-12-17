use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::{Completion, OutcomeStatus, Recovery},
    protected_admission::StableKey,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use std::{thread, time::Duration};

fn invocation(revision: &str, task: &str) -> Invocation {
    let revision = blob_digest(revision.as_bytes());
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(task.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn scope(asset: &str, partition: Option<&str>) -> WriteSet {
    WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Asset {
            asset: StableKey::new(asset).unwrap(),
            partition: partition.map(|p| StableKey::new(p).unwrap()),
        }],
    )
    .unwrap()
}

fn success(store: &mut SqliteTaskStore, fence: &Fence) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .complete_bundle(
            &Completion {
                fence: fence.clone(),
                commit: format!("local:{}", fence.attempt),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
}

fn state(store: &SqliteTaskStore, name: &str) -> String {
    let row = store
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .find(|row| row.name == name)
        .unwrap();
    match row.state {
        TaskState::Queued => "queued",
        TaskState::Held => "held",
        TaskState::InFlight => "in_flight",
        TaskState::Succeeded { .. } => "succeeded",
        TaskState::Failed { .. } => "failed",
        TaskState::RetryWaiting { .. } => "retry_waiting",
        _ => "other",
    }
    .into()
}

#[test]
fn lost_once_scope_is_held_and_never_dispatched_again_while_independent_scopes_run() {
    let scratch = Scratch::new("preview-once-loss");
    let path = scratch.path().join("run.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let seed = invocation("once graph", "seed");
    let held = invocation("once graph", "protected");
    let other = invocation("once graph", "other_day");
    let child = invocation("once graph", "downstream");
    let seed_key = [seed.id.task.clone()];
    let held_key = [held.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &seed,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &held,
            predecessors: &seed_key,
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &held_key,
            retry: None,
        },
        PreviewSubmission {
            invocation: &other,
            predecessors: &[],
            retry: None,
        },
    ];
    let once: PreviewOnceScopes = [
        (
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-1")),
        ),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    // Overlapping declarations in one plan can never both be admitted.
    let overlapping: PreviewOnceScopes = [
        ("protected".to_owned(), scope("warehouse:orders", None)),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    assert!(
        store
            .submit_local_preview_once_plan(&plan, None, None, &overlapping)
            .is_err()
    );
    // A once task cannot carry a native RetryPolicy.
    let retried = [
        plan[0],
        PreviewSubmission {
            retry: Some(flow_model::ordinary_retry::RetryPolicy::fixed(250)),
            ..plan[1]
        },
        plan[2],
        plan[3],
    ];
    assert!(
        store
            .submit_local_preview_once_plan(&retried, None, None, &once)
            .is_err()
    );
    store
        .submit_local_preview_once_plan(&plan, None, None, &once)
        .unwrap();
    store
        .verify_local_preview_once_plan(&plan, None, &once)
        .unwrap();
    // Removing or editing the declaration is a resume mismatch.
    assert!(store.verify_local_preview_plan(&plan).is_err());
    let edited: PreviewOnceScopes = [
        (
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-9")),
        ),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    assert!(
        store
            .verify_local_preview_once_plan(&plan, None, &edited)
            .is_err()
    );

    let worker = store.register_worker("worker").unwrap();
    let ready = store.ready(None, MAX_TASKS).unwrap().ready;
    assert!(ready.contains(&seed.id) && ready.contains(&other.id) && !ready.contains(&held.id));
    let first = store.claim(&seed.id, &worker, 50).unwrap().unwrap();
    success(&mut store, &first.fence);
    let admitted = store.claim(&held.id, &worker, 50).unwrap().unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    // Lose the lease after admission; the hold outlives it.
    thread::sleep(Duration::from_millis(80));
    assert_eq!(store.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert_eq!(state(&store, "protected"), "held");
    assert!(
        !store
            .ready(None, MAX_TASKS)
            .unwrap()
            .ready
            .contains(&held.id)
    );
    assert!(store.claim(&held.id, &worker, 50).unwrap().is_none());
    assert!(!matches!(
        store.record_preview_retry(&admitted.fence),
        Ok(true)
    ));
    let hold = store.inspect_hold(&held.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, admitted.fence.attempt);
    assert_eq!(hold.writes, once["protected"]);
    // The independent partition still runs once, then keeps its admission.
    let independent = store.claim(&other.id, &worker, 1_000).unwrap().unwrap();
    success(&mut store, &independent.fence);
    assert_eq!(state(&store, "other_day"), "succeeded");
    assert_eq!(state(&store, "downstream"), "queued");
    assert!(store.claim(&child.id, &worker, 1_000).unwrap().is_none());

    // A rerun cannot execute either once task again, including by expansion;
    // the unrelated predecessor still can.
    for (selected, down, up) in [
        (vec!["other_day".to_owned()], false, false),
        (vec!["protected".to_owned()], false, false),
        (vec!["seed".to_owned()], true, false),
        (vec!["downstream".to_owned()], false, true),
    ] {
        assert!(
            store
                .prepare_local_preview_once_selection(&plan, &selected, down, up, &once)
                .is_err(),
            "{selected:?}"
        );
    }
    assert!(matches!(
        store.prepare_local_preview_once_selection(&plan, &["other_day".into()], false, false, &once),
        Err(PreviewRerunError::OnceOnly(task)) if task == "other_day"
    ));
    let link = store
        .prepare_local_preview_once_selection(&plan, &["seed".into()], false, false, &once)
        .unwrap();
    assert_eq!(link.tasks.len(), 1);
    // Without the declaration, the source is a mismatch rather than a bypass.
    assert!(
        store
            .prepare_local_preview_selection(&plan, &["seed".into()], false, false, None)
            .is_err()
    );

    // Reopening preserves the hold, guards and refusal.
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("fresh").unwrap();
    assert_eq!(state(&store, "protected"), "held");
    assert!(store.claim(&held.id, &worker, 50).unwrap().is_none());
    assert!(store.claim(&other.id, &worker, 50).unwrap().is_none());
}

#[test]
fn classified_failure_of_a_once_scope_is_terminal_and_keeps_the_scope_reserved() {
    let scratch = Scratch::new("preview-once-failure");
    let path = scratch.path().join("run.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let task = invocation("failure graph", "flaky");
    let plan = [PreviewSubmission {
        invocation: &task,
        predecessors: &[],
        retry: None,
    }];
    let once: PreviewOnceScopes = [("flaky".to_owned(), scope("warehouse:orders", None))].into();
    store
        .submit_local_preview_once_plan(&plan, None, None, &once)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admitted = store.claim(&task.id, &worker, 1_000).unwrap().unwrap();
    // A classified retry request is refused for the once scope.
    assert!(!store.record_preview_retry(&admitted.fence).unwrap());
    store
        .complete(&Completion {
            fence: admitted.fence.clone(),
            commit: format!("local:{}", admitted.fence.attempt),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        })
        .unwrap();
    assert_eq!(state(&store, "flaky"), "failed");
    assert!(store.claim(&task.id, &worker, 1_000).unwrap().is_none());
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    assert!(matches!(
        hold.summary.reason,
        flow_model::native_hold::HoldReason::AcceptedFailure { .. }
    ));
}
