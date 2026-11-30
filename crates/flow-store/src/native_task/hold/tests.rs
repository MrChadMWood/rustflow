use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;

fn scoped(store: &mut SqliteTaskStore, task: &str, writes: &WriteSet) -> InvocationId {
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    };
    store
        .submit_scoped(
            &Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"input"),
                output_contract: blob_digest(b"output"),
                loss_policy: LossPolicy::Hold,
            },
            writes,
        )
        .unwrap();
    id
}

#[test]
fn bounded_inspection_distinguishes_uncertainty_from_active_and_released() {
    let scratch = Scratch::new("inspect-hold");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let observer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let mut details = vec![];
    for task in ["active", "success", "lost", "cancelled", "failed"] {
        let writes = WriteSet::new(
            key("workspace"),
            &[
                WriteScope::Asset {
                    asset: key(task),
                    partition: Some(key("east")),
                },
                WriteScope::Resource(key(task)),
            ],
        )
        .unwrap();
        let id = scoped(&mut store, task, &writes);
        assert!(observer.inspect_hold(&id).unwrap().is_none());
        let admitted = store.claim(&id, &worker, 60_000).unwrap().unwrap();
        assert!(observer.inspect_hold(&id).unwrap().is_none());
        let reason = match task {
            "active" => continue,
            "success" | "failed" => {
                store
                    .complete(&Completion {
                        fence: admitted.fence.clone(),
                        commit: task.into(),
                        outcome: blob_digest(b"outcome"),
                        status: if task == "success" {
                            OutcomeStatus::Succeeded
                        } else {
                            OutcomeStatus::Failed
                        },
                    })
                    .unwrap();
                if task == "success" {
                    assert!(observer.inspect_hold(&id).unwrap().is_none());
                    continue;
                }
                HoldReason::AcceptedFailure {
                    commit: task.into(),
                }
            }
            "lost" => {
                store
                    .conn
                    .execute(
                        "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                        [&admitted.fence.attempt],
                    )
                    .unwrap();
                assert!(observer.inspect_hold(&id).unwrap().is_none());
                assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
                HoldReason::PriorDispatchUnresolved
            }
            "cancelled" => {
                store.cancel(&id).unwrap();
                HoldReason::CancelledAfterAdmission
            }
            _ => unreachable!(),
        };
        let found = observer.inspect_hold(&id).unwrap().unwrap();
        assert_eq!(found.writes, writes);
        assert_eq!(found.summary.reason, reason);
        assert_eq!(found.summary.epoch, admitted.fence.epoch);
        assert_eq!(found.summary.attempt, admitted.fence.attempt);
        details.push(found);
    }
    let page = observer.list_holds(None, 1).unwrap();
    assert!(page.holds.is_empty());
    assert_eq!(page.scanned, 1);
    let page = observer.list_holds(page.next, 2).unwrap();
    assert_eq!(page.scanned, 2);
    assert_eq!(
        page.holds,
        [&details[0], &details[1]].map(|h| h.summary.clone())
    );
    let page = observer.list_holds(page.next, 2).unwrap();
    assert_eq!(page.scanned, 1);
    assert_eq!(page.holds, [details[2].summary.clone()]);
    assert_eq!(page.next, None);
    assert!(matches!(
        observer.list_holds(Some(0), 1),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        observer.list_holds(None, MAX_DISCOVERY_PAGE + 1),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    store.deactivate().unwrap();
    let copy = scratch.path().join("restored");
    let mut staged = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    let restored = SqliteTaskStore::open(&copy).unwrap();
    for expected in details {
        assert_eq!(
            restored.inspect_hold(&expected.summary.invocation).unwrap(),
            Some(expected)
        );
    }
    let active = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "active".into(),
    };
    assert!(restored.inspect_hold(&active).unwrap().is_none());
    staged.activate_restored().unwrap();
    let activated = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(
        activated
            .inspect_hold(&active)
            .unwrap()
            .unwrap()
            .summary
            .reason,
        HoldReason::PriorDispatchUnresolved
    );
}
