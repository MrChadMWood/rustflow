use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    protected_admission::{StableKey, WriteScope, WriteSet},
};

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"in"),
        output_contract: blob_digest(b"out"),
        loss_policy: LossPolicy::Hold,
    }
}

fn accept(
    store: &mut SqliteTaskStore,
    worker: &str,
    run: &str,
    task: &str,
    ok: bool,
) -> Completion {
    let invocation = invocation(run, task);
    store.submit(&invocation).unwrap();
    let fence = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let completion = Completion {
        fence,
        commit: format!("{run}-{task}"),
        status: if ok {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
        outcome: blob_digest(task.as_bytes()),
    };
    store.complete(&completion).unwrap();
    completion
}

fn tasks(s: &CatalogWorkspaceSource) -> Vec<(String, String)> {
    s.invocations
        .iter()
        .map(|i| (i.id.run.clone(), i.id.task.clone()))
        .collect()
}

#[test]
fn workspace_source_reads_every_invocation_from_one_snapshot() {
    let scratch = Scratch::new("catalog-workspace-runs");
    let path = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    accept(&mut writer, &worker, "nightly", "extract", true);
    accept(&mut writer, &worker, "nightly", "load", false);
    accept(&mut writer, &worker, "adhoc", "extract", true);
    // Unaccepted work is retained too: one claimed, one never claimed.
    let running = invocation("adhoc", "running");
    writer.submit(&running).unwrap();
    writer.claim(&running.id, &worker, 60_000).unwrap().unwrap();
    writer.submit(&invocation("adhoc", "waiting")).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();

    // Work recorded after the reader fixed its snapshot is not visible, and
    // the pinned read is complete for what it does see.
    let pinned = reader.conn.unchecked_transaction().unwrap();
    require_active(&pinned, reader.deployment()).unwrap();
    let before = reader.read_workspace_catalog_at(&pinned).unwrap();
    accept(&mut writer, &worker, "later", "extract", true);
    let still = reader.read_workspace_catalog_at(&pinned).unwrap();
    pinned.commit().unwrap();
    let after = reader.read_workspace_catalog_source().unwrap();
    let names = |s: &CatalogWorkspaceSource| {
        tasks(s)
            .into_iter()
            .map(|(r, t)| format!("{r}/{t}"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&before),
        [
            "adhoc/extract",
            "adhoc/running",
            "adhoc/waiting",
            "nightly/extract",
            "nightly/load"
        ]
    );
    assert_eq!(names(&still), names(&before));
    assert_eq!(names(&after).len(), 6);
    assert!(before.validate() && after.validate());
    let state = |task: &str| {
        before
            .invocations
            .iter()
            .find(|i| i.id.run == "adhoc" && i.id.task == task)
            .unwrap()
            .state
    };
    assert_eq!(state("extract"), WorkspaceInvocationState::Accepted);
    assert_eq!(state("running"), WorkspaceInvocationState::Claimed);
    assert_eq!(state("waiting"), WorkspaceInvocationState::Ready);
    // Every claim is one attempt with its worker; the never-claimed
    // invocation has none.
    assert_eq!(before.attempts.len(), 4);
    assert!(before.attempts.iter().all(|a| a.worker == worker));
    let dispatch = before
        .attempts
        .iter()
        .find(|a| before.invocations[a.invocation].id.task == "running")
        .unwrap();
    assert_eq!(dispatch.state, WorkspaceAttemptState::Dispatch);
    // Lifecycle records are read in the same snapshot: a live dispatch is
    // claimed and not ended; an accepted attempt ended as accepted.
    assert!(before.lifecycle);
    assert!(dispatch.lifecycle.claimed_at_ms.is_some());
    assert!(dispatch.lifecycle.ended_at_ms.is_none() && dispatch.lifecycle.ended_as.is_none());
    let ended = before
        .attempts
        .iter()
        .find(|a| before.invocations[a.invocation].id.task == "load")
        .unwrap();
    assert_eq!(ended.lifecycle.ended_as.as_deref(), Some("accepted"));
    assert!(ended.lifecycle.ready_at_ms <= ended.lifecycle.claimed_at_ms);
    assert!(
        before
            .invocations
            .iter()
            .all(|i| i.submitted_at_ms.is_some())
    );
    assert!(before.workers[0].registered_at_ms.is_some());
    assert_eq!(
        before
            .receipts
            .iter()
            .map(|r| (r.invocation.task.as_str(), r.succeeded, r.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("extract", true, "adhoc-extract"),
            ("extract", true, "nightly-extract"),
            ("load", false, "nightly-load")
        ]
    );
    assert_eq!(before.workers.len(), 1);
    assert_eq!(before.workers[0].incarnation, worker);
    // No route retains names or DATA bindings for these generic runs, and
    // this store records no lifecycle instants.
    assert!(after.partitions.is_empty() && after.edges.is_empty());
    assert_eq!(after.data_bindings, "not_retained");
    assert!(after.holds.is_empty() && after.triggers.is_empty());

    // A writable connection is refused, so the read cannot take a write lock.
    assert!(writer.read_workspace_catalog_source().is_err());
}

#[test]
fn workspace_source_retains_holds_and_their_release() {
    let scratch = Scratch::new("catalog-workspace-holds");
    let path = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let key = |s: &str| StableKey::new(s).unwrap();
    let scoped = |writer: &mut SqliteTaskStore, task: &str| {
        let writes = WriteSet::new(
            key("catalog-workspace"),
            &[
                WriteScope::Asset {
                    asset: key(task),
                    partition: Some(key("east")),
                },
                WriteScope::Resource(key(&format!("{task}-table"))),
            ],
        )
        .unwrap();
        let invocation = invocation("run", task);
        writer.submit_scoped(&invocation, &writes).unwrap();
        let admitted = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        (invocation.id, admitted)
    };
    let (lost, admitted) = scoped(&mut writer, "lost");
    writer
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&admitted.fence.attempt],
        )
        .unwrap();
    assert_eq!(writer.recover_expired(&lost).unwrap(), Recovery::Held);
    let (cancelled, _) = scoped(&mut writer, "cancelled");
    writer.cancel(&cancelled).unwrap();
    let source = SqliteTaskStore::open_read_only(&path)
        .unwrap()
        .read_workspace_catalog_source()
        .unwrap();
    assert!(source.validate());
    let reasons: Vec<_> = source
        .holds
        .iter()
        .map(|h| (h.invocation.task.as_str(), h.reason, h.release.is_some()))
        .collect();
    assert_eq!(
        reasons,
        [
            ("lost", "prior_dispatch_unresolved", false),
            ("cancelled", "cancelled_after_admission", false)
        ]
    );
    // Every declared write of the reservation, in a stable order.
    assert_eq!(
        source.holds[0].writes,
        [
            ("asset".into(), "lost".into(), "east".into()),
            ("resource".into(), "lost-table".into(), String::new())
        ]
    );
    let held = source.invocations.iter().find(|i| i.id == lost).unwrap();
    assert_eq!(held.state, WorkspaceInvocationState::Held);
    assert_eq!(
        source
            .attempts
            .iter()
            .find(|a| source.invocations[a.invocation].id == lost)
            .unwrap()
            .state,
        WorkspaceAttemptState::Held
    );
}

#[test]
fn workspace_source_refuses_rather_than_truncates() {
    let scratch = Scratch::new("catalog-workspace-bounds");
    let path = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    // An empty deployment is a valid, empty source.
    let empty = reader.read_workspace_catalog_source().unwrap();
    assert!(empty.invocations.is_empty() && empty.workers.is_empty());
    for n in 0..MAX_WORKSPACE_WORKERS {
        writer.register_worker(&format!("worker-{n:05}")).unwrap();
    }
    assert_eq!(
        reader
            .read_workspace_catalog_source()
            .unwrap()
            .workers
            .len(),
        MAX_WORKSPACE_WORKERS
    );
    writer.register_worker("worker-overflow").unwrap();
    assert!(reader.read_workspace_catalog_source().is_err());
}

#[test]
fn workspace_source_reads_recorded_plan_budgets() {
    let scratch = Scratch::new("catalog-workspace-budgets");
    let path = scratch.path().join("native.sqlite");
    let writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(
        reader
            .read_workspace_catalog_source()
            .unwrap()
            .plan_budgets
            .is_empty()
    );
    writer
        .conn
        .execute(
            "INSERT INTO preview_budgets (singleton, revision, task_ms, exchange_ms, staging_ms)
             VALUES (1, 'rev-1', 1000, 2000, 3000)",
            [],
        )
        .unwrap();
    let source = reader.read_workspace_catalog_source().unwrap();
    let [budgets] = source.plan_budgets.as_slice() else {
        panic!("one recorded budget");
    };
    assert_eq!(
        (budgets.run.as_str(), budgets.revision.as_str()),
        (crate::native_task::local_preview::RUN, "rev-1")
    );
    assert_eq!(
        (budgets.task_ms, budgets.exchange_ms, budgets.staging_ms),
        (1000, 2000, 3000)
    );
}
