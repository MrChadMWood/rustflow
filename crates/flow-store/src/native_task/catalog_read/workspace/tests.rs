use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;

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

#[test]
fn workspace_source_reads_every_run_from_one_snapshot() {
    let scratch = Scratch::new("catalog-workspace-runs");
    let path = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    accept(&mut writer, &worker, "nightly", "extract", true);
    accept(&mut writer, &worker, "nightly", "load", false);
    accept(&mut writer, &worker, "adhoc", "extract", true);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();

    // A run accepted after the reader fixed its snapshot is not visible,
    // and the pinned read is complete for the runs it does see.
    let pinned = reader.conn.unchecked_transaction().unwrap();
    require_active(&pinned, reader.deployment()).unwrap();
    let before = reader.read_workspace_catalog_at(&pinned).unwrap();
    accept(&mut writer, &worker, "later", "extract", true);
    let still = reader.read_workspace_catalog_at(&pinned).unwrap();
    pinned.commit().unwrap();
    let after = reader.read_workspace_catalog_source().unwrap();
    let runs =
        |s: &CatalogWorkspaceSource| s.runs.iter().map(|r| r.run.clone()).collect::<Vec<_>>();
    assert_eq!(runs(&before), ["adhoc", "nightly"]);
    assert_eq!(runs(&still), runs(&before));
    assert_eq!(runs(&after), ["adhoc", "later", "nightly"]);
    let nightly = &before.runs[1].receipts;
    assert_eq!(
        nightly
            .iter()
            .map(|r| (r.invocation.task.as_str(), r.succeeded, r.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("extract", true, "nightly-extract"),
            ("load", false, "nightly-load")
        ]
    );
    assert_eq!(nightly[1].attempts.len(), 1);
    assert_eq!(nightly[1].attempts[0].1, "accepted failure");
    // No route retains names or DATA bindings for these generic runs.
    assert!(after.partitions.is_empty() && after.edges.is_empty());
    assert_eq!(after.data_bindings, "not_retained");

    // A writable connection is refused, so the read cannot take a write lock.
    assert!(writer.read_workspace_catalog_source().is_err());
}

#[test]
fn workspace_source_refuses_rather_than_truncates() {
    let scratch = Scratch::new("catalog-workspace-bounds");
    let path = scratch.path().join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "catalog-workspace").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    // An empty deployment has no accepted run to describe.
    assert!(reader.read_workspace_catalog_source().is_err());
    for n in 0..MAX_WORKSPACE_RUNS {
        accept(&mut writer, &worker, &format!("run-{n:02}"), "task", true);
    }
    assert_eq!(
        reader.read_workspace_catalog_source().unwrap().runs.len(),
        MAX_WORKSPACE_RUNS
    );
    accept(&mut writer, &worker, "run-overflow", "task", true);
    assert!(reader.read_workspace_catalog_source().is_err());
}
