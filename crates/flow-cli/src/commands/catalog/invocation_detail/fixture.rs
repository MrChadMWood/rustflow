use flow_model::{
    identity,
    native_hold::{HoldDetails, StoppedAndAssessed},
    native_task::{
        Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::json;
use std::{
    ffi::OsString,
    fs::{self, DirBuilder, File},
    io::Read,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
};

struct Fixture {
    deployment: Deployment,
    scoped: InvocationId,
    waiting: InvocationId,
    unscoped_fence: Fence,
    completion: Completion,
    hold: HoldDetails,
}

fn initialize(db: &Path) -> Fixture {
    // No engine, CAS, project code, archive, or external destination is set up.
    let mut writer = SqliteTaskStore::initialize(db, "catalog-fixture").unwrap();
    let deployment = writer.deployment().clone();
    let worker = writer.register_worker("fixture-worker").unwrap();
    let invocation = |run: &str, task: &str| Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: identity::blob_digest(b"definition"),
        inputs: identity::blob_digest(b"inputs"),
        output_contract: identity::blob_digest(b"contract"),
        loss_policy: LossPolicy::Hold,
    };
    let scoped = invocation("run", "task");
    let mut waiting = invocation("run", "task");
    waiting.id.revision = "rev-next".into();
    let unscoped = invocation("run", "unscoped");
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(
        key("catalog-fixture"),
        &[
            WriteScope::Asset {
                asset: key("sales"),
                partition: Some(key("day")),
            },
            WriteScope::Resource(key("sink")),
        ],
    )
    .unwrap();
    writer.submit_scoped(&scoped, &writes).unwrap();
    let scoped_fence = writer
        .claim(&scoped.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let completion = Completion {
        fence: scoped_fence,
        commit: "failed-commit".into(),
        status: OutcomeStatus::Failed,
        outcome: identity::blob_digest(b"failure"),
    };
    writer.complete(&completion).unwrap();
    let hold = writer.inspect_hold(&scoped.id).unwrap().unwrap();
    writer.submit_scoped(&waiting, &writes).unwrap();
    assert!(
        writer
            .claim(&waiting.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    writer.submit(&unscoped).unwrap();
    let unscoped_fence = writer
        .claim(&unscoped.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(
        writer.cancel(&unscoped.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    Fixture {
        deployment,
        scoped: scoped.id,
        waiting: waiting.id,
        unscoped_fence,
        completion,
        hold,
    }
}

fn release(db: &Path, id: &InvocationId) {
    let mut writer = SqliteTaskStore::open(db).unwrap();
    let key = |value| StableKey::new(value).unwrap();
    writer
        .release_stopped_and_assessed(
            &StoppedAndAssessed {
                deployment: writer.deployment().clone(),
                hold: writer.inspect_hold(id).unwrap().unwrap(),
                actor: key("fixture-operator"),
                reason: key("assessed"),
                evidence: identity::blob_digest(b"fixture assessment"),
            },
            |_| true,
        )
        .unwrap();
}

#[test]
#[ignore = "explicit disposable SQLite source for static invocation browser verification"]
fn sqlite_invocation_browser_fixture() {
    let db = PathBuf::from(std::env::var_os("CATALOG_TEST_DB").unwrap());
    match std::env::var("CATALOG_TEST_INVOCATION_PHASE")
        .unwrap()
        .as_str()
    {
        "seed" => {
            let fixture = initialize(&db);
            println!(
                "CATALOG_FIXTURE_PINS {}",
                json!({
                    "namespace": fixture.deployment.namespace,
                    "incarnation": fixture.deployment.incarnation,
                    "attempt": fixture.completion.fence.attempt,
                    "epoch": fixture.completion.fence.epoch.to_string(),
                    "hold_generation": fixture.hold.summary.generation.to_string(),
                    "unscoped_attempt": fixture.unscoped_fence.attempt,
                    "unscoped_epoch": fixture.unscoped_fence.epoch.to_string(),
                }),
            );
        }
        "release" => release(
            &db,
            &InvocationId {
                run: "run".into(),
                revision: "rev".into(),
                task: "task".into(),
            },
        ),
        _ => panic!("unknown fixture phase"),
    }
}

#[test]
fn sqlite_engine_stopped_hold_and_acceptance() {
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root =
        std::env::temp_dir().join(format!("flow-catalog-invocation-{}", identity::hex(&nonce)));
    DirBuilder::new().mode(0o700).create(&root).unwrap();
    let scratch = Scratch(root);
    let db = scratch.0.join("native.sqlite");
    let wal = scratch.0.join("native.sqlite-wal");
    let Fixture {
        deployment,
        scoped,
        waiting,
        unscoped_fence,
        completion,
        hold,
    } = initialize(&db);
    let unscoped = &unscoped_fence.invocation;

    // Use the CLI route and global JSON flag, not the renderer directly.
    let argv = |id: &InvocationId| -> Vec<OsString> {
        vec![
            "catalog".into(),
            "invocation-sqlite".into(),
            db.as_os_str().into(),
            (&id.run).into(),
            (&id.revision).into(),
            (&id.task).into(),
            "--json".into(),
        ]
    };
    let query = |id: &InvocationId| {
        let args = crate::global_args::extract(argv(id));
        assert_eq!(args.json, 1);
        crate::commands::execute(&args.args).map(|output| {
            assert_eq!(
                output.success.outcomes,
                flow_model::command::no_domain_outcomes()
            );
            output.success.data
        })
    };
    // Check committed bytes for both read-only phases. SQLite may use sidecars
    // for WAL coordination; an absent WAL and an empty WAL both have no frames.
    let db_bytes = || {
        (
            fs::read(&db).unwrap(),
            if wal.exists() {
                fs::read(&wal).unwrap()
            } else {
                Vec::new()
            },
        )
    };
    let before = db_bytes();
    let accepted = json!({
        "commit": completion.commit,
        "status": "failed",
        "outcome_digest": completion.outcome,
        "namespace": deployment.namespace,
        "attempt_incarnation": deployment.incarnation,
        "attempt": completion.fence.attempt,
        "epoch": completion.fence.epoch.to_string(),
    });
    let detail = query(&scoped).unwrap();
    let captured = detail["captured_at"].as_u64().unwrap();
    assert!(captured > 0);
    assert_eq!(
        detail,
        json!({
            "invocation": scoped,
            "found": true,
            "captured_at": captured,
            "accepted": accepted,
            "recovery_hold": {
                "kind": "scoped",
                "attempt": completion.fence.attempt,
                "epoch": completion.fence.epoch.to_string(),
                "reservation_generation": hold.summary.generation.to_string(),
                "reason": {"kind": "accepted_failure", "commit": completion.commit},
                "namespace": deployment.namespace,
                "declared_write_scopes": [
                    {"kind": "asset", "asset": "sales", "partition": "day"},
                    {"kind": "resource", "name": "sink"},
                ],
            },
        })
    );
    let detail = query(unscoped).unwrap();
    assert_eq!(
        detail,
        json!({
            "invocation": unscoped, "found": true, "captured_at": detail["captured_at"],
            "accepted": null,
            "recovery_hold": {
                "kind": "unscoped", "attempt": unscoped_fence.attempt,
                "epoch": unscoped_fence.epoch.to_string(),
                "reason": {"kind": "cancelled_after_admission"},
            },
        })
    );
    let detail = query(&waiting).unwrap();
    assert_eq!(
        detail,
        json!({
            "invocation": waiting, "found": true, "captured_at": detail["captured_at"],
            "accepted": null, "recovery_hold": null,
        })
    );
    for missing in [
        InvocationId {
            run: "wrong-run".into(),
            ..scoped.clone()
        },
        InvocationId {
            revision: "wrong-revision".into(),
            ..scoped.clone()
        },
        InvocationId {
            task: "wrong-task".into(),
            ..scoped.clone()
        },
    ] {
        assert_eq!(
            query(&missing).unwrap(),
            json!({
                "invocation": missing, "found": false, "captured_at": null, "accepted": null, "recovery_hold": null,
            })
        );
    }
    for invalid in [
        &argv(&scoped)[..5], // omitted task
        &argv(&InvocationId {
            task: "*".into(),
            ..scoped.clone()
        })[..6],
    ] {
        assert_eq!(
            crate::commands::execute(invalid).err().unwrap().0,
            "INVALID_ARGUMENTS"
        );
    }
    assert_eq!(db_bytes(), before);

    // Only the fixture's existing trusted writer may make the release.
    release(&db, &scoped);
    let before = db_bytes();
    let released = query(&scoped).unwrap();
    assert_eq!(
        released,
        json!({
            "invocation": scoped, "found": true, "captured_at": released["captured_at"],
            "accepted": accepted, "recovery_hold": null,
        })
    );
    assert_eq!(db_bytes(), before);

    let mut writer = SqliteTaskStore::open(&db).unwrap();
    writer.deactivate().unwrap();
    drop(writer);
    assert_eq!(query(&scoped).unwrap_err().0, "CATALOG_SOURCE_FAILED");
    fs::remove_file(&db).unwrap();
    assert_eq!(query(&scoped).unwrap_err().0, "CATALOG_SOURCE_FAILED");
    assert!(!db.exists());
}
