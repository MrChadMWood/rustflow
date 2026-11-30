use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding, StableKey,
        WriteScope, WriteSet,
    },
};

fn declaration(operation: &str, inputs: &[&str], target: &str) -> ProtectedAdmission {
    declaration_in("workspace", operation, inputs, target)
}

fn declaration_in(
    namespace: &str,
    operation: &str,
    inputs: &[&str],
    target: &str,
) -> ProtectedAdmission {
    let key = |s| StableKey::new(s).unwrap();
    let namespace = key(namespace);
    let apps: Vec<_> = inputs
        .iter()
        .map(|id| ApplicationBinding {
            namespace: namespace.clone(),
            consumer: key("loader"),
            processing_generation: std::num::NonZeroU64::MIN,
            input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, id).unwrap(),
        })
        .collect();
    ProtectedAdmission::new(
        OperationBinding {
            namespace: namespace.clone(),
            operation: key(operation),
        },
        &apps,
        WriteSet::new(namespace, &[WriteScope::Resource(key(target))]).unwrap(),
    )
    .unwrap()
}

fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "load".into(),
        },
        definition: blob_digest(run.as_bytes()),
        inputs: blob_digest(run.as_bytes()),
        output_contract: blob_digest(b"result"),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
fn protected_materialized_submission_requires_the_complete_contract_and_writes() {
    use flow_model::result_bundle::{EmptyOutputSlot, MaterializedOutputContract};
    let scratch = Scratch::new("protected-output-pins");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("source"), "workspace").unwrap();
    let slot = |hex: &str, asset: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", hex.repeat(64)),
        binding: format!("asset_binding:sha256:{}", hex.repeat(64)),
        asset: asset.into(),
    };
    let a = slot("a", "left");
    let partial = MaterializedOutputContract::new(vec![a.clone()]).unwrap();
    let full = MaterializedOutputContract::new(vec![a, slot("b", "right")]).unwrap();
    let base = declaration("produce-pair", &[], "unused");
    let admission = |contract: &MaterializedOutputContract| {
        ProtectedAdmission::new(
            base.operation().clone(),
            base.applications(),
            contract.writes("workspace").unwrap(),
        )
        .unwrap()
    };
    let mut task = invocation("pair");
    task.output_contract = full.digest();
    for (contract, protection) in [
        (&full, admission(&partial)),
        (&partial, admission(&partial)),
    ] {
        assert!(matches!(
            store.submit_protected_materialized_outputs(&task, contract, &protection),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let protection = admission(&full);
    store
        .submit_protected_materialized_outputs(&task, &full, &protection)
        .unwrap();
    store
        .submit_protected_materialized_outputs(&task, &full, &protection)
        .unwrap();
    assert!(matches!(
        store.submit_protected(&task, &protection),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.submit_materialized_outputs(&task, &full),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.ready(None, 1).unwrap().ready.is_empty());
}

#[test]
fn full_size_protected_binding_can_be_admitted() {
    let scratch = Scratch::new("protected-max");
    let namespace = "n".repeat(128);
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("source"), &namespace).unwrap();
    let inputs: Vec<_> = (0..MAX_APPLICATIONS).map(|i| i.to_string()).collect();
    let inputs: Vec<_> = inputs.iter().map(String::as_str).collect();
    let admission = declaration_in(&namespace, &"o".repeat(128), &inputs, "target");
    let task = invocation("max");
    store.submit_protected(&task, &admission).unwrap();
    let worker = store.register_worker("worker").unwrap();
    assert!(
        store
            .claim_protected(&task.id, &worker, 60_000, &admission)
            .unwrap()
            .is_some()
    );
}

#[test]
fn protected_keys_arbitrate_across_runs_and_survive_release_loss_and_restore() {
    let scratch = Scratch::new("protected-admission");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let a = invocation("a");
    let b = invocation("b");
    let one = declaration("o1", &["b1"], "first-target");
    let grouped = declaration("o2", &["b1", "b2"], "distinct-scope");
    store.submit_protected(&a, &one).unwrap();
    peer.submit_protected(&b, &grouped).unwrap();
    assert!(matches!(
        store.submit_scoped(&a, one.writes()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let worker = store.register_worker("worker").unwrap();
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(store.claim(&a.id, &worker, 60_000).unwrap().is_none());
    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_protected AFTER INSERT ON protected_key WHEN NEW.kind = 'application' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.claim_protected(&a.id, &worker, 60_000, &one),
        Err(CommandError::Sqlite(_))
    ));
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_protected")
        .unwrap();
    let leaked: i64 = peer.conn.query_row("SELECT (SELECT count(*) FROM attempt) + (SELECT count(*) FROM write_reservation) + (SELECT count(*) FROM protected_key)", [], |r| r.get(0)).unwrap();
    assert_eq!(leaked, 0);
    let gate = std::sync::Barrier::new(2);
    let (left, right) = std::thread::scope(|threads| {
        let right = threads.spawn(|| {
            gate.wait();
            peer.claim_protected(&b.id, &worker, 60_000, &grouped)
                .unwrap()
        });
        gate.wait();
        (
            store.claim_protected(&a.id, &worker, 60_000, &one).unwrap(),
            right.join().unwrap(),
        )
    });
    let (win, lost, binding, operation) = match (left, right) {
        (Some(win), None) => (win, b, grouped, "o1"),
        (None, Some(win)) => (win, a, one, "o2"),
        _ => panic!("expected one winner across exact input overlap"),
    };
    assert_eq!(win.fence.epoch, 1);
    let done = Completion {
        fence: win.fence.clone(),
        commit: "done".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"done"),
    };
    store.complete(&done).unwrap();
    assert!(
        peer.claim_protected(&lost.id, &worker, 60_000, &binding)
            .unwrap()
            .is_none()
    );
    let repeat = invocation("repeat-operation");
    let repeat_binding = declaration(operation, &[], "unrelated-target");
    store.submit_protected(&repeat, &repeat_binding).unwrap();
    assert!(
        store
            .claim_protected(&repeat.id, &worker, 60_000, &repeat_binding)
            .unwrap()
            .is_none()
    );

    for (run, inputs, expected) in [
        ("seed", &["seed-input"][..], true),
        ("regroup", &["seed-input", "other-input"][..], false),
        ("other-only", &["other-input"][..], true),
    ] {
        let inv = invocation(run);
        let admission = declaration(run, inputs, "regroup-target");
        store.submit_protected(&inv, &admission).unwrap();
        let claimed = store
            .claim_protected(&inv.id, &worker, 60_000, &admission)
            .unwrap();
        assert_eq!(claimed.is_some(), expected);
        if let Some(admitted) = claimed {
            store
                .complete(&Completion {
                    fence: admitted.fence,
                    commit: run.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: blob_digest(b"done"),
                })
                .unwrap();
        }
    }

    let unrelated = invocation("unrelated");
    let independent = declaration("independent", &["b3"], "first-target");
    store.submit_protected(&unrelated, &independent).unwrap();
    let active = store
        .claim_protected(&unrelated.id, &worker, 60_000, &independent)
        .unwrap()
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&active.fence.attempt],
        )
        .unwrap();
    assert_eq!(
        store.recover_expired(&unrelated.id).unwrap(),
        Recovery::Held
    );
    let competing = invocation("competing-writer");
    store
        .submit_scoped(&competing, independent.writes())
        .unwrap();
    assert!(
        store
            .claim(&competing.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let copy = scratch.path().join("copy");
    store.deactivate().unwrap();
    store
        .conn
        .execute("UPDATE deployment SET namespace = 'other'", [])
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("wrong-namespace")),
        Err(CommandError::Format)
    ));
    store
        .conn
        .execute("UPDATE deployment SET namespace = 'workspace'", [])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE invocation SET protected_binding = ' ' || protected_binding WHERE run = 'a'",
            [],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("noncanonical")),
        Err(CommandError::Format)
    ));
    store
        .conn
        .execute(
            "UPDATE invocation SET protected_binding = trim(protected_binding) WHERE run = 'a'",
            [],
        )
        .unwrap();
    SqliteTaskStore::restore_inactive(&path, &copy)
        .unwrap()
        .activate_restored()
        .unwrap();
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    let replacement = restored.register_worker("replacement").unwrap();
    assert!(
        restored
            .claim(&competing.id, &replacement, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        restored
            .claim_protected(&lost.id, &replacement, 60_000, &binding)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        restored.recover_expired(&unrelated.id).unwrap(),
        Recovery::Held
    );
    store
        .conn
        .execute(
            "DELETE FROM protected_key WHERE attempt = ?1",
            [&active.fence.attempt],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("invalid")),
        Err(CommandError::Format)
    ));
}
