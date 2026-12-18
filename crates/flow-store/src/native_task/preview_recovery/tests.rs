use super::*;
use crate::{native_task::local_preview::MAX_ARTIFACT_BYTES, test_scratch::Scratch};
use flow_model::{
    identity::blob_digest,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use std::{collections::BTreeMap, fs};

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"preview recovery graph");
    Invocation {
        id: InvocationId {
            run: local_preview::RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: local_preview::output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn bundle(returned: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn claim(store: &mut SqliteTaskStore, task: &Invocation, worker: &str) -> Fence {
    store
        .claim(&task.id, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence
}

#[test]
fn configured_object_cut_activates_under_fresh_incarnation_and_fences_original_workers() {
    use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
    use flow_model::ordinary_object::{CodecId, ObjectCodec, ObjectPlan};

    #[derive(Clone, Copy, PartialEq)]
    enum Cut {
        Held,
        Settled,
        Queued,
    }
    for (codec, cut) in [CodecId::Json, CodecId::Pickle]
        .into_iter()
        .flat_map(|codec| [Cut::Held, Cut::Settled, Cut::Queued].map(|cut| (codec, cut)))
    {
        let scratch = Scratch::new("preview-recovery-placed");
        let source = scratch.path().join("source");
        let target = scratch.path().join("target");
        let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
        let deployment = store.deployment().clone();
        let expected = &deployment.incarnation;
        let mut invocation = task("load");
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "load".into(),
                ObjectCodec {
                    id: codec,
                    version: 1,
                    max_bytes: 1024,
                    module: None,
                },
            )]),
        };
        invocation.output_contract = objects.digest();
        let (_, workers) = store
            .configure_local_object_placement(
                &[PreviewSubmission {
                    invocation: &invocation,
                    predecessors: &[],
                    retry: None,
                }],
                &BTreeMap::from([(
                    "load".into(),
                    TaskPlacement {
                        runtime: None,
                        task: "load".into(),
                        capabilities: Default::default(),
                    },
                )]),
                None,
                &PolicySnapshot {
                    tasks: ["load".into()].into(),
                    workers: BTreeMap::from([(
                        "runner".into(),
                        WorkerFacts {
                            slot: "runner".into(),
                            supported: [DefinitionRevision {
                                task: "load".into(),
                                revision: invocation.definition.clone(),
                            }]
                            .into(),
                            ..WorkerFacts::default()
                        },
                    )]),
                    ..PolicySnapshot::default()
                },
                &objects,
                None,
            )
            .unwrap();
        let original = &workers["runner"];
        if cut == Cut::Held {
            claim(&mut store, &invocation, original);
            assert!(store.deactivate_local_preview(expected).is_err());
            assert_eq!(
                store.cancel(&invocation.id).unwrap(),
                Cancellation::HeldForRecovery
            );
            assert!(store.deactivate_local_preview(expected).is_err());
            store.deactivate().unwrap();
            assert!(SqliteTaskStore::copy_local_preview(&source, &target, expected, None).is_err());
            assert!(!target.exists());
            continue;
        }
        let receipt = (cut == Cut::Settled).then(|| {
            let fence = claim(&mut store, &invocation, original);
            assert!(store.deactivate_local_preview(expected).is_err());
            let completion = Completion {
                commit: format!("local:{}", fence.attempt),
                fence,
                status: OutcomeStatus::Failed,
                outcome: local_preview::failed_outcome(),
            };
            (store.complete(&completion).unwrap(), completion)
        });
        assert_eq!(
            store.deactivate_local_preview(expected).unwrap(),
            deployment
        );
        assert!(SqliteTaskStore::restore_inactive(&source, &target).is_err());
        SqliteTaskStore::copy_local_preview(&source, &target, expected, None).unwrap();
        let mut copy = SqliteTaskStore::open(&target).unwrap();
        if let Some((receipt, completion)) = &receipt {
            assert_eq!(
                copy.lookup(&completion.commit).unwrap().as_ref(),
                Some(receipt)
            );
        }
        assert!(copy.activate_restored().is_err());
        assert!(matches!(
            copy.register_worker("fresh"),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            copy.claim(&invocation.id, original, MAX_LEASE_MS),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(copy.activate_local_preview_restore("stale", None).is_err());

        // Deliberate activation installs a fresh, never-recorded incarnation.
        let fresh = copy.activate_local_preview_restore(expected, None).unwrap();
        assert_eq!(fresh.namespace, deployment.namespace);
        assert_ne!(fresh.incarnation, deployment.incarnation);
        assert!(copy.activate_local_preview_restore(expected, None).is_err());
        // The handle that activated keeps the old identity and stays fenced.
        assert!(matches!(
            copy.claim(&invocation.id, original, MAX_LEASE_MS),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        let mut activated = SqliteTaskStore::open(&target).unwrap();
        assert_eq!(activated.deployment(), &fresh);
        assert_eq!(
            activated.local_preview_recovery_status().unwrap(),
            (fresh.clone(), true)
        );
        let (history, registered): (i64, String) = activated
            .conn
            .query_row(
                "SELECT (SELECT count(*) FROM deployment_history),
                        (SELECT deployment FROM worker WHERE incarnation = ?1)",
                [original],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((history, registered.as_str()), (2, expected.as_str()));
        if let Some((receipt, completion)) = &receipt {
            assert_eq!(
                activated.lookup(&completion.commit).unwrap().as_ref(),
                Some(receipt)
            );
        } else {
            // An original worker that might survive can never claim here.
            assert!(matches!(
                activated.claim(&invocation.id, original, MAX_LEASE_MS),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
        }
        let worker = activated.register_worker("fresh").unwrap();
        assert_ne!(&worker, original);
        // The fenced source never regains authority.
        assert!(matches!(
            store.claim(&invocation.id, original, MAX_LEASE_MS),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert_eq!(
            SqliteTaskStore::open_read_only(&source)
                .unwrap()
                .local_preview_recovery_status()
                .unwrap(),
            (deployment.clone(), false)
        );
    }
}

#[test]
fn scalar_copy_preserves_retry_schedule_receipt_and_hold_and_fences_old_authority() {
    let scratch = Scratch::new("preview-recovery-scalar");
    let source = scratch.path().join("source");
    let target = scratch.path().join("target");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let old = store.deployment().clone();
    assert!(store.local_preview_recovery_status().is_err());
    let root = task("root");
    let retry = task("retry");
    let running = task("running");
    let keys = [root.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &retry,
            predecessors: &keys,
            retry: Some(RetryPolicy::fixed(60_000)),
        },
        PreviewSubmission {
            invocation: &running,
            predecessors: &keys,
            retry: None,
        },
    ];
    store.submit_local_preview_plan(&plan).unwrap();
    assert!(store.deactivate_local_preview("wrong").is_err());
    assert_eq!(
        store.local_preview_recovery_status().unwrap(),
        (old.clone(), true)
    );
    assert!(SqliteTaskStore::copy_local_preview(&source, &target, &old.incarnation, None).is_err());
    assert!(!target.exists());

    let worker = store.register_worker("worker").unwrap();
    let value = bundle(ReturnValue::Bool(false));
    let root_result = Completion {
        fence: claim(&mut store, &root, &worker),
        commit: "root-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    let receipt = store.complete_bundle(&root_result, &value).unwrap();
    let classified = claim(&mut store, &retry, &worker);
    assert!(store.record_preview_retry(&classified).unwrap());
    let late = Completion {
        fence: claim(&mut store, &running, &worker),
        commit: "late-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    let retry_at =
        |store: &SqliteTaskStore| match store.local_preview_snapshot().unwrap().remove(0).state {
            TaskState::RetryWaiting { eligible_at_ms } => eligible_at_ms,
            _ => panic!("missing retry schedule"),
        };
    let retry_at_source = retry_at(&store);
    assert_eq!(
        store.deactivate_local_preview(&old.incarnation).unwrap(),
        old
    );
    assert_eq!(
        store.local_preview_recovery_status().unwrap(),
        (old.clone(), false)
    );
    assert!(store.complete_bundle(&late, &value).is_err());

    // An existing file or SQLite sidecar must never be overwritten/adopted.
    fs::write(&target, b"sentinel").unwrap();
    assert!(SqliteTaskStore::copy_local_preview(&source, &target, &old.incarnation, None).is_err());
    assert_eq!(fs::read(&target).unwrap(), b"sentinel");
    fs::remove_file(&target).unwrap();
    let sidecar = scratch.path().join("target-wal");
    fs::write(&sidecar, b"sentinel").unwrap();
    assert!(SqliteTaskStore::copy_local_preview(&source, &target, &old.incarnation, None).is_err());
    assert!(!target.exists());
    fs::remove_file(sidecar).unwrap();

    assert!(SqliteTaskStore::copy_local_preview(&source, &target, "wrong", None).is_err());
    assert_eq!(
        SqliteTaskStore::copy_local_preview(&source, &target, &old.incarnation, None).unwrap(),
        old
    );
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    copy.validate_local_preview_restore(&old.incarnation, None)
        .unwrap();
    copy.conn.execute("DELETE FROM outcome_outbox", []).unwrap();
    assert!(matches!(
        copy.activate_local_preview_restore(&old.incarnation, None),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        copy.register_worker("must-not-activate"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    copy.conn
        .execute(
            "INSERT INTO outcome_outbox (commit_id) VALUES ('root-commit')",
            [],
        )
        .unwrap();
    let active = copy
        .activate_local_preview_restore(&old.incarnation, None)
        .unwrap();
    assert_ne!(active, old);
    assert!(copy.local_preview_recovery_status().is_err());
    assert!(
        copy.activate_local_preview_restore(&old.incarnation, None)
            .is_err()
    );
    let mut reopened = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        reopened.local_preview_recovery_status().unwrap(),
        (active, true)
    );
    assert!(reopened.verify_local_preview_plan(&plan).is_ok());
    assert_eq!(retry_at(&reopened), retry_at_source);
    assert_eq!(reopened.lookup(&root_result.commit).unwrap(), Some(receipt));
    assert_eq!(
        reopened
            .complete_bundle(&root_result, &value)
            .unwrap()
            .completion,
        root_result
    );
    assert!(reopened.complete_bundle(&late, &value).is_err());
    assert!(reopened.claim(&running.id, &worker, MAX_LEASE_MS).is_err());
    assert_eq!(
        reopened.recover_expired(&running.id).unwrap(),
        Recovery::Held
    );
    assert_eq!(store.local_preview_recovery_status().unwrap(), (old, false));
}

#[test]
fn linked_copy_verifies_accepted_and_inherited_bytes_and_rechecks_activation() {
    use local_preview::{PreviewRerun, PreviewRerunTask, PreviewRetained};
    let scratch = Scratch::new("preview-recovery-linked");
    let source = scratch.path().join("source");
    let target = scratch.path().join("target");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let old = store.deployment().incarnation.clone();
    let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let installed = |bytes: &[u8]| cas.install(bytes, MAX_ARTIFACT_BYTES, deadline).unwrap();
    let inherited = installed(b"control-only predecessor");
    let accepted = installed(b"accepted bytes");
    let historical = ArtifactRef::local(NAMESPACE, &blob_digest(b"not installed"), 13).unwrap();
    let evidence = |commit: &str, reference: &ArtifactRef| PreviewRetained {
        commit: commit.into(),
        outcome: bundle(ReturnValue::Artifact(reference.clone())).outcome_digest(),
        value: reference.to_value(),
    };
    let link = PreviewRerun {
        parent: Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "parent".into(),
        },
        parent_revision: blob_digest(b"parent plan"),
        tasks: vec![PreviewRerunTask {
            name: "child".into(),
            source_inputs: blob_digest(b"no keyword bindings"),
            predecessors: vec![],
            retry: None,
            retained: BTreeMap::from([("control".into(), evidence("control-only", &inherited))]),
        }],
        repair: None,
        artifacts: true,
        recomputed: BTreeMap::from([("child".into(), evidence("historical-child", &historical))]),
        asset_selection: None,
        objects: None,
        supplied_inputs: None,
        named_input: None,
    };
    store.submit_local_preview_rerun(&link).unwrap();
    let child = link.invocations().unwrap().remove(0);
    let worker = store.register_worker("worker").unwrap();
    let value = bundle(ReturnValue::Artifact(accepted.clone()));
    let result = Completion {
        fence: claim(&mut store, &child, &worker),
        commit: "new-child".into(),
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    store
        .complete_local_bundle(&result, &value, &cas, MAX_ARTIFACT_BYTES, deadline)
        .unwrap();
    let path = |reference: &ArtifactRef| {
        scratch
            .path()
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap())
    };
    let hidden = scratch.path().join("hidden");
    fs::rename(path(&inherited), &hidden).unwrap();
    store.deactivate_local_preview(&old).unwrap();
    for artifacts in [None, Some(&cas)] {
        assert!(matches!(
            SqliteTaskStore::copy_local_preview(&source, &target, &old, artifacts),
            Err(CommandError::Artifact(_))
        ));
        assert!(!target.exists());
    }
    // The accepted return is still available. Deleting just the link must not
    // hide the missing inherited bytes by turning this into an ordinary graph.
    store
        .conn
        .execute("DELETE FROM preview_rerun_link", [])
        .unwrap();
    assert!(matches!(
        store.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.local_preview_recovery_status(),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::copy_local_preview(&source, &target, &old, Some(&cas)),
        Err(CommandError::Format)
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.validate_local_preview_restore(&old, Some(&cas)),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        store.activate_local_preview_restore(&old, Some(&cas)),
        Err(CommandError::Format)
    ));
    assert_eq!(
        store
            .conn
            .query_row("SELECT incarnation, active FROM deployment", [], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })
            .unwrap(),
        (old.clone(), false)
    );
    store
        .conn
        .execute(
            "INSERT INTO preview_rerun_link (singleton, plan) VALUES (1, ?1)",
            [serde_json::to_vec(&link).unwrap()],
        )
        .unwrap();
    fs::rename(&hidden, path(&inherited)).unwrap();
    SqliteTaskStore::copy_local_preview(&source, &target, &old, Some(&cas)).unwrap();
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    copy.validate_local_preview_restore(&old, Some(&cas))
        .unwrap();
    fs::rename(path(&accepted), &hidden).unwrap();
    assert!(matches!(
        copy.activate_local_preview_restore(&old, Some(&cas)),
        Err(CommandError::Artifact(_))
    ));
    assert!(!copy.local_preview_recovery_status().unwrap().1);
    fs::rename(&hidden, path(&accepted)).unwrap();
    copy.activate_local_preview_restore(&old, Some(&cas))
        .unwrap();
    let copy = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        copy.verify_local_preview_linked_resume(&link.parent_revision)
            .unwrap(),
        link
    );
    assert_eq!(copy.lookup_bundle(&result.commit).unwrap(), Some(value));
}

#[test]
fn recovery_rejects_missing_or_changed_owned_schema() {
    let scratch = Scratch::new("preview-recovery-schema");
    let a = task("a");
    let plan = [PreviewSubmission {
        invocation: &a,
        predecessors: &[],
        retry: None,
    }];
    for (name, ddl) in [
        ("missing-index", "DROP INDEX invocation_ready"),
        ("missing-trigger", "DROP TRIGGER accepted_outbox"),
        (
            "changed-trigger",
            "DROP TRIGGER accepted_outbox;
             CREATE TRIGGER accepted_outbox AFTER INSERT ON accepted BEGIN SELECT 1; END;",
        ),
    ] {
        let source = scratch.path().join(name);
        let target = scratch.path().join(format!("{name}-copy"));
        let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
        let old = store.deployment().incarnation.clone();
        store.submit_local_preview_plan(&plan).unwrap();
        store.deactivate_local_preview(&old).unwrap();
        store.validate_local_preview_restore(&old, None).unwrap();
        store.conn.execute_batch(ddl).unwrap();
        assert_eq!(
            store
                .conn
                .query_row("PRAGMA integrity_check(1)", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        assert!(
            matches!(
                SqliteTaskStore::copy_local_preview(&source, &target, &old, None),
                Err(CommandError::Format)
            ),
            "{name}"
        );
        assert!(!target.exists());
        assert!(
            matches!(
                store.validate_local_preview_restore(&old, None),
                Err(CommandError::Format)
            ),
            "{name}"
        );
        assert!(
            matches!(
                store.activate_local_preview_restore(&old, None),
                Err(CommandError::Format)
            ),
            "{name}"
        );
        assert!(matches!(
            store.register_worker("must-not-activate"),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    }
}

#[test]
fn malformed_graph_and_configured_store_refuse_before_effects() {
    let scratch = Scratch::new("preview-recovery-refusal");
    let source = scratch.path().join("source");
    let target = scratch.path().join("target");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let old = store.deployment().incarnation.clone();
    let a = task("a");
    let b = task("b");
    store
        .submit_local_preview_plan(&[
            PreviewSubmission {
                invocation: &a,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &b,
                predecessors: &["a".into()],
                retry: None,
            },
        ])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE invocation SET predecessors = '[\"b\"]' WHERE task = 'a'",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.deactivate_local_preview(&old),
        Err(CommandError::Format)
    ));
    require_active(&store.conn, store.deployment()).unwrap();
    store.deactivate().unwrap();
    assert!(SqliteTaskStore::copy_local_preview(&source, &target, &old, None).is_err());
    assert!(!target.exists());
    assert!(store.activate_local_preview_restore(&old, None).is_err());

    let source = scratch.path().join("configured");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let old = store.deployment().incarnation.clone();
    let plan = [PreviewSubmission {
        invocation: &a,
        predecessors: &[],
        retry: None,
    }];
    let bindings = BTreeMap::from([(
        "a".into(),
        TaskPlacement {
            runtime: None,
            task: "a".into(),
            capabilities: Default::default(),
        },
    )]);
    let policy = PolicySnapshot {
        tasks: ["a".into()].into(),
        workers: BTreeMap::from([(
            "runner".into(),
            flow_core::worker_policy::WorkerFacts {
                slot: "runner".into(),
                supported: [flow_core::worker_policy::DefinitionRevision {
                    task: "a".into(),
                    revision: a.definition.clone(),
                }]
                .into(),
                ..Default::default()
            },
        )]),
        ..Default::default()
    };
    let (_, workers) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let worker = workers["runner"].clone();
    let deployment = store.deployment().clone();
    // A configured scalar cut whose task was never dispatched is restorable.
    assert_eq!(
        store.local_preview_recovery_status().unwrap(),
        (deployment.clone(), true)
    );
    assert!(matches!(
        SqliteTaskStore::copy_local_preview(&source, &target, &old, None),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert_eq!(store.deactivate_local_preview(&old).unwrap(), deployment);
    SqliteTaskStore::copy_local_preview(&source, &target, &old, None).unwrap();
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        copy.local_preview_recovery_status().unwrap(),
        (deployment.clone(), false)
    );
    assert_eq!(
        copy.validate_local_preview_restore(&old, None).unwrap(),
        deployment
    );
    assert!(matches!(
        copy.claim(&a.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let fresh = copy.activate_local_preview_restore(&old, None).unwrap();
    assert_ne!(fresh.incarnation, old);
    assert!(copy.activate_local_preview_restore(&old, None).is_err());
    let mut activated = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        activated.local_preview_recovery_status().unwrap(),
        (fresh.clone(), true)
    );
    // The original registration is history only on the activated copy.
    assert!(matches!(
        activated.claim(&a.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.claim(&a.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    // A configured graph with an unresolved claim is not a settled cut.
    let live = scratch.path().join("configured-live");
    let mut store = SqliteTaskStore::initialize(&live, NAMESPACE).unwrap();
    let old = store.deployment().incarnation.clone();
    let (_, workers) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let worker = workers["runner"].clone();
    claim(&mut store, &a, &worker);
    assert!(store.deactivate_local_preview(&old).is_err());
    require_active(&store.conn, store.deployment()).unwrap();
}

/// Probe for the installed restore-activation journey on SQLite. The fixture
/// passes the fenced source, the activated copy, the original deployment, its
/// registered worker incarnations and one queued, never-dispatched task.
#[test]
#[ignore = "probe for the installed SQLite restore-activation fixture"]
fn activated_sqlite_copy_refuses_original_workers() {
    let var = |name| std::env::var(name).unwrap();
    let source = PathBuf::from(var("RUSTFLOW_TEST_I_SOURCE"));
    let target = PathBuf::from(var("RUSTFLOW_TEST_I_TARGET"));
    let original: Deployment = serde_json::from_str(&var("RUSTFLOW_TEST_I_ORIGINAL")).unwrap();
    let workers: Vec<String> = serde_json::from_str(&var("RUSTFLOW_TEST_I_WORKERS")).unwrap();
    let queued: InvocationId = serde_json::from_str(&var("RUSTFLOW_TEST_I_QUEUED")).unwrap();
    assert!(!workers.is_empty());

    let mut activated = SqliteTaskStore::open(&target).unwrap();
    let fresh = activated.deployment().clone();
    assert_eq!(fresh.namespace, original.namespace);
    assert_ne!(fresh.incarnation, original.incarnation);
    assert_eq!(
        activated.local_preview_recovery_status().unwrap(),
        (fresh.clone(), true)
    );
    for worker in &workers {
        // A surviving original worker presents its registration to the copy.
        let claim = activated.claim(&queued, worker, MAX_LEASE_MS);
        assert!(
            matches!(claim, Err(CommandError::Rejected(Rejection::Stale))),
            "original worker {worker} claim on the activated copy: {claim:?}"
        );
    }
    // The fenced source never regains authority for the same workers.
    let mut fenced = SqliteTaskStore::open(&source).unwrap();
    assert_eq!(fenced.deployment(), &original);
    for worker in &workers {
        let claim = fenced.claim(&queued, worker, MAX_LEASE_MS);
        assert!(
            matches!(claim, Err(CommandError::Rejected(Rejection::Inactive))),
            "original worker {worker} claim on the fenced source: {claim:?}"
        );
    }
    assert!(matches!(
        fenced.register_worker("probe"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        activated.local_preview_recovery_status().unwrap(),
        (fresh.clone(), true)
    );
    println!(
        "Original workers refused on activated SQLite copy: copy claim=Stale \
         source claim=Inactive register=Inactive; original={} target={} workers={} queued={}",
        original.incarnation,
        fresh.incarnation,
        workers.len(),
        queued.task,
    );
}

/// A backup taken while a checkpoint continuation waits restores inactive,
/// validates, and activates under a new incarnation. The ended writer keeps
/// its original fence as history; the continuation is claimed afresh by a
/// worker of the new incarnation and runs exactly once.
#[test]
fn waiting_checkpoint_cut_activates_and_refences_its_continuation() {
    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    let scratch = Scratch::new("preview-recovery-waiting-checkpoint");
    let source = scratch.path().join("source");
    let target = scratch.path().join("target");
    let again = scratch.path().join("again");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let old = store.deployment().clone();
    let root = task("root");
    let independent = task("independent");
    let child = task("child");
    let keys = [root.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &independent,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &keys,
            retry: None,
        },
    ];
    store.submit_local_preview_plan(&plan).unwrap();
    let original = store.register_worker("original").unwrap();
    let writer = claim(&mut store, &root, &original);
    let value = bundle(ReturnValue::Bool(false));
    let fence = claim(&mut store, &independent, &original);
    let side = Completion {
        commit: format!("local:{}", fence.attempt),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    store.complete_bundle(&side, &value).unwrap();
    let ack = store
        .defer_ordinary_preview(&writer, 1_500, CHECKPOINT)
        .unwrap();
    assert_eq!(ack.writer, writer);

    // Waiting (not yet due): status, fence and an inactive staged copy.
    assert_eq!(
        store.local_preview_recovery_status().unwrap(),
        (old.clone(), true)
    );
    assert_eq!(
        store.deactivate_local_preview(&old.incarnation).unwrap(),
        old
    );
    let staged =
        SqliteTaskStore::copy_local_preview(&source, &target, &old.incarnation, None).unwrap();
    assert_ne!(staged.incarnation, old.incarnation);
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        copy.validate_local_preview_restore(&staged.incarnation, None)
            .unwrap(),
        staged
    );
    assert!(
        copy.validate_local_preview_restore(&old.incarnation, None)
            .is_err()
    );
    assert!(matches!(
        copy.claim_deferred_ordinary_preview(&root.id, &original, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert!(
        copy.activate_local_preview_restore(&old.incarnation, None)
            .is_err()
    );
    let active = copy
        .activate_local_preview_restore(&staged.incarnation, None)
        .unwrap();
    assert!(active != old && active != staged);
    // Activation did not hold the waiting continuation.
    let held: bool = copy
        .conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM invocation WHERE state = 'held')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!held);

    let mut copy = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(copy.deployment(), &active);
    // The ended writer stays attributed to the incarnation that admitted it.
    let retained = copy.lookup_ordinary_deferral(&root.id).unwrap().unwrap();
    assert_eq!(retained, ack);
    assert_eq!(retained.writer.deployment, old);
    // No old fencing identity regains authority on the activated copy.
    assert!(matches!(
        copy.defer_ordinary_preview(&writer, 1_500, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        copy.claim_deferred_ordinary_preview(&root.id, &original, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let fresh = copy.register_worker("fresh").unwrap();
    let stop = std::time::Instant::now() + Duration::from_secs(10);
    let (continuation, bytes) = loop {
        if let Some(claimed) = copy
            .claim_deferred_ordinary_preview(&root.id, &fresh, MAX_LEASE_MS)
            .unwrap()
        {
            break claimed;
        }
        assert!(std::time::Instant::now() < stop, "continuation never due");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(continuation.fence.epoch, 2);
    assert_eq!(continuation.fence.deployment, active);
    assert_ne!(continuation.fence.attempt, writer.attempt);
    let answer = bundle(ReturnValue::Integer(42));
    copy.complete_bundle(
        &Completion {
            fence: continuation.fence.clone(),
            commit: format!("local:{}", continuation.fence.attempt),
            status: OutcomeStatus::Succeeded,
            outcome: answer.outcome_digest(),
        },
        &answer,
    )
    .unwrap();
    assert!(
        copy.claim_deferred_ordinary_preview(&root.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let fence = claim(&mut copy, &child, &fresh);
    let done = Completion {
        commit: format!("local:{}", fence.attempt),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    copy.complete_bundle(&done, &value).unwrap();
    // The settled, activated copy can be fenced and restored again; the copy
    // keeps the current identity and activates under another fresh one.
    assert_eq!(
        copy.deactivate_local_preview(&active.incarnation).unwrap(),
        active
    );
    assert_eq!(
        SqliteTaskStore::copy_local_preview(&target, &again, &active.incarnation, None).unwrap(),
        active
    );
    let mut second = SqliteTaskStore::open(&again).unwrap();
    let last = second
        .activate_local_preview_restore(&active.incarnation, None)
        .unwrap();
    assert!(last != active && last != old && last != staged);
    let second = SqliteTaskStore::open(&again).unwrap();
    assert_eq!(
        second.lookup_ordinary_deferral(&root.id).unwrap().unwrap(),
        ack
    );
    let attempts: Vec<(i64, String)> = second
        .conn
        .prepare("SELECT epoch, deployment FROM attempt WHERE task = 'root' ORDER BY epoch")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        attempts,
        [
            (1, old.incarnation.clone()),
            (2, active.incarnation.clone())
        ]
    );
    // The fenced source is unchanged and still inactive.
    assert_eq!(store.local_preview_recovery_status().unwrap(), (old, false));
}
