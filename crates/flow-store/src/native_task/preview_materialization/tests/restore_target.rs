use super::*;

fn command(admission: Admission, bundle: &ResultBundle) -> Completion {
    Completion {
        fence: admission.fence,
        commit: "producer-success".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    }
}

#[test]
fn restore_target_reads_verified_metadata_without_cas_and_rejects_corruption() {
    let scratch = Scratch::new("preview-materialization-restore-target");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = plan();
    assert!(
        reader
            .preview_materialization_restore_target(ASSET)
            .is_err()
    );
    store.submit_preview_materialization(&plan).unwrap();
    assert!(
        reader
            .preview_materialization_restore_target(ASSET)
            .is_err()
    );
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert!(
        reader
            .preview_materialization_restore_target(ASSET)
            .is_err()
    );

    let cas = storage(&scratch);
    let reference = cas
        .install(
            [b'x'; MAX_ARTIFACT_BYTES as usize].as_slice(),
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
        .unwrap();
    let bundle = plan.bundle(reference.clone()).unwrap();
    let completion = command(admission, &bundle);
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();

    let target = || reader.preview_materialization_restore_target(ASSET);
    assert_eq!(
        target().unwrap(),
        ("producer".into(), completion.commit.clone(), reference)
    );
    assert!(
        reader
            .preview_materialization_restore_target(SIBLING)
            .is_err()
    );
    assert!(
        reader
            .preview_materialization_restore_target("not an asset")
            .is_err()
    );

    let reserve = |released: bool| {
        store
            .conn
            .execute("UPDATE write_reservation SET released = ?1", [released])
            .unwrap()
    };
    reserve(false);
    assert!(matches!(target(), Err(CommandError::Format)));
    reserve(true);
    let set_outcome = |outcome: &str| {
        store
            .conn
            .execute("UPDATE accepted SET digest = ?1", [outcome])
            .unwrap()
    };
    set_outcome(&blob_digest(b"different accepted digest"));
    assert!(matches!(target(), Err(CommandError::Format)));
    set_outcome(&completion.outcome);
    assert!(target().is_ok());
    store
        .conn
        .execute("DELETE FROM outcome_outbox", [])
        .unwrap();
    assert!(matches!(target(), Err(CommandError::Format)));
}

#[test]
fn restore_target_requires_the_exact_binding_of_every_sibling() {
    let scratch = Scratch::new("preview-materialization-restore-batch");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(
        reader.preview_materialization_restore_target(ASSET),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let cas = storage(&scratch);
    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = command(admission, &bundle);
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();

    for (asset, reference) in refs {
        assert_eq!(
            reader
                .preview_materialization_restore_target(&asset)
                .unwrap(),
            ("producer".into(), completion.commit.clone(), reference)
        );
    }
    assert!(
        reader
            .preview_materialization_restore_target(UNSELECTED)
            .is_err()
    );

    // Keep the requested output untouched and the accepted digest consistent
    // with valid encoded bytes, but cross the sibling's exact producer binding.
    let sibling = &plan
        .materialized_records(&completion.commit, &bundle)
        .unwrap()[SIBLING];
    let mut outputs = bundle.materialized_outputs().unwrap().to_vec();
    outputs
        .iter_mut()
        .find(|output| output.coordinate == sibling.coordinate)
        .unwrap()
        .binding =
        PreviewMaterialization::slot("other-producer", &plan.invocation.id.revision, SIBLING)
            .unwrap()
            .binding;
    let crossed = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks: vec![],
        },
    )
    .unwrap();
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1, bundle = ?2",
            params![crossed.outcome_digest(), crossed.canonical_bytes()],
        )
        .unwrap();
    assert!(matches!(
        reader.preview_materialization_restore_target(ASSET),
        Err(CommandError::Format)
    ));
}

#[test]
fn restore_target_refuses_unsupported_accepted_shapes() {
    for shape in ["dag", "subset", "mixed", "completed_empty"] {
        let scratch = Scratch::new("preview-materialization-restore-sibling");
        let path = scratch.path().join("native");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let revision = blob_digest(b"revision");
        let plan = match shape {
            "dag" => plan(),
            "subset" => subset_plan(&[ASSET, SIBLING], ASSET).unwrap(),
            "mixed" => PreviewMaterialization::new_mixed(
                "producer",
                &revision,
                &[ASSET.into(), SIBLING.into()],
                SIBLING,
            )
            .unwrap(),
            "completed_empty" => {
                PreviewMaterialization::new_completed_empty("producer", &revision, ASSET).unwrap()
            }
            _ => unreachable!(),
        };
        if shape == "dag" {
            store
                .submit_preview_materialization_dag(
                    &plan,
                    &[("follower".into(), vec!["producer".into()])],
                )
                .unwrap();
        } else {
            store.submit_preview_materialization(&plan).unwrap();
        }
        let worker = store.register_worker("worker").unwrap();
        let admission = store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        let cas = storage(&scratch);
        let refs = batch_refs(&cas);
        let bundle = match shape {
            "mixed" => plan.mixed_bundle(refs[ASSET].clone()).unwrap(),
            "completed_empty" => plan.completed_empty_bundle().unwrap(),
            _ => plan.bundle(refs[ASSET].clone()).unwrap(),
        };
        let completion = command(admission, &bundle);
        match shape {
            "completed_empty" => store.complete_empty_outputs(&completion, &bundle).unwrap(),
            "mixed" => store
                .complete_preview_mixed(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
                .unwrap(),
            _ => store
                .complete_local_materializations(
                    &completion,
                    &bundle,
                    &cas,
                    MAX_ARTIFACT_BYTES,
                    deadline(),
                )
                .unwrap(),
        };
        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        assert_eq!(
            reader
                .inspect_preview_materialization(ASSET)
                .unwrap()
                .status,
            "succeeded",
            "{shape}"
        );
        assert!(
            matches!(
                reader.preview_materialization_restore_target(ASSET),
                Err(CommandError::Rejected(Rejection::Conflict))
            ),
            "{shape}"
        );
        assert!(
            reader
                .preview_materialization_restore_target(SIBLING)
                .is_err(),
            "{shape}"
        );
    }
}

#[test]
fn restore_target_refuses_an_accepted_failure() {
    let scratch = Scratch::new("preview-materialization-restore-failed");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = plan();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    store
        .complete(&Completion {
            fence: admission.fence,
            commit: "producer-failure".into(),
            status: OutcomeStatus::Failed,
            outcome: local_preview::failed_outcome(),
        })
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reader
            .inspect_preview_materialization(ASSET)
            .unwrap()
            .status,
        "failed"
    );
    assert!(matches!(
        reader.preview_materialization_restore_target(ASSET),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}
