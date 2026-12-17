//! R32-P08: physical output writes that only partly succeed stay outside the
//! native bundle until every required output is durable, and the live original
//! fence then converges on exactly one accepted set.
use super::*;

const THIRD: &str = "warehouse:preview/third";
const KEYS: [&str; 3] = [ASSET, SIBLING, THIRD];

fn count(store: &SqliteTaskStore, table: &str) -> i64 {
    store
        .conn
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn payloads(version: &str) -> BTreeMap<String, Vec<u8>> {
    KEYS.iter()
        .map(|key| ((*key).to_owned(), format!("{key}/{version}").into_bytes()))
        .collect()
}

fn references(values: &BTreeMap<String, Vec<u8>>) -> BTreeMap<String, ArtifactRef> {
    values
        .iter()
        .map(|(key, bytes)| {
            let reference =
                ArtifactRef::local(NAMESPACE, &blob_digest(bytes), bytes.len() as u64).unwrap();
            (key.clone(), reference)
        })
        .collect()
}

fn assert_no_set(store: &SqliteTaskStore, peer: &SqliteTaskStore, id: &InvocationId, commit: &str) {
    assert!(peer.lookup(commit).unwrap().is_none());
    assert!(peer.materializations(commit).unwrap().is_empty());
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    for table in ["accepted", "outcome_outbox"] {
        assert_eq!(count(store, table), 0, "{table}");
    }
    assert_eq!(
        reservation_released(&peer.conn, id, 1, Some(1)).unwrap(),
        Some(false)
    );
    for key in KEYS {
        let report = peer.inspect_preview_materialization(key).unwrap();
        assert_eq!(report.status, "in_flight", "{key}");
        assert!(report.materializations.is_none(), "{key}");
    }
}

#[test]
fn partial_physical_batch_publishes_nothing_then_converges_on_one_set() {
    let scratch = Scratch::new("preview-partial-physical");
    let cas = storage(&scratch);
    let blob = |reference: &ArtifactRef| {
        scratch
            .path()
            .join("cas")
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap())
    };
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = batch_plan(&KEYS);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let values = payloads("v1");
    let refs = references(&values);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: "partial-physical".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let publish = |store: &mut SqliteTaskStore, completion: &Completion, bundle: &ResultBundle| {
        store.complete_local_materializations(
            completion,
            bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
    };
    let proposed = |bundle: &ResultBundle| Completion {
        outcome: bundle.outcome_digest(),
        ..completion.clone()
    };

    // Physical writes proceed in the runner's key order. Every durable prefix,
    // including none, leaves the exact full proposal unacceptable.
    let order: Vec<&String> = values.keys().collect();
    for installed in 0..order.len() {
        if installed > 0 {
            let key = order[installed - 1];
            assert_eq!(
                cas.install(values[key].as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                refs[key]
            );
        }
        assert!(matches!(
            publish(&mut store, &completion, &bundle),
            Err(CommandError::Artifact(_))
        ));
        assert_no_set(&store, &peer, &plan.invocation.id, &completion.commit);
    }
    // The durable outputs cannot be proposed as the accepted set either.
    let last = refs[order[order.len() - 1]].clone();
    let durable = bundle
        .materialized_outputs()
        .unwrap()
        .iter()
        .filter(|output| !matches!(&output.coverage, Coverage::Materialized(r) if *r == last))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(durable.len(), KEYS.len() - 1);
    let prefix = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: durable,
            checks: vec![],
        },
    )
    .unwrap();
    assert!(matches!(
        publish(&mut store, &proposed(&prefix), &prefix),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    // Damaged bytes at the last slot's path are not a completed write.
    fs::write(blob(&last), b"torn").unwrap();
    assert!(matches!(
        publish(&mut store, &completion, &bundle),
        Err(CommandError::Artifact(_))
    ));
    assert_no_set(&store, &peer, &plan.invocation.id, &completion.commit);
    fs::remove_file(blob(&last)).unwrap();

    // The CAS-staging observation is passive: it neither settles the attempt
    // nor publishes coverage, and the live original fence may still converge.
    store.record_preview_cas_staging_error(&fence).unwrap();
    for key in KEYS {
        let stopped =
            serde_json::to_value(peer.inspect_stopped_preview_materialization(key).unwrap())
                .unwrap();
        assert_eq!(stopped["status"], "in_flight");
        assert_eq!(
            stopped["staging_observation"]["kind"],
            "cas_staging_install_error"
        );
        assert!(stopped.get("materializations").is_none());
    }
    assert_no_set(&store, &peer, &plan.invocation.id, &completion.commit);

    let key = order[order.len() - 1];
    cas.install(values[key].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let receipt = publish(&mut store, &completion, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(publish(&mut store, &completion, &bundle).unwrap(), receipt);

    // Alternative bytes are durable, verified and still not a second set.
    let other = payloads("v2");
    for bytes in other.values() {
        cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap();
    }
    let replacement = plan.bundle_batch(references(&other)).unwrap();
    // Same commit with other bytes conflicts; any other commit is stale.
    for (candidate, expected) in [
        (proposed(&replacement), Rejection::Conflict),
        (
            Completion {
                commit: "second-set".into(),
                ..proposed(&replacement)
            },
            Rejection::Stale,
        ),
        (
            Completion {
                commit: "second-set".into(),
                ..completion.clone()
            },
            Rejection::Stale,
        ),
    ] {
        let proposal = if candidate.outcome == bundle.outcome_digest() {
            &bundle
        } else {
            &replacement
        };
        assert!(
            matches!(
                publish(&mut store, &candidate, proposal),
                Err(CommandError::Rejected(actual)) if actual == expected
            ),
            "{candidate:?}"
        );
    }
    assert!(matches!(
        store.complete(&Completion {
            commit: "failed-after-accept".into(),
            status: OutcomeStatus::Failed,
            outcome: local_preview::failed_outcome(),
            ..completion.clone()
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );

    assert_eq!(count(&store, "accepted"), 1);
    assert_eq!(count(&store, "attempt"), 1);
    assert_eq!(
        store.pending_outcomes(8).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(
        store.materializations(&completion.commit).unwrap().len(),
        KEYS.len()
    );
    assert!(peer.lookup("second-set").unwrap().is_none());
    assert_eq!(
        reservation_released(&peer.conn, &plan.invocation.id, 1, Some(1)).unwrap(),
        Some(true)
    );
    // The observation stays retained history; inspection no longer projects
    // it once the original attempt is settled.
    assert_eq!(count(&store, "preview_cas_staging_observation"), 1);
    let evidence = plan.evidence(&completion.commit, &bundle).unwrap();
    for key in KEYS {
        let report =
            serde_json::to_value(peer.inspect_stopped_preview_materialization(key).unwrap())
                .unwrap();
        assert_eq!(
            report,
            json!({"version":1,"task":"producer","asset":key,"status":"succeeded","materializations":evidence})
        );
        assert_eq!(
            report["materializations"][key]["artifact"],
            refs[key].to_value()
        );
    }
    // Unreferenced alternative bytes remain orphans; no reference points at them.
    for (key, reference) in references(&other) {
        assert!(blob(&reference).is_file());
        assert_ne!(evidence[&key].artifact, reference.to_value());
    }
}
