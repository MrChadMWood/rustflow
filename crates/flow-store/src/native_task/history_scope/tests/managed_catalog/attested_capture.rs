use super::*;
use crate::{
    capture_prefix::{ATTESTATION, LIMIT, POLICY, encode},
    native_artifacts::LocalArtifacts,
    native_task::capture_event_time::{
        CatalogAttestedCaptureSelection, POLICY_HOLD, Pins, RUN, SOURCE, SOURCE_HOLD, TASK,
    },
};
use flow_model::{
    artifact_ref::ArtifactRef,
    native_task::EmptyCapture,
    result_bundle::{
        Coverage, MaterializedOutputContract, NativeMaterialization, OutputEvidence,
        ProposedOutcome, ResultBundle, stock_capture_landing_slot,
    },
};
use std::time::{Duration, Instant};

fn accept_attested(f: &Fixture) -> (CatalogAttestedCaptureSelection, ArtifactRef) {
    let namespace = &f.deployment.namespace;
    let cas = |name| {
        let path = f.root.path().join(name);
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        LocalArtifacts::initialize(&path, namespace).unwrap()
    };
    let landing = cas("cas");
    cas(SOURCE_HOLD);
    cas(POLICY_HOLD);

    let mut store = SqliteTaskStore::open(&f.paths.native).unwrap();
    let slot = stock_capture_landing_slot(SOURCE);
    let id = InvocationId {
        run: RUN.into(),
        revision: EmptyCapture::contract_for(SOURCE, 0).unwrap(),
        task: TASK.into(),
    };
    let snapshot = encode(&json!({
        "stream":SOURCE, "sealed_through":1, "row":{"seq":1,"order":"A","event_at":10}
    }))
    .unwrap();
    let snapshot_pin = blob_digest(&snapshot);
    let attestation = encode(&json!({
        "kind":ATTESTATION, "coordinate":slot.coordinate, "snapshot":snapshot_pin,
        "cut":1, "observed_at":12, "complete_before":12
    }))
    .unwrap();
    let evaluated_at = 13;
    let policy = encode(&json!({
        "format":POLICY, "deployment":f.deployment, "producer":id,
        "coordinate":slot.coordinate, "binding":slot.binding, "snapshot":snapshot_pin,
        "observed_at":12, "required_before":11, "expires_at":14, "evaluated_at":evaluated_at
    }))
    .unwrap();
    let policy_artifact =
        ArtifactRef::local(namespace, &blob_digest(&policy), policy.len() as u64).unwrap();
    let pins = Pins {
        snapshot: &snapshot_pin,
        attestation: &blob_digest(&attestation),
        policy: policy_artifact.blob_digest(),
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let held = store
        .hold_capture_prefix(pins, &snapshot, &attestation, &policy, &id, &slot, deadline)
        .unwrap();
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let artifact = landing
        .install(held.rows.as_slice(), LIMIT as u64, deadline)
        .unwrap();
    let bundle = ResultBundle::new(
        namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let invocation = Invocation {
        id,
        definition: pins.definition(),
        inputs: held
            .capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(&invocation, &contract, SOURCE, 0)
        .unwrap();
    let worker = store.register_worker("attested-fixture-worker").unwrap();
    let fence = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let commit = format!("{RUN}:{}", invocation.id.revision);
    let completion = Completion {
        fence,
        commit: commit.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: invocation.inputs,
    };
    store
        .complete_attested_capture_batch(&completion, &bundle, held, &landing, deadline)
        .unwrap();
    let [output] = NativeMaterialization::from_accepted_bundle(&commit, &bundle)
        .try_into()
        .unwrap();
    (
        CatalogAttestedCaptureSelection {
            source: SOURCE.into(),
            revision: 1,
            commit,
            materialization: output.id,
            evaluated_at,
        },
        policy_artifact,
    )
}

#[test]
fn pending_attested_catalog_reopens_holds_until_visible() {
    let f = Fixture::with_namespace(
        SidecarFormat::Managed,
        &crate::workspace::event_id("workspace").unwrap(),
    );
    let scope = f.enroll().unwrap();
    let old = request("first", &selection(&f, &scope, "first"), None);
    let head = f.paths.destination.join("catalog-v1.json");
    let mut guard = f.acquire(&scope).unwrap();
    let old_pin = guard
        .publish_catalog(&old, |read, bytes| render(&old, read, bytes))
        .unwrap();
    let old_head = fs::read(&head).unwrap();
    let (attested, policy) = accept_attested(&f);
    let ack = guard.export_next(1).unwrap().unwrap();
    let batch =
        BatchManifest::decode_pinned(&ack, &fs::read(f.paths.archive.join(&ack.path)).unwrap())
            .unwrap();
    assert_eq!(batch.member_ids, [attested.commit.as_str()]);
    let request = CatalogRequest {
        run: RUN.into(),
        ..request("attested", &batch.batch_id, Some(old_pin))
    };
    let profile = blob_digest(b"original-attested-request");
    let report = SqliteTaskStore::open_read_only(&f.paths.native)
        .unwrap()
        .read_capture_event_time(
            &attested.source,
            attested.revision,
            &attested.commit,
            &attested.materialization,
            attested.evaluated_at,
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    assert_eq!(report["freshness"]["assessment"]["status"], "FRESH");
    let mut sealed_page = None;
    let interrupted = guard.attested_capture_catalog(
        &request,
        &profile,
        &attested,
        |read, point, bytes| {
            assert_eq!(point["event_time"], report);
            let mut candidate = render(&request, read, bytes)?;
            let page = serde_json::to_vec(&point).unwrap();
            let digest = blob_digest(&page);
            candidate.root["native"]["read_cut"] = json!(&digest[7..]);
            let path = format!("generations/attested/pages/{}.json", &digest[7..]);
            sealed_page = Some((f.paths.destination.join(&path), page.clone()));
            candidate.pages = vec![(path, page)];
            Ok(candidate)
        },
        |at| {
            if at == Boundary::Intent {
                Err(CommandError::Format)
            } else {
                Ok(())
            }
        },
    );
    assert!(matches!(
        interrupted,
        Err(CatalogPublicationError::Refused(CommandError::Format))
    ));
    assert_eq!(fs::read(&head).unwrap(), old_head);
    let staged = f.paths.destination.join("generations/attested/root.json");
    let sealed = fs::read(staged).unwrap();
    let (page_path, page_bytes) = sealed_page.unwrap();
    let no_render = |_, _, _: &[Vec<u8>]| panic!("intent replay must reuse sealed bytes");
    drop(guard);
    let mut guard = f.acquire(&scope).unwrap();

    // A missing source hold and a same-size, owner-private corrupt policy
    // both fail revalidation while the old head still serves.
    let source = f.root.path().join(SOURCE_HOLD);
    let parked = f.root.path().join("parked-source");
    let refused = |guard: &mut ScopeGuard| {
        assert!(matches!(
            guard.publish_attested_capture_catalog(&request, &profile, &attested, no_render),
            Err(CatalogPublicationError::Refused(CommandError::Artifact(_)))
        ));
        assert_eq!(fs::read(&head).unwrap(), old_head);
    };
    fs::rename(&source, &parked).unwrap();
    refused(&mut guard);
    fs::rename(&parked, &source).unwrap();

    let held_policy = f
        .root
        .path()
        .join(POLICY_HOLD)
        .join(&f.deployment.namespace)
        .join(policy.local_blob_name().unwrap());
    let saved_policy = f.root.path().join("saved-policy");
    fs::rename(&held_policy, &saved_policy).unwrap();
    fs::write(&held_policy, vec![b'x'; policy.byte_count() as usize]).unwrap();
    fs::set_permissions(&held_policy, fs::Permissions::from_mode(0o400)).unwrap();
    refused(&mut guard);
    fs::rename(saved_policy, held_policy).unwrap();

    let unacknowledged =
        guard.attested_capture_catalog(&request, &profile, &attested, no_render, |at| {
            if at == Boundary::Renamed {
                Err(CommandError::Format)
            } else {
                Ok(())
            }
        });
    assert!(matches!(
        unacknowledged,
        Err(CatalogPublicationError::Unknown(CommandError::Format))
    ));
    assert_eq!(fs::read(&head).unwrap(), sealed);
    assert_eq!(fs::read(&page_path).unwrap(), page_bytes);

    // Even without catalog_completion, a visible intent can be acknowledged
    // from its sealed bytes; both that retry and the completed replay skip holds.
    drop(guard);
    fs::rename(&source, &parked).unwrap();
    let guard = f.acquire(&scope).unwrap();
    let no_switch = |at| {
        assert!(!matches!(at, Boundary::Renaming | Boundary::Renamed));
        Ok(())
    };
    let pin = guard
        .attested_capture_catalog(&request, &profile, &attested, no_render, no_switch)
        .unwrap();
    assert_eq!(pin.sha256, blob_digest(&sealed));
    assert_eq!(
        guard
            .attested_capture_catalog(&request, &profile, &attested, no_render, no_switch)
            .unwrap(),
        pin
    );
    assert_eq!(fs::read(&head).unwrap(), sealed);
    assert_eq!(fs::read(&page_path).unwrap(), page_bytes);
}
