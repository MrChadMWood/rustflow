use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::result_bundle::{EmptyOutputSlot, ProposedOutcome};
use flow_model::{artifact_ref::ArtifactRef, identity::blob_digest};
use std::{fs::Permissions, os::unix::fs::PermissionsExt, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

#[test]
fn required_local_materializations_publish_atomically_and_replay() {
    let scratch = Scratch::new("native-materialization");
    let root = scratch.path().join("cas");
    std::fs::create_dir(&root).unwrap();
    std::fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    let cas = LocalArtifacts::initialize(&root, WS).unwrap();
    let path = scratch.path().join("tasks");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let slots = ['a', 'b'].map(|key| {
        let digest = key.to_string().repeat(64);
        EmptyOutputSlot {
            coordinate: format!("asset_coordinate:sha256:{digest}"),
            binding: format!("asset_binding:sha256:{digest}"),
            asset: key.to_string(),
        }
    });
    let contract = MaterializedOutputContract::new(slots.to_vec()).unwrap();
    let inv = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "producer".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store.submit_materialized_outputs(&inv, &contract).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let permit = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let content = [b"alpha".as_slice(), b"beta".as_slice()];
    let refs = content
        .map(|bytes| ArtifactRef::local(WS, &blob_digest(bytes), bytes.len() as u64).unwrap());
    let outputs: Vec<_> = slots
        .iter()
        .zip(&refs)
        .map(|(slot, reference)| OutputEvidence {
            binding: slot.binding.clone(),
            coordinate: slot.coordinate.clone(),
            coverage: Coverage::Materialized(reference.clone()),
        })
        .collect();
    let bundle_with = |outputs| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs,
            },
        )
        .unwrap()
    };
    let bundle = bundle_with(outputs.clone());
    let command = |b: &ResultBundle| Completion {
        fence: permit.fence.clone(),
        commit: "materialized".into(),
        status: OutcomeStatus::Succeeded,
        outcome: b.outcome_digest(),
    };
    let request = command(&bundle);
    let mut fresh = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(cas.install(content[0], 10, deadline()).unwrap(), refs[0]);
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 10, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert!(fresh.materializations(&request.commit).unwrap().is_empty());
    assert_eq!(cas.install(content[1], 10, deadline()).unwrap(), refs[1]);
    let partial = bundle_with(outputs[..1].to_vec());
    assert!(matches!(
        store.complete_local_materializations(&command(&partial), &partial, &cas, 10, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 8, deadline()),
        Err(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));

    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_fail AFTER UPDATE OF state ON invocation WHEN NEW.state = 'accepted' BEGIN
        SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_local_materializations(&request, &bundle, &cas, 10, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    assert!(fresh.lookup(&request.commit).unwrap().is_none());
    assert!(fresh.materializations(&request.commit).unwrap().is_empty());
    assert!(fresh.pending_outcomes(8).unwrap().is_empty());
    assert!(
        !store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_fail")
        .unwrap();
    let receipt = store
        .complete_local_materializations(&request, &bundle, &cas, 10, deadline())
        .unwrap();
    let published = fresh.materializations(&request.commit).unwrap();
    assert_eq!(published.len(), 2);
    assert_ne!(published[0].id, published[1].id);
    for ((record, reference), bytes) in published.iter().zip(refs).zip(content) {
        assert_eq!(record.artifact, reference);
        assert_eq!(
            cas.read_verified(&record.artifact, 10, deadline()).unwrap(),
            bytes
        );
    }
    assert_eq!(
        fresh.pending_outcomes(8).unwrap(),
        [request.commit.as_str()]
    );
    assert!(fresh.acknowledge_outcome(&request.commit).unwrap());
    assert_eq!(
        fresh
            .complete_local_materializations(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(8).unwrap().is_empty());
    store.deactivate().unwrap();
    let copy = SqliteTaskStore::restore_inactive(&path, &scratch.path().join("copy")).unwrap();
    assert_eq!(copy.materializations(&request.commit).unwrap(), published);
}
