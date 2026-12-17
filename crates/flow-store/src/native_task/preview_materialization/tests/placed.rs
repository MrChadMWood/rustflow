//! A placed standalone multi-output producer is one executable unit: one
//! binding covers every output, native claim enforces it, and acceptance is
//! the ordinary atomic batch.

use super::*;
use flow_core::worker_policy::{DefinitionRevision, Ineligible, WorkerFacts};
use std::collections::BTreeSet;

const WRITE: &str = "write";
const ARTIFACT: &str = "artifact:managed";

fn labels<const N: usize>(values: [&str; N]) -> BTreeSet<String> {
    values.map(str::to_owned).into()
}

pub(super) fn placed_policy(plan: &PreviewMaterialization) -> (TaskPlacement, PolicySnapshot) {
    let task = &plan.invocation.id.task;
    let supported = BTreeSet::from([DefinitionRevision {
        task: task.clone(),
        revision: plan.invocation.definition.clone(),
    }]);
    let facts = |slot: &str, capabilities| WorkerFacts {
        slot: slot.into(),
        supported: supported.clone(),
        capabilities,
        ..WorkerFacts::default()
    };
    let snapshot = PolicySnapshot {
        tasks: BTreeSet::from([task.clone()]),
        workers: BTreeMap::from([
            ("archive".into(), facts("archive", labels([WRITE]))),
            ("writer".into(), facts("writer", labels([WRITE, ARTIFACT]))),
        ]),
        offline_profiles: BTreeMap::from([("spare".into(), facts("spare", labels([WRITE])))]),
        ..PolicySnapshot::default()
    };
    let binding = TaskPlacement {
        runtime: None,
        task: task.clone(),
        capabilities: labels([WRITE, ARTIFACT]),
    };
    (binding, snapshot)
}

fn count(store: &SqliteTaskStore, sql: &str) -> i64 {
    store.conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

#[test]
fn placed_batch_admits_one_eligible_worker_and_accepts_every_output_atomically() {
    let scratch = Scratch::new("preview-placed-batch");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[SIBLING, ASSET]);
    let (binding, snapshot) = placed_policy(&plan);

    // Only an all-required standalone producer can carry a binding.
    let selected = subset_batch_plan(&[SIBLING, ASSET, UNSELECTED], &[ASSET]).unwrap();
    assert!(
        store
            .submit_placed_preview_materialization(&selected, &binding, &snapshot)
            .is_err()
    );
    let mut stale = snapshot.clone();
    stale.offline_profiles.get_mut("spare").unwrap().supported =
        BTreeSet::from([DefinitionRevision {
            task: "producer".into(),
            revision: blob_digest(b"other revision"),
        }]);
    assert!(
        store
            .submit_placed_preview_materialization(&plan, &binding, &stale)
            .is_err()
    );
    assert_eq!(count(&store, "SELECT count(*) FROM invocation"), 0);
    assert_eq!(count(&store, "SELECT count(*) FROM placement_policy"), 0);

    let (revision, incarnations) = store
        .submit_placed_preview_materialization(&plan, &binding, &snapshot)
        .unwrap();
    assert_eq!(revision, 1);
    assert_eq!(
        incarnations.keys().collect::<Vec<_>>(),
        ["archive", "writer"]
    );
    // Create-only: neither route can submit again.
    assert!(
        store
            .submit_placed_preview_materialization(&plan, &binding, &snapshot)
            .is_err()
    );
    assert!(store.submit_preview_materialization(&plan).is_err());
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    for asset in plan.assets() {
        assert_eq!(
            peer.inspect_preview_materialization(asset).unwrap().status,
            "pending"
        );
    }

    // The ineligible slot is refused with every reason and takes no attempt.
    let id = &plan.invocation.id;
    for _ in 0..2 {
        let denial = store.claim(id, &incarnations["archive"], 60_000);
        assert!(
            matches!(&denial, Err(CommandError::PlacementDenied(_))),
            "{denial:?}"
        );
        assert!(matches!(
            store.claim(id, &incarnations["archive"], 60_000),
            Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
                if reasons == [Ineligible::MissingCapability(ARTIFACT.into())]
        ));
    }
    let unregistered = store.register_worker("writer").unwrap();
    assert!(matches!(
        store.claim(id, &unregistered, 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert_eq!(count(&store, "SELECT count(*) FROM attempt"), 0);
    assert_eq!(count(&store, "SELECT count(*) FROM write_reservation"), 0);
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "pending"
    );

    let admission = store
        .claim(id, &incarnations["writer"], 60_000)
        .unwrap()
        .unwrap();
    assert!(
        store
            .claim(id, &incarnations["writer"], 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT a.placement_revision, w.logical_id FROM attempt a
                 JOIN worker w ON w.incarnation = a.worker",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap(),
        (1, "writer".into())
    );
    for asset in plan.assets() {
        assert_eq!(
            peer.inspect_preview_materialization(asset).unwrap().status,
            "in_flight"
        );
    }

    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "placed-batch".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    // A bundle of only one output is not this executable unit's outcome.
    let partial = batch_plan(&[ASSET]).bundle(refs[ASSET].clone()).unwrap();
    assert!(
        store
            .complete_local_materializations(
                &Completion {
                    outcome: partial.outcome_digest(),
                    ..completion.clone()
                },
                &partial,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline(),
            )
            .is_err()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(store.materializations(&completion.commit).unwrap().len(), 2);
    let evidence = plan.evidence(&completion.commit, &bundle).unwrap();
    for asset in plan.assets() {
        assert_eq!(
            serde_json::to_value(peer.inspect_preview_materialization(asset).unwrap()).unwrap(),
            json!({"version":1,"task":"producer","asset":asset,"status":"succeeded","materializations":evidence})
        );
    }
    assert_eq!(count(&store, "SELECT count(*) FROM attempt"), 1);
    assert!(
        store
            .explain_admitted_placement(id, &incarnations["writer"], 1)
            .unwrap()
            .is_some_and(|report| report.policy == RetainedPlacementStatus::Compatible)
    );

    // The placed reader requires the binding and its sole policy together.
    store
        .conn
        .execute("UPDATE invocation SET placement = NULL", [])
        .unwrap();
    assert!(matches!(
        peer.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
}
