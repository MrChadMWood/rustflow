use std::time::Duration;

use flow_model::{
    Limits,
    asset::AssetPayload,
    identity::blob_digest,
    native_task::{Deployment, Invocation, InvocationId, LossPolicy, TaskCommands},
    partition::{
        PartitionSelection, PinnedSpace,
        membership::{AxisValueType, MembershipRevision, PinnedMembership},
    },
    protected_admission::StableKey,
};
use flow_runtime::{
    native_worker::run_gated_once,
    partitioned_once::{PartitionedOncePlan, PartitionedOnceRequest},
};
use flow_store_postgres::PostgresTasks;
use postgres::{Client, Config, NoTls};
use serde_json::{Value, json};

const NAMESPACE: &str = "stable-partition-fixture";
const LEASE_MS: u32 = 60_000;
const LIMITS: Limits = Limits {
    bytes: 65536,
    nodes: 4096,
    depth: 32,
    integer_digits: 64,
};

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture only")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn text(value: &str) -> Value {
    json!({"tag":"text", "value":value})
}

fn membership(
    active: &[&str],
    retired: &[&str],
    parent: Option<&PinnedMembership>,
) -> PinnedMembership {
    let record = AssetPayload::Membership(MembershipRevision {
        axis: "tenant".into(),
        value_type: AxisValueType::Text,
        previous_revision_id: parent.map(|parent| parent.id().into()),
        active_values: active.iter().map(|value| text(value)).collect(),
        retired_values: retired.iter().map(|value| text(value)).collect(),
    })
    .record(LIMITS)
    .unwrap();
    PinnedMembership::from_record(&record, LIMITS).unwrap()
}

fn space(membership: &PinnedMembership, members: &[&str]) -> PinnedSpace {
    let record = AssetPayload::parse("partition_space", &json!({
        "axes":["tenant"],
        "axis_definitions":{"tenant":{"kind":"DYNAMIC", "membership_revision_id":membership.id()}},
        "members":members.iter().map(|value| json!({"tenant":text(value)})).collect::<Vec<_>>(),
    }), LIMITS)
    .unwrap()
    .record(LIMITS)
    .unwrap();
    PinnedSpace::from_record(&record, LIMITS).unwrap()
}

fn plan(
    run: &str,
    trusted: &PinnedMembership,
    current: &PinnedMembership,
    space: &PinnedSpace,
    index: usize,
) -> PartitionedOncePlan {
    let selection = PartitionSelection::parse(
        &json!({"space_revision_id":space.id(), "member_index":index}),
        LIMITS,
    )
    .unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(b"customer-writer"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-result"),
        loss_policy: LossPolicy::Hold,
    };
    PartitionedOnceRequest {
        namespace: &StableKey::new(NAMESPACE).unwrap(),
        asset: &StableKey::new("customers").unwrap(),
        trusted,
        current,
        space,
        selection: &selection,
        invocation,
        predecessors: &[],
        resources: &[],
    }
    .bind(LIMITS, &mut 100_000)
    .unwrap()
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn stable_partition_once_guard_survives_membership_successor() {
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "initial".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let worker = store.register_worker("original-worker").unwrap();

    let original = membership(&["b", "c"], &[], None);
    let old_space = space(&original, &["b", "c"]);
    let first = plan("original", &original, &original, &old_space, 0);
    first.submit(&mut store).unwrap();
    drop(store);
    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let recovered = first.recover(&store).unwrap().unwrap();
    let receipt = run_gated_once(
        &mut store,
        &recovered,
        &worker,
        LEASE_MS,
        |invocation| invocation == first.invocation(),
        |_| false,
        |_| Ok::<_, std::convert::Infallible>(b"false".to_vec()),
    )
    .unwrap()
    .unwrap()
    .receipt;
    drop(store);

    // Exclusion has been released; the later refusal must come from retained admission.
    assert!(
        admin
            .query_one(
                "SELECT released FROM flow_native_v1.write_reservation WHERE run = $1",
                &[&first.invocation().id.run],
            )
            .unwrap()
            .get::<_, bool>(0)
    );

    // The binder validates the direct successor against the original membership.
    let successor = membership(&["a", "b"], &["c"], Some(&original));
    let new_space = space(&successor, &["a", "b"]);
    let repeat = plan("repeat", &original, &successor, &new_space, 1);
    let old_selection = first.selection();
    let new_selection = repeat.selection();
    assert_ne!(original.id(), successor.id());
    assert_ne!(
        old_selection.space_revision_id(),
        new_selection.space_revision_id()
    );
    assert_ne!(old_selection.member_index(), new_selection.member_index());
    assert_eq!(
        old_selection.member(&old_space).unwrap()["tenant"],
        text("b")
    );
    assert_eq!(
        new_selection.member(&new_space).unwrap()["tenant"],
        text("b")
    );
    assert_ne!(first.invocation().inputs, repeat.invocation().inputs);
    assert_eq!(first.writes(), repeat.writes());

    let mut store = PostgresTasks::attach(client(), deployment).unwrap();
    let worker = store.register_worker("successor-worker").unwrap();
    let wrong_replay = plan("original", &original, &successor, &new_space, 1);
    assert!(matches!(
        wrong_replay.recover(&store),
        Err(flow_store_postgres::Error::Rejected(
            flow_model::native_task::Rejection::Conflict
        ))
    ));
    repeat.submit(&mut store).unwrap();
    let recovered = repeat.recover(&store).unwrap().unwrap();
    assert!(
        run_gated_once(
            &mut store,
            &recovered,
            &worker,
            LEASE_MS,
            |_| true,
            |_| panic!("stable guard bypass"),
            |_: &()| -> Result<Vec<u8>, std::convert::Infallible> {
                panic!("unexpected preparation")
            },
        )
        .unwrap()
        .is_none()
    );

    let ordinary = plan("ordinary", &original, &successor, &new_space, 1);
    assert_eq!(ordinary.writes(), repeat.writes());
    store
        .submit_scoped(ordinary.invocation(), ordinary.writes())
        .unwrap();
    assert!(
        store
            .claim(&ordinary.invocation().id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // The sibling now occupies the old index of "b" but has a different write key.
    let sibling = plan("sibling", &original, &successor, &new_space, 0);
    assert_ne!(sibling.writes(), first.writes());
    sibling.submit(&mut store).unwrap();
    let recovered = sibling.recover(&store).unwrap().unwrap();
    assert!(
        run_gated_once(
            &mut store,
            &recovered,
            &worker,
            LEASE_MS,
            |invocation| invocation == sibling.invocation(),
            |_| (),
            |_| Ok::<_, std::convert::Infallible>(b"null".to_vec()),
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(
        store.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
}
