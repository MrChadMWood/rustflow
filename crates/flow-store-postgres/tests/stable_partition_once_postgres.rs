use std::time::Duration;

use flow_core::partition::stable_write::bind_partition_write;
use flow_model::{
    Limits,
    asset::AssetPayload,
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, TaskCommands,
    },
    partition::{
        PartitionSelection, PinnedSpace,
        membership::{AxisValueType, MembershipRevision, PinnedMembership},
    },
    protected_admission::{StableKey, WriteSet},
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
) -> (Invocation, WriteSet, PartitionSelection) {
    let selection = PartitionSelection::parse(
        &json!({"space_revision_id":space.id(), "member_index":index}),
        LIMITS,
    )
    .unwrap();
    let mut remaining_work = 100_000;
    let scope = bind_partition_write(
        &StableKey::new("customers").unwrap(),
        trusted,
        current,
        space,
        &selection,
        LIMITS,
        &mut remaining_work,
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
        // This fixture's output contract pins the versioned selection, not the write scope.
        output_contract: blob_digest(selection.unit_key().as_bytes()),
        loss_policy: LossPolicy::Hold,
    };
    let writes = WriteSet::new(StableKey::new(NAMESPACE).unwrap(), &[scope]).unwrap();
    (invocation, writes, selection)
}

fn succeed(store: &mut PostgresTasks, admission: Admission) -> Receipt {
    let completion = Completion {
        fence: admission.fence,
        commit: admission.invocation.id.run,
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"accepted-success"),
    };
    let receipt = store.complete(&completion).unwrap();
    assert_eq!(receipt.completion, completion);
    receipt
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
    let (first, original_writes, old_selection) =
        plan("original", &original, &original, &old_space, 0);
    store.submit_once(&first, &original_writes).unwrap();
    let admission = store
        .claim_once(&first.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, first);
    let receipt = succeed(&mut store, admission);
    drop(store);

    // Exclusion has been released; the later refusal must come from retained admission.
    assert!(
        admin
            .query_one(
                "SELECT released FROM flow_native_v1.write_reservation WHERE run = $1",
                &[&first.id.run],
            )
            .unwrap()
            .get::<_, bool>(0)
    );

    // The binder validates the direct successor against the original membership.
    let successor = membership(&["a", "b"], &["c"], Some(&original));
    let new_space = space(&successor, &["a", "b"]);
    let (repeat, repeat_writes, new_selection) =
        plan("repeat", &original, &successor, &new_space, 1);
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
    assert_ne!(first.output_contract, repeat.output_contract);
    assert_eq!(original_writes, repeat_writes);

    let mut store = PostgresTasks::attach(client(), deployment).unwrap();
    let worker = store.register_worker("successor-worker").unwrap();
    store.submit_once(&repeat, &repeat_writes).unwrap();
    assert!(
        store
            .claim_once(&repeat.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let (ordinary, ordinary_writes, _) = plan("ordinary", &original, &successor, &new_space, 1);
    assert_eq!(ordinary_writes, repeat_writes);
    store.submit_scoped(&ordinary, &ordinary_writes).unwrap();
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // The sibling now occupies the old index of "b" but has a different write key.
    let (sibling, sibling_writes, _) = plan("sibling", &original, &successor, &new_space, 0);
    assert_ne!(sibling_writes, original_writes);
    store.submit_once(&sibling, &sibling_writes).unwrap();
    let admission = store
        .claim_once(&sibling.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, sibling);
    succeed(&mut store, admission);
    assert_eq!(store.lookup(&first.id.run).unwrap(), Some(receipt));
}
