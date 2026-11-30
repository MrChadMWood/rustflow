use flow_core::partition::stable_write::bind_partition_write;
use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    once_admission::OnceAdmission,
    partition::{
        PartitionSelection, PinnedSpace,
        membership::{AxisValueType, MembershipRevision, PinnedMembership},
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    bytes: 65536,
    nodes: 4096,
    depth: 32,
    integer_digits: 64,
};
const WORK: usize = 100_000;

fn text(value: &str) -> Value {
    json!({"tag":"text","value":value})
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
        active_values: active.iter().map(|s| text(s)).collect(),
        retired_values: retired.iter().map(|s| text(s)).collect(),
    })
    .record(LIMITS)
    .unwrap();
    PinnedMembership::from_record(&record, LIMITS).unwrap()
}

fn space(payload: Value) -> PinnedSpace {
    let record = AssetPayload::parse("partition_space", &payload, LIMITS)
        .unwrap()
        .record(LIMITS)
        .unwrap();
    PinnedSpace::from_record(&record, LIMITS).unwrap()
}

fn dynamic(revision: &PinnedMembership, members: &[Value]) -> PinnedSpace {
    space(json!({
        "axes":["tenant"],
        "axis_definitions":{"tenant":{"kind":"DYNAMIC","membership_revision_id":revision.id()}},
        "members":members.iter().map(|value| json!({"tenant":value})).collect::<Vec<_>>(),
    }))
}

fn select(space: &PinnedSpace, index: usize) -> PartitionSelection {
    PartitionSelection::parse(
        &json!({"space_revision_id":space.id(), "member_index":index}),
        LIMITS,
    )
    .unwrap()
}

fn asset() -> StableKey {
    StableKey::new("customers").unwrap()
}

fn bind(
    trusted: &PinnedMembership,
    current: &PinnedMembership,
    space: &PinnedSpace,
    selection: &PartitionSelection,
) -> Result<WriteScope, Error> {
    let mut remaining = WORK;
    bind_partition_write(
        &asset(),
        trusted,
        current,
        space,
        selection,
        LIMITS,
        &mut remaining,
    )
}

#[test]
fn once_guard_follows_the_value_not_the_revision_or_index() {
    let old = membership(&["b", "c"], &[], None);
    let current = membership(&["a", "b"], &["c"], Some(&old));
    let old_space = dynamic(&old, &[text("b"), text("c")]);
    let new_space = dynamic(&current, &[text("a"), text("b")]);
    let old_selection = select(&old_space, 0);
    let new_selection = select(&new_space, 1);
    assert_ne!(old.id(), current.id());
    assert_ne!(old_selection.unit_key(), new_selection.unit_key());
    assert_eq!(
        old_selection.member(&old_space).unwrap()["tenant"],
        text("b")
    );
    assert_eq!(
        new_selection.member(&new_space).unwrap()["tenant"],
        text("b")
    );

    let before = bind(&old, &old, &old_space, &old_selection).unwrap();
    let after = bind(&old, &current, &new_space, &new_selection).unwrap();
    let sibling = bind(&old, &current, &new_space, &select(&new_space, 0)).unwrap();
    assert!(
        matches!(&before, WriteScope::Asset { asset: bound, partition: Some(_) } if *bound == asset())
    );
    assert_eq!(before, after);
    assert_eq!(
        after,
        bind(&current, &current, &new_space, &new_selection).unwrap()
    );
    assert_ne!(before, sibling);

    let namespace = StableKey::new("warehouse").unwrap();
    let writes = |scope| WriteSet::new(namespace.clone(), &[scope]).unwrap();
    let retained = OnceAdmission::for_writes(&writes(before)).unwrap();
    let after = writes(after);
    let sibling = writes(sibling);
    let guard_key = |writes| {
        let admission = OnceAdmission::for_writes(writes).unwrap();
        admission.target_digests().next().unwrap()
    };
    let retained_key = retained.target_digests().next().unwrap();
    assert_eq!(retained_key, guard_key(&after));
    assert_ne!(retained_key, guard_key(&sibling));
    assert!(retained.blocks_writes(&after));
    assert!(!retained.blocks_writes(&sibling));
}

#[test]
fn binding_refuses_stale_lookups_and_unproven_membership_changes() {
    let old = membership(&["b", "c"], &[], None);
    let current = membership(&["a", "b"], &["c"], Some(&old));
    let old_space = dynamic(&old, &[text("b")]);
    let new_space = dynamic(&current, &[text("a"), text("b")]);
    assert!(bind(&old, &current, &new_space, &select(&new_space, 1)).is_ok());

    assert_eq!(
        bind(&old, &current, &new_space, &select(&old_space, 0)),
        Err(Error("PARTITION_SPACE_REVISION_MISMATCH")),
    );
    assert!(
        bind(&old, &current, &old_space, &select(&old_space, 0)).is_err(),
        "stale space membership reference"
    );
    assert_eq!(
        bind(&old, &current, &new_space, &select(&new_space, 2)),
        Err(Error("PARTITION_NOT_IN_SPACE")),
    );

    let retired = dynamic(&current, &[text("c")]);
    assert!(
        bind(&old, &current, &retired, &select(&retired, 0)).is_err(),
        "retired member"
    );

    let unrelated = membership(&["a", "b"], &["c"], None);
    let history_lost = membership(&["a", "b"], &[], Some(&old));
    let grandchild = membership(&["a", "b", "d"], &["c"], Some(&current));
    for (candidate, error) in [
        (unrelated, "PARTITION_MEMBERSHIP_REVISION_MISMATCH"),
        (history_lost, "PARTITION_MEMBERSHIP_HISTORY_LOST"),
        (grandchild, "PARTITION_MEMBERSHIP_REVISION_MISMATCH"),
    ] {
        let candidate_space = dynamic(&candidate, &[text("b")]);
        assert_eq!(
            bind(
                &old,
                &candidate,
                &candidate_space,
                &select(&candidate_space, 0)
            ),
            Err(Error(error)),
        );
    }
}

#[test]
fn binding_refuses_unsupported_axes_wrong_scalar_type_and_time_selection() {
    let revision = membership(&["1"], &[], None);
    let dynamic_space = dynamic(&revision, &[text("1")]);
    assert!(
        bind(
            &revision,
            &revision,
            &dynamic_space,
            &select(&dynamic_space, 0)
        )
        .is_ok()
    );

    let integer = dynamic(&revision, &[json!({"tag":"int","decimal":"1"})]);
    let static_space = space(json!({
        "axes":["tenant"],
        "axis_definitions":{"tenant":{"kind":"STATIC","value_type":"TEXT","values":[text("1")]}},
        "members":[{"tenant":text("1")}],
    }));
    let multi_axis = space(json!({
        "axes":["region","tenant"],
        "axis_definitions":{
            "region":{"kind":"STATIC","value_type":"TEXT","values":[text("east")]},
            "tenant":{"kind":"DYNAMIC","membership_revision_id":revision.id()},
        },
        "members":[{"region":text("east"),"tenant":text("1")}],
    }));
    for (candidate, violation) in [
        (integer, "int is not text even if both spell 1"),
        (static_space, "static axis"),
        (multi_axis, "multiple axes"),
    ] {
        assert!(
            bind(&revision, &revision, &candidate, &select(&candidate, 0)).is_err(),
            "{violation}"
        );
    }

    let timed = PartitionSelection::parse(
        &json!({
            "space_revision_id":dynamic_space.id(), "member_index":0,
            "time_axis_binding_id":format!("partition_time_axis:sha256:{:064x}", 1),
        }),
        LIMITS,
    )
    .unwrap();
    assert!(bind(&revision, &revision, &dynamic_space, &timed).is_err());
}

#[test]
fn binding_charges_the_shared_work_budget() {
    let old = membership(&["b"], &[], None);
    let current = membership(&["a", "b"], &[], Some(&old));
    let space = dynamic(&current, &[text("a"), text("b")]);
    let selection = select(&space, 1);
    let mut remaining = WORK;
    let attempt = |remaining: &mut usize| {
        bind_partition_write(
            &asset(),
            &old,
            &current,
            &space,
            &selection,
            LIMITS,
            remaining,
        )
    };
    let expected = attempt(&mut remaining).unwrap();
    let mut spent = WORK - remaining;
    assert!(spent > 0);
    let mut short = spent - 1;
    assert_eq!(attempt(&mut short), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(attempt(&mut spent).unwrap(), expected);
    assert_eq!(spent, 0);
}
