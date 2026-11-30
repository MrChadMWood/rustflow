use flow_model::{
    once_admission::OnceAdmission,
    protected_admission::{
        OperationBinding, ProtectedAdmission, StableKey, WriteExclusion, WriteScope, WriteSet,
    },
};

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

#[test]
fn release_ends_resource_exclusion_but_not_the_once_guard() {
    let original = partition("day-1");
    let namespace = original.namespace().clone();
    let resource = WriteScope::Resource(key("warehouse"));
    let write_set = |scopes: &[WriteScope]| WriteSet::new(namespace.clone(), scopes).unwrap();
    let declaration = write_set(&[original.scopes()[0].clone(), resource.clone()]);
    let retained = OnceAdmission::for_writes(&declaration).unwrap();
    let reservation = ProtectedAdmission::new(
        OperationBinding {
            namespace: namespace.clone(),
            operation: key("first-load"),
        },
        &[],
        declaration,
    )
    .unwrap();
    let resource_only = write_set(&[resource]);
    for candidate in [&original, &resource_only] {
        assert!(reservation.blocks_writes(WriteExclusion::Held, candidate));
        assert!(!reservation.blocks_writes(WriteExclusion::Released, candidate));
    }
    assert!(retained.blocks_writes(&original));
    assert!(!retained.blocks_writes(&resource_only));
}

fn partition(value: &str) -> WriteSet {
    WriteSet::new(
        key("deployment-namespace"),
        &[WriteScope::Asset {
            asset: key("orders"),
            partition: Some(key(value)),
        }],
    )
    .unwrap()
}

#[test]
fn switching_to_operation_scoped_protection_cannot_erase_a_once_guard() {
    let original = partition("day-1");
    let retained = OnceAdmission::for_writes(&original).unwrap();
    let operation = |name, writes: WriteSet| {
        ProtectedAdmission::new(
            OperationBinding {
                namespace: writes.namespace().clone(),
                operation: key(name),
            },
            &[],
            writes,
        )
        .unwrap()
    };
    let before = operation("initial-operation", original.clone());
    let edited = operation("edited-operation", original);
    assert_eq!(edited.repeat_conflict(&before), None);
    assert!(retained.blocks_writes(edited.writes()));
    assert!(!retained.blocks_writes(operation("next-day", partition("day-2")).writes()));
}
