use flow_model::{
    Error,
    native_task::{Deployment, Fence, InvocationId},
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, MAX_APPLICATIONS,
        MAX_WRITE_SCOPES, OperationBinding, ProtectedAdmission, RepeatConflict, StableKey,
        WriteExclusion, WriteScope, WriteSet,
    },
};

fn key(id: &str) -> StableKey {
    StableKey::new(id).unwrap()
}

fn batch(consumer: &str, generation: u64, version: &str) -> ApplicationBinding {
    ApplicationBinding {
        namespace: key("prod"),
        consumer: key(consumer),
        processing_generation: generation.try_into().unwrap(),
        input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, version).unwrap(),
    }
}

fn asset(id: &str, partition: Option<&str>) -> WriteScope {
    WriteScope::Asset {
        asset: key(id),
        partition: partition.map(key),
    }
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key("prod"), scopes).unwrap()
}

fn operation(id: &str) -> OperationBinding {
    OperationBinding {
        namespace: key("prod"),
        operation: key(id),
    }
}

fn load(id: &str, applications: &[ApplicationBinding]) -> ProtectedAdmission {
    ProtectedAdmission::new(
        operation(id),
        applications,
        writes(&[asset("warehouse", None)]),
    )
    .unwrap()
}

#[test]
fn regrouping_cannot_readmit_even_one_previously_admitted_application() {
    let b1 = batch("loader", 1, "feed:b1-v1");
    let b2 = batch("loader", 1, "feed:b2-v1");
    let first = load("merge-o1", std::slice::from_ref(&b1));
    let regrouped = load("merge-o2", &[b1.clone(), b2.clone()]);
    assert_eq!(
        first.applications()[0].digest(),
        regrouped.applications()[0].digest()
    );

    assert_ne!(regrouped.operation(), first.operation());
    assert_eq!(
        regrouped.repeat_conflict(&first),
        Some(RepeatConflict::Application)
    );
    assert_eq!(
        load("merge-o3", &[b2.clone(), b1.clone()]).applications(),
        regrouped.applications()
    );
    assert_eq!(
        load("merge-o1", std::slice::from_ref(&b2)).repeat_conflict(&first),
        Some(RepeatConflict::Operation),
        "changing the inputs of the same logical operation is not a repeat permit"
    );
    assert!(!first.blocks_writes(WriteExclusion::Released, regrouped.writes()));
    assert_eq!(load("merge-only-b2", &[b2]).repeat_conflict(&first), None);
    assert_eq!(
        load("corrected-b1", &[batch("loader", 1, "feed:b1-v2")]).repeat_conflict(&first),
        None
    );
    assert_eq!(
        load("mirror-o1", &[batch("mirror", 1, "feed:b1-v1")]).repeat_conflict(&first),
        None
    );
}

#[test]
fn application_digest_separates_namespace_consumer_generation_kind_and_version() {
    let id = format!("materialization:sha256:{}", "a".repeat(64));
    let baseline = batch("loader", 1, &id);
    let keys = [
        baseline.clone(),
        ApplicationBinding {
            namespace: key("other"),
            ..baseline.clone()
        },
        batch("mirror", 1, &id),
        batch("loader", 2, &id),
        batch("loader", 1, "other-version"),
        ApplicationBinding {
            input: ExactInputVersion::new(InputVersionKind::Materialization, &id).unwrap(),
            ..baseline
        },
    ];
    assert_eq!(
        keys.iter()
            .map(ApplicationBinding::digest)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        keys.len()
    );
}

fn fence(run: &str, worker: &str, incarnation: &str, epoch: i64) -> Fence {
    Fence {
        deployment: Deployment {
            namespace: "prod".into(),
            incarnation: incarnation.into(),
        },
        invocation: InvocationId {
            run: run.into(),
            revision: format!("revision-{epoch}"),
            task: format!("task-{epoch}"),
        },
        worker_incarnation: worker.into(),
        attempt: format!("attempt-{epoch}"),
        epoch,
    }
}

#[test]
fn lease_loss_and_reassignment_neither_remove_exclusion_nor_authorize_repeat() {
    let bind = |fence: &Fence| {
        let namespace = key(&fence.deployment.namespace);
        ProtectedAdmission::new(
            OperationBinding {
                namespace: namespace.clone(),
                operation: key("merge-o1"),
            },
            &[],
            WriteSet::new(namespace, &[asset("warehouse", None)]).unwrap(),
        )
        .unwrap()
    };
    let original_fence = fence("scheduled", "worker-pool-a", "inc-1", 1);
    let backfill_fence = fence("backfill", "worker-pool-b", "inc-2", 2);
    assert_ne!(original_fence, backfill_fence);
    let original = bind(&original_fence);
    let backfill = bind(&backfill_fence);
    let original_lease_until_ms = 20;
    let exclusion = WriteExclusion::Held;
    for now_ms in [10, original_lease_until_ms + 1] {
        // Simulate only the projection of the same retained record. Even after
        // lease expiry, elapsed time is not evidence that its write hold ended.
        let candidate = if now_ms < original_lease_until_ms {
            &original
        } else {
            &backfill
        };
        assert!(original.blocks_writes(exclusion, candidate.writes()));
        assert_eq!(
            candidate.repeat_conflict(&original),
            Some(RepeatConflict::Operation)
        );
    }

    // Successful (including empty) completion or release of exclusion without
    // repeat permission leaves exactly the same repeat-prevention binding.
    assert!(!original.blocks_writes(WriteExclusion::Released, backfill.writes()));
    assert_eq!(
        backfill.repeat_conflict(&original),
        Some(RepeatConflict::Operation)
    );
    let next = load("next-interval", &[]);
    assert_eq!(next.repeat_conflict(&original), None);
    assert!(original.blocks_writes(WriteExclusion::Held, next.writes()));
    assert!(!original.blocks_writes(WriteExclusion::Released, next.writes()));
}

#[test]
fn hold_covers_all_declared_outputs_and_shared_resources_but_not_independent_work() {
    let shared = WriteScope::Resource(key("warehouse-table"));
    let prior = ProtectedAdmission::new(
        operation("multi-output"),
        &[],
        writes(&[
            asset("a", None),
            asset("optional-b", Some("p1")),
            shared.clone(),
        ]),
    )
    .unwrap();
    // Ordinary writers also check these exclusions, even with a different or no
    // operation/app binding. Whole-asset scopes conflict with partition scopes
    // in both directions.
    for conflict in [
        asset("a", Some("p2")),
        asset("optional-b", None),
        asset("optional-b", Some("p1")),
        shared,
    ] {
        assert!(prior.blocks_writes(WriteExclusion::Held, &writes(&[conflict])));
    }
    assert!(!prior.blocks_writes(
        WriteExclusion::Held,
        &writes(&[asset("optional-b", Some("p2"))])
    ));
    assert!(!prior.blocks_writes(WriteExclusion::Held, &writes(&[asset("unrelated", None)])));
    assert!(!prior.blocks_writes(WriteExclusion::Held, &writes(&[])));
    assert!(!prior.blocks_writes(
        WriteExclusion::Held,
        &WriteSet::new(key("other"), prior.writes().scopes()).unwrap()
    ));
}

#[test]
fn explicit_processing_generation_is_a_distinct_binding_not_a_fence_or_override() {
    let first = load("merge-o1", &[batch("loader", 1, "feed:b1-v1")]);
    let rebuild = load("rebuild-o1", &[batch("loader", 2, "feed:b1-v1")]);
    assert_eq!(rebuild.repeat_conflict(&first), None);
    assert!(first.blocks_writes(WriteExclusion::Held, rebuild.writes()));
    let same_operation = load("merge-o1", &[batch("loader", 2, "feed:b1-v1")]);
    assert_eq!(
        same_operation.repeat_conflict(&first),
        Some(RepeatConflict::Operation)
    );
}

#[test]
fn keys_and_sets_fail_closed_at_bounded_validation() {
    assert!(StableKey::new(&"k".repeat(128)).is_ok());
    for invalid in ["", "s3://bucket/file", "not a key", &"k".repeat(129)] {
        assert!(StableKey::new(invalid).is_err());
    }
    assert!(ExactInputVersion::new(InputVersionKind::Materialization, "latest").is_err());
    let id = format!("materialization:sha256:{}", "a".repeat(64));
    assert_ne!(
        ExactInputVersion::new(InputVersionKind::Materialization, &id).unwrap(),
        ExactInputVersion::new(InputVersionKind::AcceptedBatch, &id).unwrap(),
    );

    let mut apps: Vec<_> = (0..MAX_APPLICATIONS)
        .map(|i| batch("loader", 1, &format!("feed:b{i}")))
        .collect();
    let mut scopes: Vec<_> = (0..MAX_WRITE_SCOPES)
        .map(|i| asset("target", Some(&format!("p{i}"))))
        .collect();
    let max_writes = writes(&scopes);
    assert!(ProtectedAdmission::new(operation("bounded"), &apps, max_writes.clone()).is_ok());
    apps.push(batch("loader", 1, "extra"));
    scopes.push(asset("extra", None));
    assert_eq!(
        WriteSet::new(key("prod"), &scopes),
        Err(Error("PROTECTED_SET_LIMIT"))
    );
    assert_eq!(
        ProtectedAdmission::new(operation("bounded"), &apps, max_writes.clone()),
        Err(Error("PROTECTED_SET_LIMIT"))
    );
    assert_eq!(
        ProtectedAdmission::new(
            operation("bounded"),
            &[apps[0].clone(), apps[0].clone()],
            max_writes.clone()
        ),
        Err(Error("DUPLICATE_PROTECTED_BINDING"))
    );
    assert_eq!(
        WriteSet::new(key("prod"), &[scopes[0].clone(), scopes[0].clone()]),
        Err(Error("DUPLICATE_PROTECTED_BINDING"))
    );
    apps[0].namespace = key("other");
    assert_eq!(
        ProtectedAdmission::new(operation("bounded"), &apps[..1], max_writes),
        Err(Error("PROTECTED_NAMESPACE_MISMATCH"))
    );
    assert_eq!(
        ProtectedAdmission::new(operation("bounded"), &[], writes(&[])),
        Err(Error("MISSING_PROTECTED_WRITE_SCOPES"))
    );
}
