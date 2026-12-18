use flow_model::{
    identity::blob_digest,
    native_task::{Invocation, InvocationId, LossPolicy, Rejection},
    ordinary_retry::RetryPolicy,
    preview_submission::{PreviewSubmission, validate_preview_plan},
};

fn invocation(task: &str) -> Invocation {
    let revision = blob_digest(b"definition");
    Invocation {
        id: InvocationId {
            run: "a-run".into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(task.as_bytes()),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn root(invocation: &Invocation) -> PreviewSubmission<'_> {
    PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    }
}

#[test]
fn accepts_topological_plan_with_canonical_edges_and_optional_retry() {
    let (z, a, join) = (invocation("z"), invocation("a"), invocation("join"));
    let predecessors = ["a".into(), "z".into()];
    let tasks = [
        root(&z),
        root(&a),
        PreviewSubmission {
            invocation: &join,
            predecessors: &predecessors,
            retry: Some(RetryPolicy::fixed(60_000)),
        },
    ];
    assert_eq!(validate_preview_plan(&tasks), Ok(()));
}

#[test]
fn enforces_task_count_bounds() {
    // The whole-plan ceiling; runners apply a lower configurable limit.
    let count = flow_model::preview_submission::MAX_PLAN_TASKS + 1;
    let invocations: Vec<_> = (0..count)
        .map(|n| invocation(&format!("t{n:06}")))
        .collect();
    let mut tasks: Vec<_> = invocations.iter().map(root).collect();
    let predecessors: Vec<_> = invocations[..63]
        .iter()
        .map(|i| i.id.task.clone())
        .collect();
    tasks[63].predecessors = &predecessors;
    assert_eq!(validate_preview_plan(&[]), Err(Rejection::Invalid));
    assert_eq!(validate_preview_plan(&tasks[..64]), Ok(()));
    assert_eq!(validate_preview_plan(&tasks[..count - 1]), Ok(()));
    assert_eq!(validate_preview_plan(&tasks), Err(Rejection::Invalid));
}

#[test]
fn rejects_noncanonical_and_non_topological_edges() {
    let (a, b, c) = (invocation("a"), invocation("b"), invocation("c"));
    for predecessors in [
        &["b", "a"][..],
        &["a", "a"],
        &["c"],
        &["unknown"],
        &["invalid key"],
    ] {
        let predecessors: Vec<_> = predecessors.iter().map(|s| s.to_string()).collect();
        let child = PreviewSubmission {
            predecessors: &predecessors,
            ..root(&c)
        };
        assert_eq!(
            validate_preview_plan(&[root(&a), root(&b), child]),
            Err(Rejection::Invalid),
            "{predecessors:?}"
        );
    }
    let predecessors = ["b".into()];
    let child = PreviewSubmission {
        predecessors: &predecessors,
        ..root(&c)
    };
    assert_eq!(
        validate_preview_plan(&[root(&a), child, root(&b)]),
        Err(Rejection::Invalid)
    );
    assert_eq!(
        validate_preview_plan(&[root(&a), root(&a)]),
        Err(Rejection::Invalid)
    );
}

#[test]
fn rejects_invalid_or_mixed_invocation_pins_and_policies() {
    let (a, b) = (invocation("a"), invocation("b"));
    for change in [
        |i: &mut Invocation| i.id.task = "bad task".into(),
        |i: &mut Invocation| i.inputs = "not a digest".into(),
        |i: &mut Invocation| i.definition = blob_digest(b"other-definition"),
        |i: &mut Invocation| i.id.run = "other-run".into(),
        |i: &mut Invocation| {
            i.definition = blob_digest(b"other-revision");
            i.id.revision = i.definition.clone();
        },
        |i: &mut Invocation| i.output_contract = blob_digest(b"other-output"),
        |i: &mut Invocation| i.loss_policy = LossPolicy::RetrySafe,
    ] {
        let mut changed = b.clone();
        change(&mut changed);
        assert_eq!(
            validate_preview_plan(&[root(&a), root(&changed)]),
            Err(Rejection::Invalid),
            "{changed:?}"
        );
    }
    for delay_ms in [0, 60_001] {
        let task = PreviewSubmission {
            retry: Some(RetryPolicy::fixed(delay_ms)),
            ..root(&b)
        };
        assert_eq!(validate_preview_plan(&[task]), Err(Rejection::Invalid));
    }
}
