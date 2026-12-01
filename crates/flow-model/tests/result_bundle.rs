use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    check::{CheckSubject, Verdict},
    identity::blob_digest,
    native_task::OutcomeStatus,
    result_bundle::{
        Coverage, EmptyOutputSlot, MixedOutputContract, NativeMaterialization, OutputEvidence,
        ProposedCheck, ProposedOutcome, ResultBundle, ReturnValue,
    },
};
use serde_json::{Value, json};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

fn id(domain: &str, n: usize) -> String {
    format!("{domain}:sha256:{n:064x}")
}

fn entry(n: usize, coverage: Coverage) -> OutputEvidence {
    OutputEvidence {
        binding: id("asset_binding", 1),
        coordinate: id("asset_coordinate", n),
        coverage,
    }
}

fn check(n: usize) -> ProposedCheck {
    ProposedCheck {
        contract: id("contract", 1),
        subject: CheckSubject {
            materialization_id: id("materialization", n),
            result_id: id("result", n),
        },
        verdict: Verdict::Fail,
    }
}

fn success(
    returned: Option<ReturnValue>,
    outputs: Vec<OutputEvidence>,
    checks: Vec<ProposedCheck>,
) -> Result<ResultBundle, Error> {
    ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned,
            outputs,
            checks,
        },
    )
}

#[test]
fn outcome_and_evidence_are_distinct() {
    let empty = success(None, vec![], vec![]).unwrap();
    let null = success(Some(ReturnValue::Null), vec![], vec![]).unwrap();
    let falsy = success(Some(ReturnValue::Bool(false)), vec![], vec![]).unwrap();
    assert_eq!(
        falsy.canonical_bytes(),
        br#"{"checks":[],"format":"result-bundle-v1","outputs":[],"returned":{"kind":"bool","value":false},"status":"SUCCEEDED","workspace":"workspace:r128:0123456789abcdef0123456789abcdef"}"#,
    );
    assert_eq!(
        falsy.outcome_digest(),
        "sha256:474d236d99968645b0fbd1ee96b95f3f5221c5aabf73fd4db51141089953bcc0",
    );
    let fail = ResultBundle::new(WS, ProposedOutcome::Failed).unwrap();
    let completed_empty = success(None, vec![entry(1, Coverage::CompletedEmpty)], vec![]).unwrap();
    let artifact = ArtifactRef::local(WS, &blob_digest(b""), 0).unwrap();
    let materialized = success(
        None,
        vec![entry(1, Coverage::Materialized(artifact))],
        vec![],
    )
    .unwrap();
    let checked = success(None, vec![], vec![check(1)]).unwrap();
    let cases = [
        empty,
        null,
        falsy,
        completed_empty,
        materialized,
        checked,
        fail,
    ];
    let mut digests = std::collections::BTreeSet::new();
    for (index, bundle) in cases.iter().enumerate() {
        assert!(digests.insert(bundle.outcome_digest()));
        assert_eq!(
            bundle.outcome_digest(),
            blob_digest(bundle.canonical_bytes())
        );
        assert_eq!(
            &ResultBundle::parse(bundle.canonical_bytes()).unwrap(),
            bundle
        );
        assert_eq!(
            bundle.status(),
            if index == cases.len() - 1 {
                OutcomeStatus::Failed
            } else {
                OutcomeStatus::Succeeded
            }
        );
    }
    assert_eq!(cases[3].artifacts().count(), 0);
    assert_eq!(cases[4].artifacts().count(), 1);
    assert_eq!(cases[6].artifacts().count(), 0);
}

#[test]
fn mixed_output_pin_binds_coverage_kind_and_projects_only_the_materialization() {
    let slot = |n| EmptyOutputSlot {
        asset: format!("asset-{n}"),
        binding: id("asset_binding", 1),
        coordinate: id("asset_coordinate", n),
    };
    let one = slot(1);
    let two = slot(2);
    let contract =
        MixedOutputContract::new(vec![two.clone(), one.clone()], &one.coordinate).unwrap();
    let swapped = MixedOutputContract::new(vec![one, two.clone()], &two.coordinate).unwrap();
    let canonical = contract.canonical_json();
    assert_ne!(contract.digest(), swapped.digest());
    assert_eq!(
        MixedOutputContract::parse(&canonical).unwrap().digest(),
        contract.digest()
    );
    assert!(MixedOutputContract::parse(&format!(" {canonical}")).is_err());
    let materialized =
        Coverage::Materialized(ArtifactRef::local(WS, &blob_digest(b""), 0).unwrap());
    let bundle = success(
        None,
        vec![entry(2, materialized), entry(1, Coverage::CompletedEmpty)],
        vec![],
    )
    .unwrap();
    assert!(contract.matches(&bundle));
    assert!(!swapped.matches(&bundle));
    assert!(bundle.empty_outputs().is_none());
    assert!(bundle.materialized_outputs().is_none());
    let records = NativeMaterialization::from_accepted_bundle("commit", &bundle);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].coordinate, two.coordinate);
    assert_eq!(records[0].commit, "commit");
}

#[test]
fn inline_scalars_have_distinct_exact_encodings_and_no_semantic_evidence() {
    let mut digests = std::collections::BTreeSet::new();
    for (value, returned) in [
        (ReturnValue::Null, r#"{"kind":"null"}"#),
        (ReturnValue::Bool(false), r#"{"kind":"bool","value":false}"#),
        (ReturnValue::Bool(true), r#"{"kind":"bool","value":true}"#),
        (ReturnValue::Integer(0), r#"{"kind":"integer","value":0}"#),
        (ReturnValue::Integer(1), r#"{"kind":"integer","value":1}"#),
        (
            ReturnValue::Integer(i64::MIN),
            r#"{"kind":"integer","value":-9223372036854775808}"#,
        ),
        (
            ReturnValue::Integer(i64::MAX),
            r#"{"kind":"integer","value":9223372036854775807}"#,
        ),
    ] {
        let bundle = success(Some(value.clone()), vec![], vec![]).unwrap();
        assert!(bundle.is_inline_ordinary());
        assert_eq!(bundle.artifacts().count(), 0);
        assert!(digests.insert(bundle.outcome_digest()));
        let expected = format!(
            r#"{{"checks":[],"format":"result-bundle-v1","outputs":[],"returned":{returned},"status":"SUCCEEDED","workspace":"{WS}"}}"#
        );
        assert_eq!(bundle.canonical_bytes(), expected.as_bytes());
        let reordered = format!(
            r#"{{ "returned": {returned}, "outputs": [], "workspace":"{WS}", "status":"SUCCEEDED", "checks":[], "format":"result-bundle-v1" }}"#
        );
        assert_eq!(ResultBundle::parse(reordered.as_bytes()).unwrap(), bundle);
        for (outputs, checks) in [
            (vec![entry(1, Coverage::CompletedEmpty)], vec![]),
            (vec![], vec![check(1)]),
        ] {
            let mixed = success(Some(value.clone()), outputs, checks).unwrap();
            assert!(!mixed.is_inline_ordinary());
            assert!(mixed.empty_outputs().is_none());
            assert!(mixed.materialized_outputs().is_none());
        }
    }
    assert!(!success(None, vec![], vec![]).unwrap().is_inline_ordinary());
}

#[test]
fn integer_returns_do_not_coerce_other_json_values() {
    let parse_return = |returned: &str| {
        ResultBundle::parse(
            format!(
                r#"{{"format":"result-bundle-v1","workspace":"{WS}","status":"SUCCEEDED","returned":{returned},"outputs":[],"checks":[]}}"#
            )
            .as_bytes(),
        )
    };
    for value in [
        "-9223372036854775809",
        "9223372036854775808",
        "18446744073709551616",
        "-0",
        "1.0",
        "1e0",
        "true",
        "null",
        r#""1""#,
    ] {
        assert!(
            parse_return(&format!(r#"{{"kind":"integer","value":{value}}}"#)).is_err(),
            "accepted {value}"
        );
    }
    assert_eq!(
        parse_return(r#"{"kind":"integer","value":0,"\u0076alue":9223372036854775807}"#),
        Err(Error("DUPLICATE_KEY"))
    );
    for returned in [
        r#"{"kind":"integer"}"#,
        r#"{"kind":"integer","value":1,"extra":null}"#,
        r#"{"kind":"bool","value":1}"#,
    ] {
        assert_eq!(parse_return(returned), Err(Error("INVALID_RESULT_BUNDLE")));
    }
}

#[test]
fn digest_normalizes_set_order_but_binds_exact_artifacts_and_check_subject() {
    let bytes = blob_digest(b"text");
    let artifact = |v| ArtifactRef::s3(WS, &bytes, 4, "managed-bucket", v).unwrap();
    let proposal = |version, target: ProposedCheck| {
        success(
            Some(ReturnValue::Artifact(artifact("return-v1"))),
            vec![
                entry(2, Coverage::CompletedEmpty),
                entry(1, Coverage::Materialized(artifact(version))),
            ],
            vec![check(2), target],
        )
        .unwrap()
    };
    let first = proposal("v1", check(1));
    let refs: Vec<_> = first
        .artifacts()
        .map(|r| r.s3_object().unwrap().version_id)
        .collect();
    assert_eq!(refs, ["return-v1", "v1"]);
    let mut reversed: Value = serde_json::from_slice(first.canonical_bytes()).unwrap();
    reversed["outputs"].as_array_mut().unwrap().reverse();
    reversed["checks"].as_array_mut().unwrap().reverse();
    assert_eq!(
        ResultBundle::parse(&serde_json::to_vec_pretty(&reversed).unwrap()).unwrap(),
        first
    );
    assert_ne!(
        proposal("v2", check(1)).outcome_digest(),
        first.outcome_digest()
    );
    let mut different_check = check(1);
    different_check.subject.result_id = id("result", 3);
    assert_ne!(
        proposal("v1", different_check).outcome_digest(),
        first.outcome_digest()
    );
}

#[test]
fn refuses_provisional_success_evidence_on_failure_and_unbounded_or_ambiguous_input() {
    let mut failed = json!({"format":"result-bundle-v1", "workspace":WS,"status":"FAILED"});
    failed["outputs"] = json!([]);
    assert_eq!(
        ResultBundle::parse(failed.to_string().as_bytes()),
        Err(Error("INVALID_RESULT_BUNDLE"))
    );
    failed.as_object_mut().unwrap().remove("outputs");
    failed["error"] = json!("raw exceptions are not allowed");
    assert_eq!(
        ResultBundle::parse(failed.to_string().as_bytes()),
        Err(Error("INVALID_RESULT_BUNDLE"))
    );

    assert_eq!(
        success(None, vec![entry(1, Coverage::CompletedEmpty); 2], vec![]),
        Err(Error("DUPLICATE_RESULT_EVIDENCE"))
    );
    let mut conflict = check(1);
    conflict.verdict = Verdict::Pass;
    assert_eq!(
        success(None, vec![], vec![check(1), conflict]),
        Err(Error("DUPLICATE_RESULT_EVIDENCE"))
    );
    let other = ArtifactRef::local(
        "workspace:r128:00000000000000000000000000000000",
        &blob_digest(b""),
        0,
    )
    .unwrap();
    assert_eq!(
        success(None, vec![entry(1, Coverage::Materialized(other))], vec![]),
        Err(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );

    let maximal: Vec<_> = (0..256)
        .map(|n| entry(n, Coverage::CompletedEmpty))
        .collect();
    let admitted = success(None, maximal.clone(), vec![]).unwrap();
    assert!(ResultBundle::parse(admitted.canonical_bytes()).is_ok());
    assert_eq!(
        success(None, maximal, vec![check(1)]),
        Err(Error("RESOURCE_LIMIT"))
    );
    let mut offered: Value = serde_json::from_slice(admitted.canonical_bytes()).unwrap();
    offered["checks"] = json!([check(1)]);
    assert_eq!(
        ResultBundle::parse(offered.to_string().as_bytes()),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        ResultBundle::parse(&vec![b' '; 128 * 1024 + 1]),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        ResultBundle::parse(br#"{"status":"FAILED","status":"SUCCEEDED"}"#),
        Err(Error("DUPLICATE_KEY"))
    );
}
