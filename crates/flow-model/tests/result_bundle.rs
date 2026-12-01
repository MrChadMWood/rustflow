use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    check::{CheckSubject, Verdict},
    identity::blob_digest,
    native_task::OutcomeStatus,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        AssetWriteScope, CheckSlot, CheckedOutputContract, Coverage, EmptyOutputContract,
        EmptyOutputSlot, MaterializedOutputContract, MixedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle, ReturnValue,
        ScopedOutputSlot, late_reported_output_contract,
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

fn slot(n: usize) -> EmptyOutputSlot {
    EmptyOutputSlot {
        asset: format!("asset-{n}"),
        binding: id("asset_binding", 1),
        coordinate: id("asset_coordinate", n),
    }
}

fn scope(asset: &str, partition: Option<&str>) -> AssetWriteScope {
    AssetWriteScope {
        asset: StableKey::new(asset).unwrap(),
        partition: partition.map(|key| StableKey::new(key).unwrap()),
    }
}

fn scoped_slot(n: usize, asset: &str, partition: Option<&str>) -> ScopedOutputSlot {
    ScopedOutputSlot {
        coordinate: id("asset_coordinate", n),
        binding: id("asset_binding", 1),
        scope: scope(asset, partition),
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

fn check_slot(commit: &str, check: &ProposedCheck) -> CheckSlot {
    CheckSlot {
        contract: check.contract.clone(),
        subject_commit: commit.into(),
        subject: check.subject.clone(),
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
fn scoped_materialized_pin_preserves_whole_encoding_and_derives_exact_writes() {
    let old = MaterializedOutputContract::new(vec![slot(2), slot(1)]).unwrap();
    let whole = MaterializedOutputContract::new_scoped(vec![
        scoped_slot(1, "asset-1", None),
        scoped_slot(2, "asset-2", None),
    ])
    .unwrap();
    assert!(!whole.is_sliced());
    assert_eq!(whole.canonical_json(), old.canonical_json());
    assert_eq!(whole.digest(), old.digest());
    assert_eq!(whole.writes(WS).unwrap(), old.writes(WS).unwrap());
    assert!(CheckedOutputContract::new(whole, vec![check_slot("prior", &check(1))]).is_ok());

    let first = scoped_slot(1, "asset-1", Some("day-1"));
    let second = scoped_slot(2, "asset-1", Some("day-2"));
    let third = scoped_slot(3, "asset-3", None);
    let fourth = scoped_slot(4, "asset-1", Some("day-1"));
    let scoped = MaterializedOutputContract::new_scoped(vec![
        fourth.clone(),
        third.clone(),
        second.clone(),
        first.clone(),
    ])
    .unwrap();
    assert!(scoped.is_sliced());
    let canonical = scoped.canonical_json();
    assert_eq!(
        canonical,
        format!(
            r#"{{"format":"sliced-materialized-output-contract-v1","slots":{}}}"#,
            serde_json::to_string(&[&first, &second, &third, &fourth]).unwrap(),
        ),
    );
    let parsed = MaterializedOutputContract::parse(&canonical).unwrap();
    assert!(parsed.is_sliced());
    assert_eq!(scoped.digest(), parsed.digest());
    let write = |asset, partition| {
        let AssetWriteScope { asset, partition } = scope(asset, partition);
        WriteScope::Asset { asset, partition }
    };
    let writes =
        |scopes: &[WriteScope]| WriteSet::new(StableKey::new(WS).unwrap(), scopes).unwrap();
    let exact = parsed.writes(WS).unwrap();
    assert_eq!(
        exact,
        writes(&[
            write("asset-1", Some("day-1")),
            write("asset-1", Some("day-2")),
            write("asset-3", None)
        ])
    );
    assert!(exact.overlaps(&writes(&[write("asset-1", None)])));
    assert!(!exact.overlaps(&writes(&[write("asset-1", Some("day-3"))])));

    let swapped = MaterializedOutputContract::new_scoped(vec![
        scoped_slot(1, "asset-1", Some("day-2")),
        scoped_slot(2, "asset-1", Some("day-1")),
        third,
        fourth,
    ])
    .unwrap();
    assert_ne!(swapped.digest(), scoped.digest());
    assert_eq!(swapped.writes(WS).unwrap(), exact);
    assert!(
        CheckedOutputContract::new(scoped.clone(), vec![check_slot("prior", &check(1))]).is_err()
    );

    let artifact = ArtifactRef::local(WS, &blob_digest(b""), 0).unwrap();
    let outputs: Vec<_> = (1..=4)
        .rev()
        .map(|n| entry(n, Coverage::Materialized(artifact.clone())))
        .collect();
    assert!(parsed.matches(&success(None, outputs.clone(), vec![]).unwrap()));
    let mut misbound = outputs.clone();
    misbound[0].binding = id("asset_binding", 2);
    for wrong in [misbound, outputs[1..].to_vec()] {
        assert!(!parsed.matches(&success(None, wrong, vec![]).unwrap()));
    }
    assert!(!parsed.matches(&success(None, outputs, vec![check(1)]).unwrap()));
}

#[test]
fn scoped_materialized_pin_rejects_malformed_or_noncanonical_encodings() {
    let a = scoped_slot(1, "asset-1", Some("day-1"));
    let b = scoped_slot(2, "asset-1", Some("day-2"));
    let canonical = MaterializedOutputContract::new_scoped(vec![b.clone(), a.clone()])
        .unwrap()
        .canonical_json();
    let pin =
        |slots| format!(r#"{{"format":"sliced-materialized-output-contract-v1","slots":{slots}}}"#);
    for raw in [
        format!(" {canonical}"),
        canonical.replace("contract-v1", "contract-v2"),
        canonical.replace(r#""partition":"day-1""#, r#""partition":1"#),
        canonical.replace(r#","partition":"day-1""#, ""),
        canonical.replace(
            r#""partition":"day-1""#,
            r#""partition":null,"partition":"day-1""#,
        ),
        canonical.replace(r#""asset":"asset-1""#, r#""asset":"bad key""#),
        canonical.replace(r#""partition":"day-1""#, r#""partition":"""#),
        canonical.replace(r#""asset":"asset-1""#, r#""extra":null,"asset":"asset-1""#),
        pin(serde_json::to_string(&[&b, &a]).unwrap()),
        pin(serde_json::to_string(&[&a, &a]).unwrap()),
        pin(serde_json::to_string(&[scoped_slot(1, "asset-1", None)]).unwrap()),
    ] {
        assert_ne!(raw, canonical);
        assert!(MaterializedOutputContract::parse(&raw).is_err(), "{raw}");
    }
    assert!(MaterializedOutputContract::new_scoped(vec![]).is_err());
    let long_key = "p".repeat(128);
    assert_eq!(
        MaterializedOutputContract::new_scoped(
            (1..=64)
                .map(|n| scoped_slot(n, &long_key, Some(&long_key)))
                .collect()
        )
        .err(),
        Some(Error("RESOURCE_LIMIT")),
    );
    assert!(EmptyOutputContract::parse(&canonical).is_err());
    assert!(MixedOutputContract::parse(&canonical).is_err());
    assert!(CheckedOutputContract::parse(&canonical).is_err());
}

#[test]
fn late_report_binds_scope_and_exact_artifact_but_projects_no_managed_output() {
    let make = |partition, version| {
        let artifact =
            ArtifactRef::s3(WS, &blob_digest(b"x"), 1, "managed-bucket", version).unwrap();
        entry(
            1,
            Coverage::LateReportedMaterialization {
                scope: scope("asset-1", partition),
                artifact,
            },
        )
    };
    let one = make(Some("day-1"), "version-1");
    let reference = match &one.coverage {
        Coverage::LateReportedMaterialization { artifact, .. } => artifact,
        _ => unreachable!(),
    };
    let late = success(None, vec![one.clone()], vec![]).unwrap();
    assert_eq!(
        late.late_reported_materializations(),
        Some(std::slice::from_ref(&one))
    );
    assert_eq!(late.artifacts().collect::<Vec<_>>(), vec![reference]);
    assert!(!late.is_inline_ordinary());
    assert!(late.empty_outputs().is_none());
    assert!(late.mixed_outputs().is_none());
    assert!(late.materialized_outputs().is_none());
    assert!(late.checked_materialized_outputs().is_none());
    assert!(NativeMaterialization::from_accepted_bundle("late", &late).is_empty());
    assert!(
        !MaterializedOutputContract::new_scoped(vec![scoped_slot(1, "asset-1", Some("day-1"))])
            .unwrap()
            .matches(&late)
    );
    assert_eq!(ResultBundle::parse(late.canonical_bytes()).unwrap(), late);

    let mut whole = make(None, "version-1");
    for altered in [
        whole.clone(),
        make(Some("day-2"), "version-1"),
        make(Some("day-1"), "version-2"),
        entry(1, Coverage::Materialized(reference.clone())),
    ] {
        assert_ne!(
            success(None, vec![altered], vec![])
                .unwrap()
                .outcome_digest(),
            late.outcome_digest()
        );
    }
    whole.coordinate = id("asset_coordinate", 2);
    let batch = success(None, vec![whole.clone(), one.clone()], vec![]).unwrap();
    assert_eq!(batch, success(None, vec![one, whole], vec![]).unwrap());
    assert_eq!(ResultBundle::parse(batch.canonical_bytes()).unwrap(), batch);
    assert_eq!(
        late_reported_output_contract(),
        blob_digest(b"rustflow/late-reported-output-contract/v1\0")
    );
}

#[test]
fn late_report_is_strict_and_cannot_mix_with_returns_checks_or_managed_coverage() {
    let artifact = ArtifactRef::local(WS, &blob_digest(b""), 0).unwrap();
    let late = entry(
        1,
        Coverage::LateReportedMaterialization {
            scope: scope("asset-1", Some("day-1")),
            artifact: artifact.clone(),
        },
    );
    for (ret, outputs, checks) in [
        (Some(ReturnValue::Null), vec![late.clone()], vec![]),
        (None, vec![late.clone()], vec![check(1)]),
        (
            None,
            vec![late.clone(), entry(2, Coverage::CompletedEmpty)],
            vec![],
        ),
        (
            None,
            vec![late.clone(), entry(2, Coverage::Materialized(artifact))],
            vec![],
        ),
        (None, vec![late.clone(), late.clone()], vec![]),
    ] {
        assert!(success(ret, outputs, checks).is_err());
    }
    let foreign = ArtifactRef::local(
        "workspace:r128:00000000000000000000000000000000",
        &blob_digest(b""),
        0,
    )
    .unwrap();
    assert_eq!(
        success(
            None,
            vec![entry(
                1,
                Coverage::LateReportedMaterialization {
                    scope: scope("asset-1", None),
                    artifact: foreign
                }
            )],
            vec![]
        ),
        Err(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );

    let bundle = success(None, vec![late], vec![]).unwrap();
    let raw = std::str::from_utf8(bundle.canonical_bytes()).unwrap();
    for malformed in [
        raw.replace(
            r#"{"asset":"asset-1","partition":"day-1"}"#,
            r#"["asset-1","day-1"]"#,
        ),
        raw.replace(r#","partition":"day-1""#, ""),
        raw.replace(r#""partition":"day-1""#, r#""partition":true"#),
        raw.replace(r#""partition":"day-1""#, r#""partition":"bad key""#),
        raw.replace(
            r#""partition":"day-1""#,
            r#""partition":null,"partition":"day-1""#,
        ),
        raw.replace(r#""asset":"asset-1""#, r#""asset":"asset-1","extra":null"#),
        raw.replace(r#""scope":"#, r#""extra":"#),
        raw.replace(r#""returned":null"#, r#""returned":{"kind":"null"}"#),
        raw.replace(
            r#""kind":"late_reported_materialization""#,
            r#""kind":"materialized""#,
        ),
    ] {
        assert_ne!(malformed, raw);
        assert!(
            ResultBundle::parse(malformed.as_bytes()).is_err(),
            "{malformed}"
        );
    }
}

#[test]
fn checked_output_pin_is_strict_bounded_and_disjoint() {
    let slots = vec![slot(2), slot(1)];
    let outputs = MaterializedOutputContract::new(slots.clone()).unwrap();
    let first = check_slot("prior-1", &check(1));
    let second = check_slot("prior-2", &check(2));
    let pin =
        CheckedOutputContract::new(outputs.clone(), vec![second.clone(), first.clone()]).unwrap();
    let canonical = pin.canonical_json();
    assert_eq!(
        canonical,
        format!(
            r#"{{"format":"checked-output-contract-v1","slots":{},"checks":[{},{}]}}"#,
            outputs.canonical_json(),
            serde_json::to_string(&first).unwrap(),
            serde_json::to_string(&second).unwrap(),
        )
    );
    let parsed = CheckedOutputContract::parse(&canonical).unwrap();
    assert_eq!(parsed.check_slots(), &[first.clone(), second.clone()]);
    assert_eq!(parsed.digest(), pin.digest());
    let reordered =
        CheckedOutputContract::new(outputs.clone(), vec![first.clone(), second.clone()]).unwrap();
    assert_eq!(pin.digest(), reordered.digest());
    assert_eq!(pin.writes(WS).unwrap(), outputs.writes(WS).unwrap());
    assert_ne!(pin.digest(), outputs.digest());
    let mixed = MixedOutputContract::new(slots, &slot(1).coordinate).unwrap();
    assert_ne!(pin.digest(), mixed.digest());
    assert!(EmptyOutputContract::parse(&canonical).is_err());
    assert!(MaterializedOutputContract::parse(&canonical).is_err());
    assert!(MixedOutputContract::parse(&canonical).is_err());
    assert!(CheckedOutputContract::parse(&mixed.canonical_json()).is_err());
    assert!(CheckedOutputContract::parse(&outputs.canonical_json()).is_err());

    for raw in [
        format!(" {canonical}"),
        canonical.replace("contract-v1", "contract-v2"),
        canonical.replace(r#""slots":"#, r#""extra":null,"slots":"#),
        canonical.replace(r#""subject_commit":"#, r#""typo":"#),
        canonical.replace(
            r#""subject_commit":"#,
            r#""subject_commit":"shadow","subject_commit":"#,
        ),
        canonical.replace(r#""result_id":"#, r#""extra":null,"result_id":"#),
        canonical.replace(
            &format!(
                "{},{}",
                serde_json::to_string(&first).unwrap(),
                serde_json::to_string(&second).unwrap(),
            ),
            &format!(
                "{},{}",
                serde_json::to_string(&second).unwrap(),
                serde_json::to_string(&first).unwrap(),
            ),
        ),
    ] {
        assert!(CheckedOutputContract::parse(&raw).is_err(), "{raw}");
    }
    assert!(CheckedOutputContract::new(outputs.clone(), vec![]).is_err());
    let many = |count| {
        (1..=count)
            .map(|n| check_slot("prior", &check(n)))
            .collect()
    };
    let at_limit = CheckedOutputContract::new(outputs.clone(), many(64)).unwrap();
    assert!(CheckedOutputContract::parse(&at_limit.canonical_json()).is_ok());
    assert!(CheckedOutputContract::new(outputs.clone(), many(65)).is_err());
    let mut altered = first.clone();
    altered.subject.result_id = id("result", 3);
    assert!(CheckedOutputContract::new(outputs.clone(), vec![first.clone(), altered]).is_err());
    let mut altered = first.clone();
    altered.subject_commit = "other-prior".into();
    assert_ne!(
        pin.digest(),
        CheckedOutputContract::new(outputs.clone(), vec![altered.clone(), second])
            .unwrap()
            .digest()
    );
    assert!(CheckedOutputContract::new(outputs.clone(), vec![first, altered.clone()]).is_err());
    altered.subject_commit = "not a key".into();
    assert!(CheckedOutputContract::new(outputs, vec![altered]).is_err());
    let spacious_outputs = MaterializedOutputContract::new((1..=64).map(slot).collect()).unwrap();
    assert_eq!(
        CheckedOutputContract::new(spacious_outputs, many(64)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        CheckedOutputContract::parse(&" ".repeat(24 * 1024 + 1)).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn checked_output_requires_exact_output_and_subject_slots_without_gating_on_verdict() {
    let artifact = ArtifactRef::local(WS, &blob_digest(b"prior"), 5).unwrap();
    let prior = success(
        None,
        vec![entry(1, Coverage::Materialized(artifact))],
        vec![],
    )
    .unwrap();
    let prior_materialization = &NativeMaterialization::from_accepted_bundle("prior", &prior)[0];
    let checked = ProposedCheck {
        contract: id("contract", 1),
        subject: prior_materialization.check_subject(),
        verdict: Verdict::Fail,
    };
    let sibling = ProposedCheck {
        contract: id("contract", 2),
        ..checked.clone()
    };
    let outputs = MaterializedOutputContract::new(vec![slot(1)]).unwrap();
    let contract = CheckedOutputContract::new(
        outputs.clone(),
        vec![check_slot("prior", &sibling), check_slot("prior", &checked)],
    )
    .unwrap();
    let artifact = ArtifactRef::local(WS, &blob_digest(b"new"), 3).unwrap();
    let output = entry(1, Coverage::Materialized(artifact));
    let with = |check: ProposedCheck| {
        success(None, vec![output.clone()], vec![sibling.clone(), check]).unwrap()
    };
    let bundle = with(checked.clone());
    assert!(contract.matches(&bundle));
    assert!(!outputs.matches(&bundle));
    assert_eq!(
        bundle.checked_materialized_outputs(),
        Some(std::slice::from_ref(&output))
    );
    assert!(bundle.materialized_outputs().is_none());
    assert!(bundle.empty_outputs().is_none());
    assert!(bundle.mixed_outputs().is_none());
    assert!(!bundle.is_inline_ordinary());
    assert_eq!(bundle.status(), OutcomeStatus::Succeeded);
    assert_eq!(bundle.artifacts().count(), 1);

    let records = NativeMaterialization::from_accepted_bundle("current", &bundle);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].coordinate, output.coordinate);
    assert_ne!(records[0].check_subject(), checked.subject);
    assert_eq!(records[0].commit, "current");
    let parsed = ResultBundle::parse(bundle.canonical_bytes()).unwrap();
    assert_eq!(
        NativeMaterialization::from_accepted_bundle("current", &parsed),
        records
    );

    let mut alternate = checked.clone();
    alternate.verdict = Verdict::Pass;
    let passed = with(alternate);
    assert!(contract.matches(&passed));
    assert_ne!(passed.outcome_digest(), bundle.outcome_digest());
    let mut alternate = checked.clone();
    alternate.subject.result_id = id("result", 4);
    let wrong_subject = with(alternate);
    assert!(!contract.matches(&wrong_subject));
    assert_ne!(wrong_subject.outcome_digest(), bundle.outcome_digest());
    let mut alternate = checked.clone();
    alternate.subject.materialization_id = id("materialization", 4);
    assert!(!contract.matches(&with(alternate)));
    let mut alternate = checked.clone();
    alternate.contract = id("contract", 4);
    assert!(!contract.matches(&with(alternate)));

    let mut another_binding = output.clone();
    another_binding.binding = id("asset_binding", 2);
    let mut another_coordinate = output.clone();
    another_coordinate.coordinate = id("asset_coordinate", 2);
    let checks = vec![sibling, checked];
    for outputs in [
        vec![another_coordinate.clone()],
        vec![another_binding],
        vec![output.clone(), another_coordinate],
    ] {
        let other = success(None, outputs, checks.clone()).unwrap();
        assert!(other.checked_materialized_outputs().is_some());
        assert!(!contract.matches(&other));
    }
    let short = success(None, vec![output.clone()], vec![checks[0].clone()]).unwrap();
    assert!(!contract.matches(&short));
    let extra = success(None, vec![output], [checks, vec![check(4)]].concat()).unwrap();
    assert!(!contract.matches(&extra));
}

#[test]
fn checked_output_shape_refuses_returns_empty_coverage_and_unbounded_evidence() {
    let artifact = ArtifactRef::local(WS, &blob_digest(b""), 0).unwrap();
    let output = entry(1, Coverage::Materialized(artifact.clone()));
    let other = entry(2, Coverage::CompletedEmpty);
    for (ret, outputs, checks) in [
        (
            Some(ReturnValue::Null),
            vec![output.clone()],
            vec![check(1)],
        ),
        (None, vec![], vec![check(1)]),
        (None, vec![other.clone()], vec![check(1)]),
        (None, vec![output.clone(), other], vec![check(1)]),
        (None, vec![output.clone()], (1..=65).map(check).collect()),
        (
            None,
            (1..=65)
                .map(|n| entry(n, Coverage::Materialized(artifact.clone())))
                .collect(),
            vec![check(1)],
        ),
    ] {
        let bundle = success(ret, outputs, checks).unwrap();
        assert!(bundle.checked_materialized_outputs().is_none());
        assert!(NativeMaterialization::from_accepted_bundle("current", &bundle).is_empty());
    }
    let unchecked = success(None, vec![output], vec![]).unwrap();
    assert!(unchecked.checked_materialized_outputs().is_none());
    assert!(unchecked.materialized_outputs().is_some());
    assert_eq!(
        NativeMaterialization::from_accepted_bundle("current", &unchecked).len(),
        1
    );
    let failed = ResultBundle::new(WS, ProposedOutcome::Failed).unwrap();
    assert!(failed.checked_materialized_outputs().is_none());
}

#[test]
fn native_check_subject_result_binds_exact_materialization_and_artifact_identity() {
    let project = |workspace, commit, coordinate, version| {
        let artifact =
            ArtifactRef::s3(workspace, &blob_digest(b"v"), 1, "managed-bucket", version).unwrap();
        let bundle = ResultBundle::new(
            workspace,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![entry(coordinate, Coverage::Materialized(artifact))],
                checks: vec![],
            },
        )
        .unwrap();
        NativeMaterialization::from_accepted_bundle(commit, &bundle)
            .pop()
            .unwrap()
    };
    let accepted = project(WS, "commit", 1, "version-1");
    let subject = accepted.check_subject();
    subject.validate().unwrap();
    assert_eq!(
        subject,
        project(WS, "commit", 1, "version-1").check_subject()
    );
    assert_eq!(subject.materialization_id, accepted.id);
    for altered in [
        project(WS, "another-commit", 1, "version-1"),
        project(WS, "commit", 2, "version-1"),
        project(
            "workspace:r128:00000000000000000000000000000000",
            "commit",
            1,
            "version-1",
        ),
        project(WS, "commit", 1, "version-2"),
    ] {
        assert_ne!(subject.result_id, altered.check_subject().result_id);
    }
    let changed_version = project(WS, "commit", 1, "version-2");
    assert_eq!(subject.materialization_id, changed_version.id);
    assert_eq!(
        accepted.artifact.blob_digest(),
        changed_version.artifact.blob_digest()
    );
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
