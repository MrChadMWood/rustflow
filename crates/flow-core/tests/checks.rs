use flow_core::check::{evaluate, implementation_id, require_exact_pass};
use flow_model::{
    Error, Limits,
    check::{CheckContract, CheckEvidence, CheckSubject, EvaluationContext, Predicate, Verdict},
    identity,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 4096,
    }
}
fn id(domain: &str, digit: char) -> String {
    format!("{domain}:sha256:{}", digit.to_string().repeat(64))
}
fn contract() -> CheckContract {
    CheckContract {
        kind: flow_model::check::CONTRACT_KIND.to_owned(),
        revision: "1".to_owned(),
        subjects: vec!["left".to_owned(), "right".to_owned()],
        predicate: Predicate::SubjectsEqual {
            left: "left".to_owned(),
            right: "right".to_owned(),
        },
    }
}
fn result(value: Value) -> Value {
    let payload = json!({"codec":"json","codec_version":"1","schema_id":null,"value":value,"blob_digest":null,
        "byte_count":identity::canonical(&value,limits()).unwrap().len().to_string()});
    json!({"schema_version":1,"record_type":"result","record_id":identity::content_id("result",&payload,limits()).unwrap(),"payload":payload})
}

#[test]
fn independent_checks_preserve_typed_null_numeric_and_full_multi_subject_meaning() {
    let mut subjects = BTreeMap::from([
        (
            "left".to_owned(),
            result(json!({"tag":"int","decimal":"1"})),
        ),
        (
            "right".to_owned(),
            result(json!({"tag":"int","decimal":"1"})),
        ),
    ]);
    assert_eq!(
        evaluate(&contract(), &subjects, limits()),
        Ok(Verdict::Pass)
    );
    subjects.insert(
        "right".to_owned(),
        result(json!({"tag":"text","value":"1"})),
    );
    assert_eq!(
        evaluate(&contract(), &subjects, limits()),
        Ok(Verdict::Fail)
    );
    subjects.insert("right".to_owned(), result(json!({"tag":"null"})));
    assert_eq!(
        evaluate(&contract(), &subjects, limits()),
        Ok(Verdict::Fail)
    );
    subjects.remove("right");
    assert_eq!(
        evaluate(&contract(), &subjects, limits()),
        Err(Error("CHECK_SUBJECT_MISMATCH"))
    );
}

#[test]
fn errors_and_incomplete_evidence_never_satisfy_the_exact_required_context() {
    let subjects = BTreeMap::from([
        (
            "left".to_owned(),
            CheckSubject {
                materialization_id: id("materialization", '1'),
                result_id: id("result", '2'),
            },
        ),
        (
            "right".to_owned(),
            CheckSubject {
                materialization_id: id("materialization", '3'),
                result_id: id("result", '4'),
            },
        ),
    ]);
    let context = EvaluationContext {
        profile_id: id("profile", '5'),
        read_cut: "100".to_owned(),
        evaluated_at_ms: "1000".to_owned(),
    };
    let mut evidence = CheckEvidence {
        kind: flow_model::check::EVIDENCE_KIND.to_owned(),
        contract_id: id("contract", '6'),
        implementation_id: implementation_id(limits()).unwrap(),
        subjects: subjects.clone(),
        context: context.clone(),
        sampling: "FULL".to_owned(),
        verdict: Verdict::Pass,
    };
    assert_eq!(
        require_exact_pass(
            &evidence,
            &evidence.contract_id,
            &subjects,
            &context,
            limits()
        ),
        Ok(())
    );
    for verdict in [Verdict::Fail, Verdict::Error, Verdict::NotRun] {
        evidence.verdict = verdict;
        assert_eq!(
            require_exact_pass(
                &evidence,
                &evidence.contract_id,
                &subjects,
                &context,
                limits()
            ),
            Err(Error("REQUIRED_CHECK_NOT_PASS"))
        );
    }
    evidence.verdict = Verdict::Pass;
    let mut variants = Vec::new();
    let mut wrong = evidence.clone();
    wrong.implementation_id = id("fingerprint", '9');
    variants.push(wrong);
    let mut wrong = evidence.clone();
    wrong.subjects.get_mut("right").unwrap().result_id = id("result", '9');
    variants.push(wrong);
    let mut wrong = evidence.clone();
    let left = wrong.subjects["left"].clone();
    let right = wrong.subjects["right"].clone();
    wrong.subjects.insert("left".into(), right);
    wrong.subjects.insert("right".into(), left);
    variants.push(wrong);
    let mut wrong = evidence.clone();
    wrong.context.profile_id = id("profile", '9');
    variants.push(wrong);
    let mut wrong = evidence.clone();
    wrong.context.read_cut = "101".into();
    variants.push(wrong);
    for wrong in variants {
        // Each substitution remains a valid PASS-shaped declaration and reaches
        // the independent exact-evidence gate rather than structural refusal.
        wrong.validate(limits()).unwrap();
        assert_eq!(
            require_exact_pass(&wrong, &evidence.contract_id, &subjects, &context, limits()),
            Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"))
        );
    }
    let mut changed = subjects.clone();
    changed.get_mut("right").unwrap().materialization_id = id("materialization", '7');
    assert_eq!(
        require_exact_pass(
            &evidence,
            &evidence.contract_id,
            &changed,
            &context,
            limits()
        ),
        Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"))
    );
    assert_eq!(
        require_exact_pass(
            &evidence,
            &id("contract", '8'),
            &subjects,
            &context,
            limits()
        ),
        Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"))
    );
    let mut changed_context = context.clone();
    changed_context.evaluated_at_ms = "1001".to_owned();
    assert_eq!(
        require_exact_pass(
            &evidence,
            &evidence.contract_id,
            &subjects,
            &changed_context,
            limits()
        ),
        Err(Error("CHECK_EVIDENCE_SCOPE_MISMATCH"))
    );
}

#[test]
fn malformed_contracts_and_rehashed_unsupported_results_cannot_gain_a_pass() {
    for malformed in [
        json!(null),
        json!([]),
        json!({"kind":"NATIVE_CHECK_CONTRACT_V1"}),
    ] {
        let before = malformed.clone();
        assert!(CheckContract::parse(&malformed, limits()).is_err());
        assert_eq!(malformed, before);
    }
    let mut candidate = serde_json::to_value(contract()).unwrap();
    candidate["predicate"]["uncontracted"] = true.into();
    assert!(CheckContract::parse(&candidate, limits()).is_err());
    let mut unsupported = result(json!({"tag":"null"}));
    unsupported["payload"]["codec_version"] = "2".into();
    unsupported["record_id"] = identity::content_id("result", &unsupported["payload"], limits())
        .unwrap()
        .into();
    let subjects = BTreeMap::from([
        ("left".to_owned(), unsupported.clone()),
        ("right".to_owned(), unsupported),
    ]);
    assert_eq!(
        evaluate(&contract(), &subjects, limits()),
        Ok(Verdict::Error)
    );
}

#[test]
fn explicit_result_admission_rejects_rehashed_structural_and_length_substitutions() {
    let original = result(json!({"tag":"null"}));
    for field in ["unknown", "byte_count", "schema_id", "value"] {
        let mut changed = original.clone();
        match field {
            "unknown" => {
                changed["payload"]["unknown"] = true.into();
            }
            "byte_count" => {
                changed["payload"]["byte_count"] = "0".into();
            }
            "schema_id" => {
                changed["payload"]["schema_id"] = "result:sha256:incorrect-domain".into();
            }
            _ => {
                changed["payload"]["value"] = Value::Null;
            }
        }
        changed["record_id"] = identity::content_id("result", &changed["payload"], limits())
            .unwrap()
            .into();
        assert!(
            flow_model::check::validate_result(&changed, limits()).is_err(),
            "{field}"
        );
    }
    flow_model::check::validate_result(&original, limits()).unwrap();
}

fn sum_contract(maximum: &str) -> CheckContract {
    CheckContract {
        kind: flow_model::check::CONTRACT_V2_KIND.to_owned(),
        revision: "1".to_owned(),
        subjects: vec!["left".to_owned(), "right".to_owned()],
        predicate: Predicate::IntegerSumAtMost {
            left: "left".to_owned(),
            right: "right".to_owned(),
            maximum: maximum.to_owned(),
        },
    }
}
fn sum_subjects(left: &str, right: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "left".to_owned(),
            result(json!({"tag":"int","decimal":left})),
        ),
        (
            "right".to_owned(),
            result(json!({"tag":"int","decimal":right})),
        ),
    ])
}

#[test]
fn sum_v2_matches_an_independent_signed_integer_oracle_and_preserves_v1_grammar() {
    for left in -8i64..=8 {
        for right in -8i64..=8 {
            for maximum in [-1i64, 0, 1] {
                let expected = if left + right <= maximum {
                    Verdict::Pass
                } else {
                    Verdict::Fail
                };
                assert_eq!(
                    evaluate(
                        &sum_contract(&maximum.to_string()),
                        &sum_subjects(&left.to_string(), &right.to_string()),
                        limits()
                    ),
                    Ok(expected),
                    "{left}+{right}<={maximum}"
                );
            }
        }
    }
    let mut old = sum_contract("1");
    old.kind = flow_model::check::CONTRACT_KIND.to_owned();
    assert_eq!(
        old.validate(limits()),
        Err(Error("UNSUPPORTED_CHECK_CONTRACT"))
    );
    let mut subjects = sum_subjects("0", "1");
    subjects.insert("right".to_owned(), result(json!({"tag":"null"})));
    assert_eq!(
        evaluate(&sum_contract("1"), &subjects, limits()),
        Ok(Verdict::Error)
    );
    subjects.insert(
        "right".to_owned(),
        result(json!({"tag":"text","value":"1"})),
    );
    assert_eq!(
        evaluate(&sum_contract("1"), &subjects, limits()),
        Ok(Verdict::Error)
    );
}

#[test]
fn sum_carry_and_borrow_are_exact_at_the_unchanged_full_digit_bound() {
    let maximum = "9".repeat(limits().integer_digits);
    assert_eq!(
        evaluate(
            &sum_contract(&maximum),
            &sum_subjects(&maximum, "1"),
            limits()
        ),
        Ok(Verdict::Fail)
    );
    let negative = format!("-{maximum}");
    assert_eq!(
        evaluate(
            &sum_contract(&negative),
            &sum_subjects(&negative, "-1"),
            limits()
        ),
        Ok(Verdict::Pass)
    );
    assert_eq!(
        evaluate(
            &sum_contract("0"),
            &sum_subjects(&maximum, &negative),
            limits()
        ),
        Ok(Verdict::Pass)
    );
    assert_eq!(
        evaluate(
            &sum_contract("-1"),
            &sum_subjects(&maximum, &negative),
            limits()
        ),
        Ok(Verdict::Fail)
    );
    assert_eq!(
        evaluate(
            &sum_contract("10000000000000000000000000000000000000000"),
            &sum_subjects("9999999999999999999999999999999999999999", "1"),
            limits()
        ),
        Ok(Verdict::Pass)
    );
}
