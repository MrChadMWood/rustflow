//! Independent cfg(test) controls over genuine native collection preparation.
//! UNRUN at delivery. This is a child of data_inputs, not a production grant API.
use super::*;

pub(crate) fn check(store: &Store<'_>, command: &Value, initial: &WorkflowInitialView) {
    let c = &store.connection;
    let p = store.profile;
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
    let admission = runtime_admissions::load(c, p, command["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let definition = &initial["construction"]["definition"];
    assert_eq!(
        admission["context"]["definition_id"],
        definition["record_id"]
    );
    let task =
        expansion_children::task_view_for_command(c, p, &admission["command"], definition).unwrap();
    let cut = admission["context"]["read_cut"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let expected = &admission["context"]["input_provenance"];
    assert_eq!(expected.as_object().unwrap().len(), 2);
    let completed = task_completions::read(c, p, command["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let source = object!({
        "producer_command_id":command["command_id"],
        "task_path":command["arguments"]["task_path"],
        "output_name":"result",
        "result_id":completed["outputs"]["result"]["result"]["record_id"]
    });
    operation.finish(c, Ok(())).unwrap();

    // Public-API-compatible first control, usable verbatim on old production.
    // Its failure stops this fixture: subsequent private controls are not credited.
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
    take_collection_comparison_probe();
    collection_inputs::take_projection_probe();
    let resolved = inspect_provenance(
        c,
        p,
        &admission["command"],
        definition,
        task.as_ref(),
        cut,
        expected,
        Some(&source),
    );
    let resolved = operation.finish(c, resolved).unwrap();
    assert_eq!(resolved, object!({}));
    assert_eq!(
        take_collection_comparison_probe(),
        2,
        "same-call Matching compares each named collection only in preflight"
    );
    assert_eq!(collection_inputs::take_projection_probe(), (2, 0));
}

// Successor-only private-API controls: omitted, not faked, on old production.
// Separate fixture hook keeps the common check function byte-identical there.
pub(crate) fn check_private(store: &Store<'_>, command: &Value, initial: &WorkflowInitialView) {
    let c = &store.connection;
    let p = store.profile;
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
    let admission = runtime_admissions::load(c, p, command["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let definition = &initial["construction"]["definition"];
    assert_eq!(
        admission["context"]["definition_id"],
        definition["record_id"]
    );
    let task =
        expansion_children::task_view_for_command(c, p, &admission["command"], definition).unwrap();
    let cut = admission["context"]["read_cut"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let expected = &admission["context"]["input_provenance"];
    assert_eq!(expected.as_object().unwrap().len(), 2);
    let completed = task_completions::read(c, p, command["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let source = object!({
        "producer_command_id":command["command_id"],
        "task_path":command["arguments"]["task_path"],
        "output_name":"result",
        "result_id":completed["outputs"]["result"]["result"]["record_id"]
    });
    operation.finish(c, Ok(())).unwrap();

    // Each variant below has a fresh finite operation, NOT one renewed operation
    // between its preparation and use. All native scope arguments stay identical.
    for variant in [
        "verified_same_root",
        "raw_matching",
        "fresh_missing_entries",
    ] {
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
        take_collection_comparison_probe();
        collection_inputs::take_preparation_probe();
        collection_inputs::take_projection_probe();
        let prepared = resolve_inner(
            c,
            p,
            &admission["command"],
            definition,
            task.as_ref(),
            cut,
            Resolution::PrepareCollections(Some(expected)),
            None,
        )
        .unwrap();
        assert_eq!(take_collection_comparison_probe(), 2, "preflight {variant}");
        assert_eq!(
            collection_inputs::take_preparation_probe(),
            2,
            "genuine preparation {variant}"
        );
        assert_eq!(collection_inputs::take_projection_probe(), (0, 0));
        // cfg-only constructions from this same successful native preflight.
        // No function returns or accepts promoted authority under selected scope.
        let entries = match variant {
            "verified_same_root" => PreparedCollections::VerifiedMatching {
                collections: prepared.collections,
                expected,
            },
            "raw_matching" => PreparedCollections::Raw(prepared.collections),
            "fresh_missing_entries" => {
                drop(prepared.collections);
                PreparedCollections::VerifiedMatching {
                    collections: std::collections::BTreeMap::new(),
                    expected,
                }
            }
            _ => unreachable!(),
        };
        let result = resolve_inner(
            c,
            p,
            &admission["command"],
            definition,
            task.as_ref(),
            cut,
            Resolution::ObservedMatching(expected, Some(&source)),
            Some(entries),
        );
        let result = operation.finish(c, result).unwrap();
        assert_eq!(result.provenance, object!({}), "exact nonmatch {variant}");
        assert_eq!(
            take_collection_comparison_probe(),
            if variant == "verified_same_root" {
                0
            } else {
                2
            },
            "consumption comparisons {variant}"
        );
        assert_eq!(
            collection_inputs::take_preparation_probe(),
            if variant == "fresh_missing_entries" {
                2
            } else {
                0
            },
            "fresh entries are not trusted {variant}"
        );
        assert_eq!(collection_inputs::take_projection_probe(), (2, 0));
    }

    // Root-allocation fallback: remove alone, then use the ordinary comparator.
    // No foreign expected-root injection into a second projection pass is needed.
    {
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
        let prepared = resolve_inner(
            c,
            p,
            &admission["command"],
            definition,
            task.as_ref(),
            cut,
            Resolution::PrepareCollections(Some(expected)),
            None,
        )
        .unwrap();
        let equal_root = expected.clone();
        let mut different_root = expected.clone();
        different_root["b"]["output_name"] = "other".into();
        assert_eq!(&equal_root, expected);
        assert!(!std::ptr::eq(&equal_root, expected));
        let mut entries = PreparedCollections::VerifiedMatching {
            collections: prepared.collections,
            expected,
        };
        collection_inputs::take_projection_probe();
        let (a, verified) = entries
            .remove(
                "a",
                &Resolution::ObservedMatching(&equal_root, Some(&source)),
            )
            .unwrap();
        assert!(
            !verified,
            "equal content in another allocation cannot authorize skipping"
        );
        compare_proof_field(c, &a.proof, &equal_root["a"]).unwrap();
        assert!(
            entries
                .remove("a", &Resolution::ObservedMatching(expected, Some(&source)))
                .is_none(),
            "removed entry cannot grant authority twice"
        );
        let (b, verified) = entries
            .remove(
                "b",
                &Resolution::ObservedMatching(&different_root, Some(&source)),
            )
            .unwrap();
        assert!(
            !verified,
            "different expected root requires full comparison"
        );
        let refusal = compare_proof_field(c, &b.proof, &different_root["b"]);
        assert_eq!(
            operation.finish(c, refusal),
            Err(Error("PERMIT_BINDING_MISMATCH"))
        );
        assert_eq!(collection_inputs::take_projection_probe(), (0, 0));
    }

    // Exemption is MatchingSome only. Rewrap the SAME unmodified removed native
    // entry locally in this cfg child to test each mode; no production API added.
    {
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
        let mut prepared = resolve_inner(
            c,
            p,
            &admission["command"],
            definition,
            task.as_ref(),
            cut,
            Resolution::PrepareCollections(Some(expected)),
            None,
        )
        .unwrap();
        let mut entry = prepared.collections.remove("a").unwrap();
        for mode in [
            Resolution::PrepareCollections(None),
            Resolution::PrepareCollections(Some(expected)),
            Resolution::Materialize(None),
            Resolution::Materialize(Some(&source)),
            Resolution::VerifyMaterialized(None, expected),
            Resolution::VerifyMaterialized(Some(&source), expected),
            Resolution::ProofOnly,
            Resolution::ObservedMatching(expected, None),
            Resolution::ObservedAll(expected),
        ] {
            let mut entries = PreparedCollections::VerifiedMatching {
                collections: std::collections::BTreeMap::from([("a".to_owned(), entry)]),
                expected,
            };
            let (removed, verified) = entries.remove("a", &mode).unwrap();
            assert!(!verified, "no non-MatchingSome mode may skip a comparison");
            entry = removed;
        }
        // This tests the remove predicate, not worker DATA permission. Never run
        // Materialize/VerifyMaterialized using a fake runtime binding as a grant.
        operation.finish(c, Ok(())).unwrap();
    }

    // Real first-pass failures: only expected proof JSON changes. No command,
    // Definition, retained native result, singleton or scope binding is forged.
    for fault in [
        "null_root",
        "array_root",
        "missing_b",
        "extra_name",
        "null_b",
    ] {
        let mut wrong = expected.clone();
        match fault {
            "null_root" => wrong = Value::Null,
            "array_root" => wrong = object!([]),
            "missing_b" => {
                wrong.as_object_mut().unwrap().remove("b");
            }
            "extra_name" => wrong["extra"] = expected["a"].clone(),
            "null_b" => wrong["b"] = Value::Null,
            _ => unreachable!(),
        }
        let operation = read_operation::Operation::begin(c, p, std::time::Instant::now()).unwrap();
        collection_inputs::take_projection_probe();
        collection_inputs::take_preparation_probe();
        let result = resolve(
            c,
            p,
            &admission["command"],
            definition,
            task.as_ref(),
            cut,
            Resolution::ObservedMatching(&wrong, Some(&source)),
        )
        .map(|_| ());
        assert_eq!(
            operation.finish(c, result),
            Err(Error("PERMIT_BINDING_MISMATCH")),
            "native first-pass gate {fault}"
        );
        assert_eq!(
            collection_inputs::take_projection_probe(),
            (0, 0),
            "no projection before full-map success {fault}"
        );
        assert_eq!(
            collection_inputs::take_preparation_probe(),
            if matches!(fault, "null_root" | "array_root") {
                0
            } else {
                2
            },
            "reached expected native boundary {fault}"
        );
    }
}
