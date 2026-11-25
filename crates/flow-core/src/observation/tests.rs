use super::*;
fn budget() -> Budget {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    Budget::new(&p).unwrap()
}
fn evidence(version: &str, order: Value, fields: &str, kind: &str) -> Evidence {
    let summary = json!({"job":["n","j"],"run":"r","event_type":kind,"event_time":"ignored", "facets":[{"context":["dataset","n","d"],"group":"facets","name":"rfStringFields","support":"QUALIFIED","raw":fields}]});
    let contexts = summary_contexts(&summary, &mut budget()).unwrap();
    Evidence {
        logical_conflict: false,
        exact_republication: None,
        physical: json!(["source", version, "0"]),
        logical: Value::Null,
        qualifier: json!(["authority", "producer", "generation", "order/1"]),
        order,
        payload_digest: identity::blob_digest(version.as_bytes()),
        summary,
        contexts,
    }
}
#[test]
fn ordered_whole_facet_permutations_and_full_recompute_agree() {
    let a = evidence(
        "a",
        json!("1"),
        "{\"old\":\"gone\",\"keep\":\"one\"}",
        "START",
    );
    let z = evidence("z", json!("2"), "{\"keep\":\"two\"}", "COMPLETE");
    let mut b = budget();
    let az = reduce(&reduce(&json!([]), &a, &mut b).unwrap(), &z, &mut b).unwrap();
    let mut b = budget();
    let za = reduce(&reduce(&json!([]), &z, &mut b).unwrap(), &a, &mut b).unwrap();
    assert_eq!(az, za);
    let facet = az
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["context"][0] != "run-state")
        .unwrap();
    assert_eq!(facet["alternatives"].as_array().unwrap().len(), 1);
    assert_eq!(
        facet["alternatives"][0]["payload"]["raw"],
        "{\"keep\":\"two\"}"
    );
    let diagnostics = diagnostics(&za, &mut b).unwrap();
    assert_eq!(
        diagnostics["contexts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["context"][0] == "run-state")
            .unwrap()["state"],
        "COMPLETE"
    );
}
#[test]
fn equal_and_incomparable_orders_keep_alternatives() {
    for order in [json!("1"), Value::Null] {
        let a = evidence("a", json!("1"), "first", "START");
        let z = evidence("z", order, "second", "FAIL");
        let mut b = budget();
        let result = reduce(&reduce(&json!([]), &a, &mut b).unwrap(), &z, &mut b).unwrap();
        let facet = result
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["context"][0] != "run-state")
            .unwrap();
        assert_eq!(facet["alternatives"].as_array().unwrap().len(), 2);
        assert!(
            diagnostics(&result, &mut b).unwrap()["contexts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|d| d["conflict"] == true)
        );
    }
}
#[test]
fn terminal_conflict_and_missing_start_are_explicit() {
    let a = evidence("a", json!("1"), "one", "COMPLETE");
    let z = evidence("z", json!("2"), "two", "FAIL");
    let mut b = budget();
    let result = reduce(&reduce(&json!([]), &a, &mut b).unwrap(), &z, &mut b).unwrap();
    assert!(
        diagnostics(&result, &mut b).unwrap()["contexts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["terminal_conflict"] == true && d["missing_start"] == true)
    );
}
#[test]
fn physical_once_unkeyed_twice_and_logical_provenance_is_permutation_stable() {
    let mut a = evidence("a", json!("1"), "same", "START");
    let mut z = evidence("z", json!("1"), "same", "START");
    let mut b = budget();
    let one = reduce(&json!([]), &a, &mut b).unwrap();
    assert_eq!(one, reduce(&one, &a, &mut b).unwrap());
    let two = reduce(&one, &z, &mut b).unwrap();
    assert!(
        two.as_array()
            .unwrap()
            .iter()
            .all(|c| c["alternatives"].as_array().unwrap().len() == 2)
    );
    a.logical = json!(["authority", "producer", "generation", "key/1", "key"]);
    z.logical = a.logical.clone();
    z.payload_digest = a.payload_digest.clone();
    let mut b = budget();
    let az = reduce(&reduce(&json!([]), &a, &mut b).unwrap(), &z, &mut b).unwrap();
    let mut b = budget();
    let za = reduce(&reduce(&json!([]), &z, &mut b).unwrap(), &a, &mut b).unwrap();
    assert_eq!(az, za);
}

#[test]
fn conflicting_logical_identity_is_not_resolved_by_a_greater_order() {
    let mut a = evidence("a", json!("1"), "one", "START");
    let mut z = evidence("z", json!("2"), "two", "COMPLETE");
    a.logical = json!(["authority", "producer", "generation", "key/1", "same-event"]);
    z.logical = a.logical.clone();
    let mut b = budget();
    let az = reduce(
        &reduce(&json!([]), &a, &mut b).unwrap(),
        &z.with_logical_conflict(true),
        &mut b,
    )
    .unwrap();
    let mut a = evidence("a", json!("1"), "one", "START");
    let mut z = evidence("z", json!("2"), "two", "COMPLETE");
    a.logical = json!(["authority", "producer", "generation", "key/1", "same-event"]);
    z.logical = a.logical.clone();
    let mut b = budget();
    let za = reduce(
        &reduce(&json!([]), &z, &mut b).unwrap(),
        &a.with_logical_conflict(true),
        &mut b,
    )
    .unwrap();
    assert_eq!(az, za);
    assert!(
        az.as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["alternatives"].as_array().unwrap().len() == 2)
    );
}

#[test]
fn different_schema_contexts_do_not_overwrite_each_other() {
    let mut a = evidence("a", json!("1"), "qualified", "START");
    let mut z = evidence("z", json!("2"), "opaque", "COMPLETE");
    a.summary["facets"][0]["schema_url"] = json!("urn:qualified:1");
    z.summary["facets"][0]["schema_url"] = json!("https://passive.invalid/unknown");
    z.summary["facets"][0]["support"] = json!("UNKNOWN");
    a.contexts = summary_contexts(&a.summary, &mut budget()).unwrap();
    z.contexts = summary_contexts(&z.summary, &mut budget()).unwrap();
    let mut b = budget();
    let result = reduce(&reduce(&json!([]), &a, &mut b).unwrap(), &z, &mut b).unwrap();
    assert_eq!(result.as_array().unwrap().len(), 3);
}

#[test]
fn owned_accumulation_agrees_and_borrowed_late_rejection_preserves_input() {
    let first = evidence("a", json!("1"), "one", "START");
    let second = evidence("z", json!("2"), "two", "COMPLETE");
    let mut b = budget();
    let state = reduce(&json!([]), &first, &mut b).unwrap();
    let expected = reduce(&state, &second, &mut b).unwrap();
    assert_eq!(
        reduce_owned(state.clone(), &second, &mut b).unwrap(),
        expected
    );
    let mut malformed = state;
    malformed
        .as_array_mut()
        .unwrap()
        .push(json!({"context":[],"alternatives":[]}));
    let original = malformed.clone();
    assert!(reduce(&malformed, &second, &mut b).is_err());
    assert_eq!(malformed, original);
}

#[test]
fn exact_republications_group_all_witnesses_and_conflicts_expand_them() {
    fn keyed(version: &str) -> Evidence {
        let mut result = evidence(version, json!("1"), "same", "START");
        result.logical = json!(["authority", "producer", "generation", "key/1", "event"]);
        result.payload_digest = identity::blob_digest(b"same exact event and order");
        result
    }
    let a = keyed("a");
    let z = keyed("z").with_exact_republication(a.physical.clone());
    let first = reduce(&json!([]), &a, &mut budget()).unwrap();
    // Digest equality without the caller's exact-byte target does not group.
    let separate = reduce(&first, &keyed("z"), &mut budget()).unwrap();
    assert!(
        separate
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["alternatives"].as_array().unwrap().len() == 2)
    );
    let grouped = reduce(&first, &z, &mut budget()).unwrap();
    for context in grouped.as_array().unwrap() {
        assert_eq!(context["alternatives"].as_array().unwrap().len(), 1);
        assert_eq!(
            context["alternatives"][0]["physical_witnesses"],
            json!([a.physical, z.physical])
        );
    }
    let reverse = reduce(
        &reduce(&json!([]), &keyed("z"), &mut budget()).unwrap(),
        &keyed("a").with_exact_republication(z.physical.clone()),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(grouped, reverse);
    let mut conflict = keyed("c").with_logical_conflict(true);
    conflict.summary["facets"][0]["raw"] = json!("conflicting");
    conflict.payload_digest = identity::blob_digest(b"conflicting");
    let expanded = reduce(&grouped, &conflict, &mut budget()).unwrap();
    let mut alternate = reduce(&first, &conflict, &mut budget()).unwrap();
    alternate = reduce(
        &alternate,
        &keyed("z").with_logical_conflict(true),
        &mut budget(),
    )
    .unwrap();
    assert_eq!(expanded, alternate);
    for context in expanded.as_array().unwrap() {
        assert_eq!(context["alternatives"].as_array().unwrap().len(), 3);
        assert!(
            context["alternatives"]
                .as_array()
                .unwrap()
                .iter()
                .all(|a| a["logical_conflict"] == true
                    && a["physical_witnesses"].as_array().unwrap().len() == 1)
        );
    }
}
