//! Public summary admission must not become an internal presentation requirement.
use super::*;

#[test]
fn standalone_summary_observes_zero_work_and_recovers() {
    let p = profile();
    let mut zero = profile();
    zero.payload["limits"]["parser_work"] = "0".into();
    let (_scratch, root, _, _) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let writes = snapshot.connection.total_changes();
    snapshot.profile = &zero;
    assert_eq!(snapshot.summary(), Err(Error("RESOURCE_LIMIT")));
    snapshot.profile = &p;
    let expected_engine = sqlite::preflight().unwrap().as_json();
    let observation = sqlite::build_diagnostics::Observation::arm();
    let report = snapshot.summary().unwrap();
    assert_eq!(report["engine"], expected_engine);
    assert_eq!(report["read_cut"], snapshot.cut.to_string());
    let counts = observation.as_json();
    assert_eq!(counts["preflight_in_memory_connections"], 0);
    assert_eq!(counts["fresh_preflight_observations"], 1);
    assert_eq!(counts["verified_preflight_observations"], 1);
    assert_eq!(snapshot.connection.total_changes(), writes);
}

#[test]
fn standalone_summary_keeps_snapshot_origin_deadline() {
    let p = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    snapshot.opened_at = crate::deadline_clock::now()
        .checked_sub(std::time::Duration::from_millis(
            p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
        ))
        .unwrap();
    let writes = snapshot.connection.total_changes();
    assert_eq!(snapshot.summary(), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(snapshot.connection.total_changes(), writes);
    assert!(Snapshot::open(&root, &p).unwrap().summary().unwrap()["engine"].is_object());
}

#[test]
fn public_summary_admits_exact_query_and_metadata_return_bytes_not_just_view_bytes() {
    let p = profile();
    let mut exact_query = profile();
    let mut short_query = profile();
    let mut exact_document = profile();
    let mut short_document = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let expected = snapshot.summary().unwrap();
    let bytes = canonical(&expected, &p).unwrap().len();
    let view_bytes: i64 = snapshot.connection.query_row(
        "SELECT length(body) FROM read_projection_versions WHERE entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",
        [snapshot.cut], |row| row.get(0),
    ).unwrap();
    assert!((view_bytes as usize) < bytes - 1);
    exact_query.query_bytes = bytes;
    short_query.query_bytes = bytes - 1;
    exact_document.limits.bytes = bytes;
    short_document.limits.bytes = bytes - 1;
    let writes = snapshot.connection.total_changes();
    for (bounded, success) in [
        (&short_query, false),
        (&exact_query, true),
        (&short_document, false),
        (&exact_document, true),
    ] {
        snapshot.profile = bounded;
        let result = snapshot.summary();
        if success {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(snapshot.connection.total_changes(), writes);
    }
    eprintln!("public_summary_return_bytes={bytes} stored_view_bytes={view_bytes}");
}

#[test]
fn policy_reply_uses_its_own_return_bound_not_a_discarded_summary_report() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let (_scratch, root, _, policy) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let id = policy["record_id"].as_str().unwrap();
    let expected = snapshot.inspect_policy(id, "TASK_EXECUTION").unwrap();
    let bytes = canonical(&expected, &p).unwrap().len();
    assert!(canonical(&snapshot.summary().unwrap(), &p).unwrap().len() > bytes);
    exact.query_bytes = bytes;
    short.query_bytes = bytes - 1;
    snapshot.profile = &exact;
    assert_eq!(snapshot.summary(), Err(Error("RESOURCE_LIMIT")));
    let observation = sqlite::build_diagnostics::Observation::arm();
    assert_eq!(
        snapshot.inspect_policy(id, "TASK_EXECUTION").unwrap(),
        expected
    );
    assert_eq!(observation.as_json()["preflight_calls"], 0);
    drop(observation);
    snapshot.profile = &short;
    assert_eq!(
        snapshot.inspect_policy(id, "TASK_EXECUTION"),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(snapshot.connection.total_changes(), 0);
}

#[test]
fn public_summary_keeps_inherited_exact_short_and_latched_stop() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let c = &snapshot.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(c);
    let expected = snapshot.summary().unwrap();
    let used = before - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0);
    exact.payload["limits"]["parser_work"] = used.to_string().into();
    short.payload["limits"]["parser_work"] = (used - 1).to_string().into();
    for (bounded, success) in [(&short, false), (&exact, true)] {
        snapshot.profile = bounded;
        let c = &snapshot.connection;
        let operation = read_operation::Operation::begin(c, bounded, Instant::now()).unwrap();
        let result = snapshot.summary();
        if success {
            assert_eq!(operation.finish(c, result).unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
        }
    }
    snapshot.profile = &p;
    let c = &snapshot.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    assert_eq!(
        read_operation::step(c, read_operation::remaining_work(c) + 1),
        Err(Error("RESOURCE_LIMIT"))
    );
    let result = snapshot.summary();
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(snapshot.summary().unwrap(), expected);
    assert_eq!(snapshot.connection.total_changes(), 0);
    eprintln!("public_summary_exact_work={used} one_short={}", used - 1);
}

fn shape(value: &Value) -> (usize, usize) {
    let children: Vec<_> = match value {
        Value::Array(values) => values.iter().map(shape).collect(),
        Value::Object(values) => values.values().map(shape).collect(),
        _ => Vec::new(),
    };
    (
        1 + children.iter().map(|child| child.0).sum::<usize>(),
        children.iter().map(|child| child.1 + 1).max().unwrap_or(0),
    )
}

#[test]
fn public_summary_reaches_exact_short_node_and_depth_return_limits() {
    let p = profile();
    let mut exact_nodes = profile();
    let mut short_nodes = profile();
    let mut exact_depth = profile();
    let mut short_depth = profile();
    let (_scratch, root, _, _) = fixture(&p);
    let mut snapshot = Snapshot::open(&root, &p).unwrap();
    let expected = snapshot.summary().unwrap();
    let (nodes, depth) = shape(&expected);
    let bytes: Vec<u8> = snapshot.connection.query_row(
        "SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_from<=?1 AND (valid_to IS NULL OR ?1<valid_to) ORDER BY valid_from DESC LIMIT 1",
        [snapshot.cut], |row| row.get(0),
    ).unwrap();
    let view = json::parse(&bytes, p.limits).unwrap();
    let view_shape = shape(&view);
    assert!(view_shape.0 < nodes - 1);
    assert!(view_shape.1 < depth - 1);
    // Narrow structural fields only. Original work remains100k; this isolates
    // return gates, not an authored or approved successor profile.
    exact_nodes.limits.nodes = nodes;
    short_nodes.limits.nodes = nodes - 1;
    exact_depth.limits.depth = depth;
    short_depth.limits.depth = depth - 1;
    for (bounded, success) in [
        (&short_nodes, false),
        (&exact_nodes, true),
        (&short_depth, false),
        (&exact_depth, true),
    ] {
        snapshot.profile = bounded;
        let observation = sqlite::build_diagnostics::Observation::arm();
        let result = snapshot.summary();
        // Header and fresh engine validation succeeded before the output gate.
        assert_eq!(observation.as_json()["verified_preflight_observations"], 1);
        if success {
            assert_eq!(result.unwrap(), expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(snapshot.connection.total_changes(), 0);
    }
    eprintln!(
        "public_summary_return_shape nodes={nodes} depth={depth} stored_view_shape={view_shape:?}"
    );
}
