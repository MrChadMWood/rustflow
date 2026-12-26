//! Genuine native metadata writes with synthetic process testimony. Physical
//! controller-loss execution is a separate public witness, not this fixture.
use super::*;

fn record(store: &mut Store<'_>, p: &OperationalProfile, source: &Value) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now())?;
    let result = birth::record_intention(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        p,
        source,
    );
    operation.finish(&store.connection, result)
}

// Original Value budget checks, independent of the new read adapters. Inputs
// below come from a recorded initial and its authenticated construction; damaged
// variants are negative DATA only, never fabricated WorkflowInitialViews.
fn original_generation_budget(
    p: &OperationalProfile,
    command: &Value,
    budget: Option<&Value>,
) -> Result<(), Error> {
    use flow_model::invocation_budget::{BOUND_CLOCK_KIND, ClockObservation};
    let policy = invocation_budgets::policy_for_command(command, p)?
        .ok_or(Error("UNSUPPORTED_INVOCATION_BUDGET"))?;
    if !policy.permits_recovery() || policy.declaration()["clock_kind"] != BOUND_CLOCK_KIND {
        return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
    }
    let budget = budget.ok_or(Error("CORRUPT_STORE"))?;
    let anchor = ClockObservation::parse(&budget["anchor"], p)?;
    if budget["anchor"]["kind"] != BOUND_CLOCK_KIND || policy.intend(&anchor)? != *budget {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

fn original_initial_budget(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    budget: Option<&Value>,
    origin: Option<&Value>,
) -> Result<(), Error> {
    use flow_model::invocation_budget::{BOUND_CLOCK_KIND, ClockObservation};
    if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
        original_generation_budget(p, command, budget)?;
    }
    let inherited = source_invocations::inherited(c, p, command)?;
    let indexed_budget = budget.unwrap_or(&Value::Null);
    if let Some((expected_budget, expected_origin)) = inherited {
        if *indexed_budget != expected_budget || origin != Some(&expected_origin) {
            return Err(Error("CORRUPT_STORE"));
        }
    } else if origin.is_some() {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some(policy) = invocation_budgets::policy_for_command(command, p)? else {
        return Ok(());
    };
    let genesis = invocation_budgets::contracts(c, p)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_BUDGET)
        != Some(&object!(1))
        || (policy.declaration()["clock_kind"] == BOUND_CLOCK_KIND
            && genesis["record_contracts"]["required_contracts"]
                .get(crate::storage_format::INVOCATION_CLOCK_DOMAIN)
                != Some(&object!(1)))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    if policy.permits_recovery() {
        invocation_segments::require(c, p)?;
    }
    let anchor = ClockObservation::parse(&indexed_budget["anchor"], p)?;
    if policy.intend(&anchor)? != *indexed_budget {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

#[test]
fn recorded_initial_reuse_parts_keep_raw_decision_results_and_work() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, _) = fresh_with_stage(&p, None, true, false);
    record(&mut store, &p, &source).unwrap();
    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let initial = workflows::initial(c, &p, children["workflow"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let sequence = initial["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    assert!(
        workflow_reuse::verify(c, &p, &initial, sequence)
            .unwrap()
            .is_none()
    );
    let command = initial["command"].clone();
    let construction = &initial["construction"];
    let mut body = object!({"task_commands":initial["task_commands"]});
    if let Some(decision) = initial.get("reuse") {
        body["reuse"] = decision.clone();
    }
    operation.finish(c, Ok(())).unwrap();
    let before = catalog(c);
    let writes = c.total_changes();
    let mut cases = vec![body.clone()];
    for decision in [
        Value::Null,
        object!([]),
        object!({}),
        object!({"action":"EXECUTE","reason":"GROUP_NOT_ELIGIBLE","key":null,"origin_workflow_id":null}),
        object!({"action":"EXECUTE","reason":{"nested":[{},{}]},"key":null,"origin_workflow_id":null}),
        object!({"action":"REUSE","reason":"EXACT_PURE_JSON_GROUP","key":null,"origin_workflow_id":"bad"}),
    ] {
        let mut damaged = body.clone();
        damaged["reuse"] = decision;
        cases.push(damaged);
    }
    let mut missing = body;
    missing.as_object_mut().unwrap().remove("reuse");
    cases.push(missing);
    // These controls exercise the EXECUTE/malformed-decision lanes. A complete
    // reusable origin, output availability and physical activity remain separate
    // affected integration requirements, not claims of this SOURCE fixture.
    for candidate in cases {
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        for allowance in [0, 1, p.limits.nodes] {
            let run = |encoded| {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let remaining = read_operation::remaining_work(c);
                read_operation::step(c, remaining - allowance).unwrap();
                let input = if encoded {
                    raw
                } else {
                    json::FieldRead::Value(&candidate)
                };
                let result = workflow_reuse::verify_parts(
                    c,
                    &p,
                    &command,
                    construction,
                    input.member("reuse").unwrap(),
                    input.member("task_commands").unwrap().unwrap(),
                    sequence,
                );
                let remaining = read_operation::remaining_work(c);
                (
                    operation.finish(c, result.map(|origin| origin.is_some())),
                    remaining,
                )
            };
            assert_eq!(run(true), run(false));
        }
    }
    assert_eq!(c.total_changes(), writes);
    assert_eq!(catalog(c), before);
}

#[test]
fn recorded_initial_budget_value_and_raw_preserve_native_checks_and_presence() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, _) = fresh_with_stage(&p, None, true, false);
    record(&mut store, &p, &source).unwrap();
    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let initial = workflows::initial(c, &p, children["workflow"].as_str().unwrap())
        .unwrap()
        .unwrap();
    invocation_budgets::verify(c, &p, &initial).unwrap();
    let command = initial["command"].clone();
    let definition = initial["construction"]["definition"].clone();
    let body = object!({"invocation_budget":initial["invocation_budget"],
        "invocation_origin":initial["invocation_origin"]});
    assert!(initial.get("invocation_origin").is_some());
    original_generation_budget(&p, &command, body.get("invocation_budget")).unwrap();
    operation.finish(c, Ok(())).unwrap();
    let before = catalog(c);
    let writes = c.total_changes();
    let mut cases = vec![body.clone()];
    for field in ["invocation_budget", "invocation_origin"] {
        let mut missing = body.clone();
        missing.as_object_mut().unwrap().remove(field);
        cases.push(missing);
        for value in [Value::Null, object!({}), object!({"extra":[{},{}]})] {
            let mut damaged = body.clone();
            damaged[field] = value;
            cases.push(damaged);
        }
    }
    for field in ["anchor", "segments_used"] {
        let mut missing = body.clone();
        missing["invocation_budget"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        cases.push(missing);
        let mut damaged = body.clone();
        damaged["invocation_budget"][field] = object!({"unselected":[{},{}]});
        cases.push(damaged);
    }
    for candidate in cases {
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        let budget = candidate.get("invocation_budget");
        let origin = candidate.get("invocation_origin");
        let expected = original_generation_budget(&p, &command, budget);
        assert_eq!(
            invocation_budgets::require_generation_policy(&p, &command, budget),
            expected
        );
        assert_eq!(
            invocation_budgets::require_generation_policy_read(
                &p,
                &command,
                raw.member("invocation_budget").unwrap()
            ),
            expected
        );
        for allowance in [0, 1, p.limits.nodes] {
            let run = |mode| {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let remaining = read_operation::remaining_work(c);
                read_operation::step(c, remaining - allowance).unwrap();
                let result = match mode {
                    0 => original_initial_budget(c, &p, &command, &definition, budget, origin),
                    1 => invocation_budgets::verify_initial_parts(
                        c,
                        &p,
                        &command,
                        &definition,
                        budget.map(json::FieldRead::Value),
                        origin.map(json::FieldRead::Value),
                    ),
                    _ => invocation_budgets::verify_initial_parts(
                        c,
                        &p,
                        &command,
                        &definition,
                        raw.member("invocation_budget").unwrap(),
                        raw.member("invocation_origin").unwrap(),
                    ),
                };
                let remaining = read_operation::remaining_work(c);
                (operation.finish(c, result), remaining)
            };
            let expected = run(0);
            assert_eq!(run(1), expected);
            assert_eq!(run(2), expected);
        }
    }
    // Wrong policy must precede missing budget; missing anchor remains null DATA
    // for clock parsing rather than being confused with optional budget absence.
    let mut unbudgeted = command;
    unbudgeted["arguments"]
        .as_object_mut()
        .unwrap()
        .remove("invocation_policy");
    assert_eq!(
        invocation_budgets::require_generation_policy_read(&p, &unbudgeted, None),
        Err(Error("UNSUPPORTED_INVOCATION_BUDGET"))
    );
    assert_eq!(c.total_changes(), writes);
    assert_eq!(catalog(c), before);
}

#[test]
fn recovered_birth_raw_initial_keeps_native_body_and_later_marker_priority() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, _) = fresh_with_stage(&p, None, true, false);
    record(&mut store, &p, &source).unwrap();
    let c = &store.connection;
    let id = children["workflow"].as_str().unwrap();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let initial = workflows::initial(c, &p, id).unwrap().unwrap();
    let raw: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_INTENDED'",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let body: Value = serde_json::from_slice(&raw).unwrap();
    let before = catalog(c);
    let writes = c.total_changes();
    let read = json::FieldRead::canonical(&raw, p.limits).unwrap();
    birth::verify_recovered_birth(c, &p, read, &initial["command"]).unwrap();
    for field in ["source_intention_recovery", "baseline"] {
        let mut damaged = body.clone();
        damaged[field] = object!({"unselected":[{},{}]});
        let bytes = canonical(&damaged, &p).unwrap();
        let read = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        assert_eq!(
            birth::verify_recovered_birth(c, &p, read, &initial["command"]),
            Err(Error("CORRUPT_STORE")),
            "{field}"
        );
    }
    assert_eq!(c.total_changes(), writes);
    assert_eq!(catalog(c), before);
    operation.finish(c, Ok(())).unwrap();
    // Distinct failure category proves native evidence still precedes malformed
    // marker comparison, rather than two indistinguishable CORRUPT_STOREs.
    let mut damaged = body;
    damaged["source_intention_recovery"] = Value::Null;
    let bytes = canonical(&damaged, &p).unwrap();
    let read = json::FieldRead::canonical(&bytes, p.limits).unwrap();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    read_operation::expire_after_native_phase(c, 1);
    let result = birth::verify_recovered_birth(c, &p, read, &initial["command"]);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(c.total_changes(), writes);
    assert_eq!(catalog(c), before);
}

#[test]
fn missing_source_intention_is_metadata_only_then_existing_segment_executes() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, built) = fresh_with_stage(&p, None, true, false);
    let original = store.stamp();
    let before = catalog(&store.connection);
    assert_eq!(
        acquire(&mut store, &p, &source, false),
        Err(Error("WORKFLOW_NOT_FOUND"))
    );
    assert_eq!(catalog(&store.connection), before);
    let receipt = record(&mut store, &p, &source).unwrap();
    assert_eq!(receipt["phase"], "INTENTION_RECORDED:1");
    assert_eq!(
        receipt["producer_owner_generation"],
        original.generation.to_string()
    );
    assert_eq!(
        receipt["owner_generation"],
        (original.generation + 1).to_string()
    );
    assert_eq!(
        store.source_workflow_request(&source),
        Err(Error("STALE_OWNER"))
    );
    let born = catalog(&store.connection);
    assert_eq!(record(&mut store, &p, &source).unwrap(), receipt);
    assert_eq!(catalog(&store.connection), born);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let initial = workflows::initial(
        &store.connection,
        &p,
        children["workflow"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert!(initial.recovered_intention());
    assert_eq!(initial["records"]["run"]["record_id"], receipt["run_id"]);
    assert_eq!(initial["task_commands"], receipt["task_commands"]);
    assert_eq!(initial["owner_generation"], receipt["owner_generation"]);
    let root = super::super::initial(
        &store.connection,
        &p,
        source["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(initial["invocation_budget"], root["invocation_budget"]);
    invocation_budgets::InvocationDeadline::from_initial_budget(&p, &initial["invocation_budget"])
        .unwrap()
        .check()
        .unwrap();
    let metadata_owner = OwnerStamp {
        incarnation: original.incarnation.clone(),
        generation: original.generation + 1,
    };
    assert_eq!(
        invocation_segments::current(&store.connection, &p, &initial, &metadata_owner).err(),
        Some(Error("SOURCE_EXECUTION_SEGMENT_REQUIRED"))
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let mut short = p.clone();
    short.payload["limits"]["transaction_batch_events"] = object!("1");
    assert_eq!(
        acquire(&mut store, &short, &source, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), born);
    store.stamp = acquire(&mut store, &p, &source, false).unwrap();
    assert_eq!(store.stamp.generation, original.generation + 2);
    let child = store.recovered_source_workflow_request(&source).unwrap();
    assert_eq!(child, receipt["workflow_command"]);
    let completed = complete_live_workflow(&mut store, &p, &source, &children, &built);
    assert_eq!(completed["execution"], "SUCCEEDED");
    assert_eq!(completed["execution_segment"]["segment_index"], "2");
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let raw: Vec<u8> = store
        .connection
        .query_row("SELECT body FROM runtime_admissions", [], |r| r.get(0))
        .unwrap();
    let admission: Value = serde_json::from_slice(&raw).unwrap();
    let mut context = admission["context"].clone();
    context["owner_generation"] = metadata_owner.generation.to_string().into();
    context["read_cut"] = initial["committed_sequence"].clone();
    context["workflow_scope"]["execution_segment"] =
        invocation_budgets::initial_reference(&initial, &p).unwrap();
    assert_eq!(
        workflows::verify_task_scope(&store.connection, &p, &admission["command"], &context),
        Err(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let result = store.finish_recovered_source_command(&source).unwrap();
    assert_eq!(
        result["producer_owner_generation"],
        original.generation.to_string()
    );
    assert_eq!(result["workflow"], completed);
    assert_eq!(record(&mut store, &p, &source).unwrap(), receipt);
}

#[test]
fn source_birth_rolls_back_owner_authority_records_memberships_and_projections() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, _, _) = fresh_with_stage(&p, None, true, false);
    let before = catalog(&store.connection);
    for (condition, count) in [
        ("BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED'", 0),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_WORKFLOW_INTENTION_RECOVERED'",
            1,
        ),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='WORKFLOW_INTENDED'",
            2,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts f JOIN workspace_header h ON h.last_sequence=f.sequence AND h.generation=f.owner_generation JOIN workflows w ON w.intended_sequence=f.sequence JOIN workflow_tasks t ON t.workflow_id=w.command_id WHERE f.sequence=NEW.valid_from AND f.kind='WORKFLOW_INTENDED' AND json_type(CAST(f.canonical_body AS TEXT),'$.source_intention_recovery')='object')",
            3,
        ),
    ] {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER birth_abort {condition} BEGIN SELECT RAISE(ABORT,'birth boundary reached'); END;")).unwrap();
        assert_eq!(record(&mut store, &p, &source), Err(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER birth_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(catalog(&store.connection), before);
    }
    store.connection.execute_batch("CREATE TEMP TRIGGER birth_abort BEFORE INSERT ON facts WHEN NEW.kind='OWNER_ACQUIRED' BEGIN SELECT RAISE(ABORT,'birth admitted'); END;").unwrap();
    let (mut low, mut high) = (1, p.limit("transaction_batch_bytes").unwrap());
    while low < high {
        let middle = low + (high - low) / 2;
        let mut bounded = p.clone();
        bounded.payload["limits"]["transaction_batch_bytes"] = middle.to_string().into();
        match record(&mut store, &bounded, &source) {
            Err(Error("RESOURCE_LIMIT")) => low = middle + 1,
            Err(Error("STORAGE_IO")) => high = middle,
            other => panic!("unexpected birth byte probe: {other:?}"),
        }
        assert_eq!(catalog(&store.connection), before);
    }
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_bytes"] = low.to_string().into();
    assert_eq!(
        record(&mut store, &exact, &source),
        Err(Error("STORAGE_IO"))
    );
    store
        .connection
        .execute_batch("DROP TRIGGER birth_abort")
        .unwrap();
    let mut short = exact.clone();
    short.payload["limits"]["transaction_batch_bytes"] = (low - 1).to_string().into();
    assert_eq!(
        record(&mut store, &short, &source),
        Err(Error("RESOURCE_LIMIT"))
    );
    short = exact.clone();
    short.payload["limits"]["transaction_batch_events"] = object!("2");
    assert_eq!(
        record(&mut store, &short, &source),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(catalog(&store.connection), before);
    exact.payload["limits"]["transaction_batch_events"] = object!("3");
    let receipt = record(&mut store, &exact, &source).unwrap();
    let after = catalog(&store.connection);
    assert_eq!(record(&mut store, &p, &source).unwrap(), receipt);
    assert_eq!(catalog(&store.connection), after);
    eprintln!("source_birth_exact_batch_bytes={low} exact_events=3 catalog_rollback=true");
}

#[test]
fn source_birth_coherent_provenance_removal_and_substitution_refuse_replay_and_acquisition() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let (_scratch, mut store, source, children, _) = fresh_with_stage(&p, None, true, false);
    let receipt = record(&mut store, &p, &source).unwrap();
    let workflow = children["workflow"].as_str().unwrap();
    let (sequence, raw): (i64, Vec<u8>) = store
        .connection
        .query_row(
            "SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let original: Value = serde_json::from_slice(&raw).unwrap();
    let authority_sequence: i64 = receipt["authority"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let authority_row: Vec<rusqlite::types::Value> = store
        .connection
        .query_row(
            "SELECT * FROM facts WHERE sequence=?1",
            [authority_sequence],
            |r| (0..r.as_ref().column_count()).map(|i| r.get(i)).collect(),
        )
        .unwrap();
    let authority: Value = serde_json::from_slice(
        &store
            .connection
            .query_row::<Vec<u8>, _, _>(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [authority_sequence],
                |r| r.get(0),
            )
            .unwrap(),
    )
    .unwrap();
    for mutation in [
        "missing",
        "null",
        "source-digest",
        "all-birth-witnesses-removed",
    ] {
        let mut body = original.clone();
        match mutation {
            "missing" => {
                body.as_object_mut()
                    .unwrap()
                    .remove("source_intention_recovery");
            }
            "null" => body["source_intention_recovery"] = Value::Null,
            "source-digest" => {
                let mut changed = authority.clone();
                changed["source_intended_digest"] = format!("sha256:{}", "f".repeat(64)).into();
                let bytes = canonical(&changed, &p).unwrap();
                let digest = identity::blob_digest(&bytes);
                store
                    .connection
                    .execute(
                        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                        params![bytes, digest, authority_sequence],
                    )
                    .unwrap();
                body["source_intention_recovery"]["digest"] = digest.into();
            }
            _ => {
                body.as_object_mut()
                    .unwrap()
                    .remove("source_intention_recovery");
                store
                    .connection
                    .execute(
                        "UPDATE facts SET causal_sequence=?1 WHERE sequence=?2",
                        params![authority_sequence - 1, sequence],
                    )
                    .unwrap();
                store
                    .connection
                    .execute("DELETE FROM facts WHERE sequence=?1", [authority_sequence])
                    .unwrap();
            }
        }
        let bytes = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&bytes);
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![bytes, digest, sequence],
            )
            .unwrap();
        store
            .connection
            .execute(
                "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
                params![bytes, digest, workflow],
            )
            .unwrap();
        store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='metadata' AND entity_key=?3 AND valid_from=?4",params![bytes,digest,workflow,sequence]).unwrap();
        let before = catalog(&store.connection);
        assert_eq!(
            record(&mut store, &p, &source),
            Err(Error("CORRUPT_STORE")),
            "{mutation}"
        );
        assert_eq!(
            acquire(&mut store, &p, &source, false),
            Err(Error("CORRUPT_STORE")),
            "{mutation}"
        );
        assert_eq!(catalog(&store.connection), before);
        if mutation == "all-birth-witnesses-removed" {
            store
                .connection
                .execute(
                    "INSERT INTO facts VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    rusqlite::params_from_iter(authority_row.iter()),
                )
                .unwrap();
            store
                .connection
                .execute(
                    "UPDATE facts SET causal_sequence=?1 WHERE sequence=?2",
                    params![authority_sequence, sequence],
                )
                .unwrap();
        } else {
            let bytes = canonical(&authority, &p).unwrap();
            store
                .connection
                .execute(
                    "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                    params![bytes, identity::blob_digest(&bytes), authority_sequence],
                )
                .unwrap();
        }
        let digest = identity::blob_digest(&raw);
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![raw, digest, sequence],
            )
            .unwrap();
        store
            .connection
            .execute(
                "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3",
                params![raw, digest, workflow],
            )
            .unwrap();
        store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='metadata' AND entity_key=?3 AND valid_from=?4",params![raw,digest,workflow,sequence]).unwrap();
        assert_eq!(record(&mut store, &p, &source).unwrap(), receipt);
    }
}

#[test]
fn source_birth_first_acquisition_refuses_surviving_inactive_task_evidence() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    for evidence in ["fact", "inactive-admission", "completion"] {
        let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
        let (_scratch, mut store, source, _, _) = fresh_with_stage(&p, None, true, false);
        let receipt = record(&mut store, &p, &source).unwrap();
        let task = receipt["task_commands"]["unit"].as_str().unwrap();
        let generation: i64 = receipt["owner_generation"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let owner = OwnerStamp {
            incarnation: store.stamp.incarnation.clone(),
            generation,
        };
        let cut = publication::cut(&store.connection).unwrap();
        // These are deliberately retained/forged scope-local evidence images,
        // not testimony that the metadata-only owner legitimately ran a task.
        // All SQL/FK constraints and the earlier free-reservation gate remain
        // valid, so only the explicit first-acquisition presence fence denies.
        let body = object!({"state":"TERMINAL","run_id":receipt["run_id"],"command_id":task,"owner_generation":generation.to_string()});
        let bytes = canonical(&body, &p).unwrap();
        let digest = identity::blob_digest(&bytes);
        let tx = store
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        if evidence == "fact" {
            fact(
                &tx,
                cut + 1,
                &owner,
                task,
                "TASK_WORKER_PERMITTED",
                &body,
                &p,
            )
            .unwrap();
            tx.execute(
                "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
                [cut + 1],
            )
            .unwrap();
            let workspace = state(&tx).unwrap();
            projection(&tx, "workspace", cut + 1, &workspace, &p).unwrap();
        } else {
            tx.execute(
                "INSERT INTO intents VALUES(?1,?2,'run_task',?3,?4,?3,?5)",
                params![task, owner.incarnation, digest, bytes, cut],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO runtime_admissions VALUES(?1,?2,'TERMINAL',?3,?2,?4,?4,?5)",
                params![task, digest, bytes, cut, event_id("channel").unwrap()],
            )
            .unwrap();
            if evidence == "completion" {
                tx.execute(
                    "INSERT INTO task_completions VALUES(?1,?2,?3,?4,?3,?5)",
                    params![task, event_id("message").unwrap(), digest, bytes, cut],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
        assert_eq!(
            store
                .connection
                .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                    .get::<_, i64>(
                    0
                ))
                .unwrap(),
            0
        );
        runtime_admissions::ensure_free(&store.connection, &p).unwrap();
        let before = catalog(&store.connection);
        assert_eq!(
            acquire(&mut store, &p, &source, false),
            Err(Error("SOURCE_METADATA_BIRTH_HAS_TASK_EVIDENCE")),
            "{evidence}"
        );
        assert_eq!(catalog(&store.connection), before);
    }
}

#[test]
fn source_birth_contract_is_unshipped_and_requires_source_execution_recovery() {
    use crate::storage_format::*;
    let mut candidate = manifest().unwrap();
    assert!(
        candidate["required_contracts"]
            .get(SOURCE_INTENTION_RECOVERY)
            .is_none()
    );
    for capability in [
        SOURCE_INTENTION_RECOVERY,
        SOURCE_INVOCATION_RECOVERY,
        SOURCE_INVOCATION_EXECUTION,
        SOURCE_FINALIZATION_RECOVERY,
        INVOCATION_BUDGET,
        INVOCATION_CLOCK_DOMAIN,
        INVOCATION_EXECUTION,
        INVOCATION_RECOVERY,
    ] {
        candidate["required_contracts"][capability] = object!(1);
    }
    validate_manifest(&candidate).unwrap();
    candidate["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove(SOURCE_INVOCATION_RECOVERY);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    candidate["required_contracts"][SOURCE_INVOCATION_RECOVERY] = object!(1);
    validate_manifest(&candidate).unwrap();
    candidate["required_contracts"][SOURCE_INTENTION_RECOVERY] = object!(2);
    assert_eq!(
        validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
}

#[test]
fn source_birth_original_overall_and_segment_exhaustion_refuse_before_publication() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    for exhausted in [true, false] {
        let extra = object!({"invocation_policy":{"version":2,"clock_kind":"LINUX_BOOTTIME_TIME_NAMESPACE_CS:2",
            "recovery":"QUIESCENT_NEVER_ADMITTED:1","maximum_segments":if exhausted {"1"} else {"3"},
            "overall_deadline_ms":if exhausted {"30000"} else {"1000"},"segment_deadline_ms":if exhausted {"9000"} else {"1000"}}});
        let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
        let (_scratch, mut store, source, _, _) = fresh_with_stage(&p, Some(&extra), true, false);
        if !exhausted {
            // The 1000 ms overall budget passes on the held clock, not by sleeping.
            crate::workspace::invocation_budgets::frozen_clock::advance(1010, &p);
        }
        let before = catalog(&store.connection);
        assert_eq!(
            record(&mut store, &p, &source),
            Err(Error(if exhausted {
                "INVOCATION_SEGMENTS_EXHAUSTED"
            } else {
                "INVOCATION_BUDGET_EXPIRED"
            }))
        );
        assert_eq!(catalog(&store.connection), before);
    }
}
