//! Independent controls adapted to the frozen private API; UNRUN at V2 delivery.
//! Private-field toy pairings test representation, NEVER native authority.
//! Coordinator owns cfg-only module wiring and production observation probes.
use super::*;
use read_operation::Operation;
use std::time::Instant;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn toy() -> Value {
    object!({"arguments":{"task_path":"path/λ\\\"\n", "nested":[null,true,12345]},
        "command_id":"representation-only", "escaped":"\tλ"})
}

fn expected(command: &Value, p: &OperationalProfile, definition: &str) -> Result<String, Error> {
    let bytes = identity::canonical(command, p.limits)?;
    Ok(format!(
        "expansion-task:{definition}:{}",
        identity::blob_digest(&bytes)
    ))
}

// Child-module cfg-only literal. No production/public pairing constructor.
fn paired<'a>(command: &'a Value, digest: &'a str, p: &OperationalProfile) -> CommandEncoding<'a> {
    assert_eq!(
        digest,
        identity::blob_digest(&identity::canonical(command, p.limits).unwrap())
    );
    CommandEncoding {
        command,
        digest,
        limits: p.limits,
    }
}

fn key(
    c: &Connection,
    p: &OperationalProfile,
    command: CommandView<'_>,
    id: &str,
) -> Result<String, Error> {
    expansion_children::task_cache_key(c, p, command, id)
}

fn shape(v: &Value, depth: usize) -> (usize, usize) {
    let children: Vec<&Value> = match v {
        Value::Object(fields) => fields.values().collect(),
        Value::Array(items) => items.iter().collect(),
        _ => Vec::new(),
    };
    children.into_iter().fold((1, depth), |(n, d), child| {
        let (cn, cd) = shape(child, depth + 1);
        (n.checked_add(cn).unwrap(), d.max(cd))
    })
}

#[test]
fn exact_borrow_preserves_actual_root_digest_and_full_utf8_key() {
    let p = profile();
    let command = toy();
    let digest = identity::blob_digest(&identity::canonical(&command, p.limits).unwrap());
    let token = paired(&command, &digest, &p);
    let view = CommandView::Encoded(&token);
    assert!(std::ptr::eq(view.value(), &command));
    assert_eq!(token.digest.as_ptr(), digest.as_ptr());
    assert!(std::ptr::eq(CommandView::Raw(&command).value(), &command));
    let id = "definition:toy/λ"; // Synthetic ID tests ONLY the pure formatter.
    let golden = expected(&command, &p, id).unwrap();
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    expansion_children::take_command_key_probe();
    assert_eq!(key(&c, &p, view, id), Ok(golden.clone()));
    assert_eq!(
        expansion_children::take_command_key_probe(),
        (0, vec![golden])
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn raw_oracle_charges_canonical_bytes_not_key_bytes() {
    let p = profile();
    let command = toy();
    let id = "toy";
    let bytes = identity::canonical(&command, p.limits).unwrap();
    let golden = expected(&command, &p, id).unwrap();
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    expansion_children::take_command_key_probe();
    let before = read_operation::remaining_work(&c);
    assert_eq!(
        key(&c, &p, CommandView::Raw(&command), id),
        Ok(golden.clone())
    );
    assert_eq!(before - read_operation::remaining_work(&c), bytes.len());
    assert_eq!(
        expansion_children::take_command_key_probe(),
        (1, vec![golden])
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn exact_encoded_work_is_four_checks_plus_full_owned_key_bytes() {
    let p = profile();
    let command = toy();
    let id = "toy/λ";
    let digest = identity::blob_digest(&identity::canonical(&command, p.limits).unwrap());
    let token = paired(&command, &digest, &p);
    let golden = expected(&command, &p, id).unwrap();
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    assert_eq!(
        key(&c, &p, CommandView::Encoded(&token), id),
        Ok(golden.clone())
    );
    assert_eq!(
        before - read_operation::remaining_work(&c),
        4 + golden.len()
    );
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn changed_valid_each_limit_same_profile_id_reaches_raw_fallback() {
    check_limits(false);
}

#[test]
fn meaningful_short_each_limit_matches_raw_encoder_not_an_invented_digits_rule() {
    check_limits(true);
}

fn check_limits(short: bool) {
    let p = profile();
    let command = toy();
    let id = "toy";
    let bytes = identity::canonical(&command, p.limits).unwrap();
    let digest = identity::blob_digest(&bytes);
    let token = paired(&command, &digest, &p);
    let (nodes, depth) = shape(&command, 0);
    for field in ["bytes", "nodes", "depth", "integer_digits"] {
        let mut foreign = p.clone(); // Construct outside the active operation.
        let current = match field {
            "bytes" => p.limits.bytes,
            "nodes" => p.limits.nodes,
            "depth" => p.limits.depth,
            _ => p.limits.integer_digits,
        };
        let changed = if short {
            match field {
                "bytes" => bytes.len() - 1,
                "nodes" => nodes - 1,
                "depth" => depth - 1,
                _ => 1,
            }
        } else if field == "depth" && current == 64 {
            63
        } else {
            current.checked_add(1).unwrap()
        };
        assert_ne!(current, changed);
        match field {
            "bytes" => foreign.limits.bytes = changed,
            "nodes" => foreign.limits.nodes = changed,
            "depth" => foreign.limits.depth = changed,
            _ => foreign.limits.integer_digits = changed,
        }
        assert_eq!(foreign.profile_id, p.profile_id); // Not full policy equivalence.
        if short && field != "integer_digits" {
            assert_eq!(
                identity::canonical(&command, foreign.limits),
                Err(Error("RESOURCE_LIMIT"))
            );
        } else {
            // Already parsed integer digits are not capped by baseline encode.
            assert!(identity::canonical(&command, foreign.limits).is_ok());
        }
        compare_fallback(&p, &foreign, &command, &token, id);
    }
}

fn compare_fallback(
    p: &OperationalProfile,
    foreign: &OperationalProfile,
    command: &Value,
    token: &CommandEncoding<'_>,
    id: &str,
) {
    let oracle = expected(command, foreign, id); // Independent, outside active work.
    let mut outcomes = Vec::new();
    let mut costs = Vec::new();
    for encoded in [false, true] {
        let c = Connection::open_in_memory().unwrap();
        let op = Operation::begin(&c, p, Instant::now()).unwrap();
        expansion_children::take_command_key_probe();
        let before = read_operation::remaining_work(&c);
        let view = if encoded {
            CommandView::Encoded(token)
        } else {
            CommandView::Raw(command)
        };
        let result = key(&c, foreign, view, id);
        costs.push(before - read_operation::remaining_work(&c));
        let (entries, keys) = expansion_children::take_command_key_probe();
        assert_eq!(entries, 1, "must reach canonical encoding, not select_task");
        assert_eq!(
            keys,
            oracle
                .as_ref()
                .ok()
                .cloned()
                .into_iter()
                .collect::<Vec<_>>()
        );
        outcomes.push(op.finish(&c, result));
    }
    assert_eq!(outcomes[0], oracle);
    assert_eq!(outcomes[1], outcomes[0]);
    assert_eq!(costs[1], 4 + costs[0]); // No new keylen charge on fallback.
}

#[test]
fn invalid_zero_each_limit_and_unsupported_depth_match_raw_factory_error() {
    let p = profile();
    let command = toy();
    let digest = identity::blob_digest(&identity::canonical(&command, p.limits).unwrap());
    let token = paired(&command, &digest, &p);
    for field in ["bytes", "nodes", "depth", "integer_digits", "depth65"] {
        let mut foreign = p.clone();
        match field {
            "bytes" => foreign.limits.bytes = 0,
            "nodes" => foreign.limits.nodes = 0,
            "depth" => foreign.limits.depth = 0,
            "integer_digits" => foreign.limits.integer_digits = 0,
            _ => foreign.limits.depth = 65,
        }
        assert_eq!(
            identity::canonical(&command, foreign.limits),
            Err(Error(if field == "depth65" {
                "UNSUPPORTED_DEPTH"
            } else {
                "INVALID_LIMITS"
            }))
        );
        compare_fallback(&p, &foreign, &command, &token, "toy");
    }
}

#[test]
fn raw_noninteger_refuses_without_owned_key() {
    let p = profile();
    let command = object!({"number":2.3});
    // No forged Encoded token for a command that cannot be canonically minted.
    let oracle = expected(&command, &p, "toy");
    assert!(oracle.is_err());
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    expansion_children::take_command_key_probe();
    assert_eq!(key(&c, &p, CommandView::Raw(&command), "toy"), oracle);
    assert_eq!(expansion_children::take_command_key_probe(), (1, vec![]));
    op.finish(&c, Ok(())).unwrap();
}

#[test]
fn exact_one_short_zero_work_reserves_before_owned_format_and_latches() {
    let p = profile();
    let command = toy();
    let id = "toy/λ";
    let digest = identity::blob_digest(&identity::canonical(&command, p.limits).unwrap());
    let token = paired(&command, &digest, &p);
    let golden = expected(&command, &p, id).unwrap();
    let cost = 4 + golden.len();
    for allowed in [0, cost - 1, cost] {
        let c = Connection::open_in_memory().unwrap();
        let op = Operation::begin(&c, &p, Instant::now()).unwrap();
        let left = read_operation::remaining_work(&c);
        read_operation::step(&c, left.checked_sub(allowed).unwrap()).unwrap();
        expansion_children::take_command_key_probe();
        let result = key(&c, &p, CommandView::Encoded(&token), id);
        if allowed == cost {
            assert_eq!(result, Ok(golden.clone()));
            assert_eq!(
                expansion_children::take_command_key_probe(),
                (0, vec![golden.clone()])
            );
            assert_eq!(read_operation::remaining_work(&c), 0);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(expansion_children::take_command_key_probe(), (0, vec![]));
        }
        assert_eq!(read_operation::step(&c, 1), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn held_borrow_cannot_mask_or_renew_latched_artifact_deadline() {
    let p = profile();
    let command = toy();
    let digest = identity::blob_digest(&identity::canonical(&command, p.limits).unwrap());
    let token = paired(&command, &digest, &p);
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    read_operation::latch_artifact_deadline_for_test(&c);
    expansion_children::take_command_key_probe();
    assert_eq!(
        key(&c, &p, CommandView::Encoded(&token), "toy"),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(expansion_children::take_command_key_probe(), (0, vec![]));
    assert_eq!(read_operation::step(&c, 0), Err(Error("ARTIFACT_DEADLINE")));
    assert!(std::ptr::eq(CommandView::Encoded(&token).value(), &command));
    assert_eq!(op.finish(&c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));
    // No cross-operation native reuse claim: this carrier was only a toy.
}

#[test]
fn command_digest_golden_is_not_whole_or_compact_body_digest() {
    let p = profile();
    let command = toy();
    let bytes = identity::canonical(&command, p.limits).unwrap();
    let digest = identity::blob_digest(&bytes);
    let body = object!({"command":command,"request_digest":digest,"other":"whole body"});
    let body_digest = identity::blob_digest(&identity::canonical(&body, p.limits).unwrap());
    assert_ne!(body_digest, digest);
    let token = paired(
        &body["command"],
        body["request_digest"].as_str().unwrap(),
        &p,
    );
    let golden = expected(&body["command"], &p, "toy").unwrap();
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    assert_eq!(key(&c, &p, CommandView::Encoded(&token), "toy"), Ok(golden));
    op.finish(&c, Ok(())).unwrap();
    // Actual compact-body distinction is asserted by the genuine helper.
}

/// ONE helper for all three existing native fixtures. No Snapshot, sleep or new budget.
pub(in crate::workspace) fn check(store: &Store<'_>, initial: &WorkflowInitialView, path: &str) {
    let c = &store.connection;
    let p = store.profile;
    let image = task_proposals::controls::image(c);
    let header = std::fs::read(store.root.path("format.json")).unwrap();
    let op = Operation::begin(c, p, Instant::now()).unwrap();
    let family = expansion_families::read(c, p, initial, path);
    let family = op.finish(c, family).unwrap().unwrap();
    let members = family["outputs"]["result"]["collection"]
        .as_array()
        .unwrap();
    if members.is_empty() {
        eprintln!("command encoding: empty family; native child subcases SKIPPED (no command)");
    }
    for (ordinal, member) in members.iter().enumerate() {
        let id = member["command_id"].as_str().unwrap();
        take_command_encoding_mint_probe();
        expansion_children::take_command_key_probe();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let admission = load(c, p, id);
        let admission = op.finish(c, admission).unwrap().unwrap();
        let (mints, mint_work) = take_command_encoding_mint_probe();
        // Recursive cold loads can mint other admissions; no invented exact1.
        assert!(mints >= 1);
        assert_eq!(mints, mint_work);
        let (raw_entries, production_keys) = expansion_children::take_command_key_probe();
        assert_eq!(raw_entries, 0, "real cold admission forwards encoded route");
        let command = &admission["command"];
        let command_bytes = identity::canonical(command, p.limits).unwrap();
        let command_digest = identity::blob_digest(&command_bytes);
        assert_eq!(admission["request_digest"], command_digest);
        let definition = admission["context"]["definition_id"].as_str().unwrap();
        let golden = expected(command, p, definition).unwrap();
        assert!(
            production_keys.iter().filter(|k| **k == golden).count() >= 2,
            "credential and workflow lookups retain the complete actual-command key"
        );
        let raw: Vec<u8> = c
            .query_row(
                "SELECT body FROM runtime_admissions WHERE command_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        let raw_body_digest = identity::blob_digest(&raw);
        let mut body = json::parse(&raw, p.limits).unwrap();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let compact = compact_bytes(c, p, &mut body);
        let compact = op.finish(c, compact).unwrap();
        let compact_digest = identity::blob_digest(&compact);
        assert_ne!(command_digest, raw_body_digest);
        assert_ne!(command_digest, compact_digest);

        // Production token cannot escape load_uncached. This new cfg pairing
        // from genuinely loaded bytes tests representation, NOT mint placement.
        take_command_encoding_mint_probe();
        let token = paired(command, admission["request_digest"].as_str().unwrap(), p);
        assert_eq!(
            take_command_encoding_mint_probe(),
            (0, 0),
            "cfg-only held representation pairing is not a production mint"
        );
        assert_eq!(
            initial["construction"]["definition"]["record_id"],
            admission["context"]["definition_id"]
        );
        check_native_routes(
            store,
            command,
            &initial["construction"]["definition"],
            &golden,
            &token,
        );
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let left = read_operation::remaining_work(c);
        assert_eq!(
            key(c, p, CommandView::Encoded(&token), definition),
            Ok(golden.clone())
        );
        assert_eq!(left - read_operation::remaining_work(c), 4 + golden.len());
        op.finish(c, Ok(())).unwrap();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        expansion_children::take_command_key_probe();
        let left = read_operation::remaining_work(c);
        assert_eq!(key(c, p, CommandView::Raw(command), definition), Ok(golden));
        assert_eq!(
            left - read_operation::remaining_work(c),
            command_bytes.len()
        );
        assert_eq!(expansion_children::take_command_key_probe().0, 1);
        op.finish(c, Ok(())).unwrap();
        if ordinal == 0 {
            cold_faults(c, p, id, &body, &raw_body_digest, &compact_digest);
        }
    }
    take_command_encoding_mint_probe();
    expansion_children::take_command_key_probe();
    expansion_children::take_fresh_command_key_probe();
    assert_eq!(task_proposals::controls::image(c), image);
    assert_eq!(
        std::fs::read(store.root.path("format.json")).unwrap(),
        header
    );
}

fn check_native_routes(
    store: &Store<'_>,
    command: &Value,
    definition: &Value,
    golden: &str,
    held_encoding: &CommandEncoding<'_>,
) {
    let c = &store.connection;
    let p = store.profile;
    let id = command["command_id"].as_str().unwrap();
    assert!(std::ptr::eq(held_encoding.command(), command));

    // Native preloading is explicit: it isolates the Raw wrapper's one key
    // lookup from recursive cold admission proof/key work. No memo is forged.
    // Each route owns a NEW finite operation; no budget or deadline is renewed.
    let op = Operation::begin(c, p, Instant::now()).unwrap();
    load(c, p, id).unwrap().unwrap();
    expansion_children::take_command_key_probe();
    expansion_children::take_fresh_command_key_probe();
    let raw = expansion_children::task_view_for_command(c, p, command, definition);
    let raw = op.finish(c, raw).unwrap();
    assert_eq!(
        expansion_children::take_command_key_probe(),
        (1, vec![golden.to_owned()]),
        "real Raw task view canonicalizes the actual native command once"
    );
    assert_eq!(
        expansion_children::take_fresh_command_key_probe(),
        (0, vec![])
    );
    // Comparisons/serialization occur outside native operations and their meter.
    let raw_bytes = identity::canonical(raw.as_ref(), p.limits).unwrap();

    let op = Operation::begin(c, p, Instant::now()).unwrap();
    load(c, p, id).unwrap().unwrap();
    expansion_children::take_command_key_probe();
    expansion_children::take_fresh_command_key_probe();
    let verified = expansion_children::verify_task_for_command(c, p, command, definition);
    op.finish(c, verified).unwrap();
    assert_eq!(
        expansion_children::take_command_key_probe(),
        (1, vec![golden.to_owned()]),
        "real Raw workflow verification canonicalizes the actual native command once"
    );
    assert_eq!(
        expansion_children::take_fresh_command_key_probe(),
        (0, vec![])
    );

    // No preload on this route: the actual writer/permission-facing resolver
    // authenticates the complete native seal before its separate old key path.
    // A closed fixture is not silently replaced or treated as an expected error.
    let op = Operation::begin(c, p, Instant::now()).unwrap();
    expansion_children::take_command_key_probe();
    expansion_children::take_fresh_command_key_probe();
    let fresh = expansion_children::fresh_task_for_command(c, p, &store.root, command, definition);
    let fresh = op.finish(c, fresh).unwrap();
    assert_eq!(
        expansion_children::take_fresh_command_key_probe(),
        (1, vec![golden.to_owned()]),
        "real fresh full-seal resolution retains its own whole-command encoding path"
    );
    let fresh_bytes = identity::canonical(fresh.as_ref(), p.limits).unwrap();
    assert_eq!(
        fresh_bytes, raw_bytes,
        "fresh seal and Raw native task views agree"
    );
    assert!(std::ptr::eq(held_encoding.command(), command));

    // Recursive native work may mint other admissions. Do not mistake that
    // global count for a mint caused by holding this cfg-only representation.
    take_command_encoding_mint_probe();
    expansion_children::take_command_key_probe();
    expansion_children::take_fresh_command_key_probe();
}

fn cold_faults(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    original: &Value,
    original_body_digest: &str,
    original_compact_digest: &str,
) {
    let image = task_proposals::controls::image(c);
    let sequence = original["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    for fault in [
        "wrong-request-digest",
        "null-request-digest",
        "missing-request-digest",
        "original-full-body-digest-substitute",
        "original-compact-digest-substitute",
    ] {
        let mut changed = original.clone();
        match fault {
            "missing-request-digest" => {
                changed.as_object_mut().unwrap().remove("request_digest");
            }
            "null-request-digest" => changed["request_digest"] = Value::Null,
            "original-full-body-digest-substitute" => {
                changed["request_digest"] = original_body_digest.into()
            }
            "original-compact-digest-substitute" => {
                changed["request_digest"] = original_compact_digest.into()
            }
            _ => changed["request_digest"] = format!("sha256:{}", "0".repeat(64)).into(),
        }
        assert_ne!(
            changed.get("request_digest"),
            original.get("request_digest")
        );
        // Independently establish all JSON/command gates before the target.
        let full = identity::canonical(&changed, p.limits).unwrap();
        assert_eq!(json::parse(&full, p.limits).unwrap(), changed);
        if fault == "missing-request-digest" {
            assert!(exact_fields(changed.as_object().unwrap(), FIELDS).is_err());
        } else {
            exact_fields(changed.as_object().unwrap(), FIELDS).unwrap();
        }
        task_context::validate_run_intent(&changed["command"], p.limits).unwrap();
        assert_eq!(changed["intent_id"], id);
        assert_eq!(changed["command_id"], id);
        assert_eq!(changed["command"]["command_id"], id);
        let command_digest =
            identity::blob_digest(&identity::canonical(&changed["command"], p.limits).unwrap());
        assert_ne!(
            changed.get("request_digest"),
            Some(&object!(command_digest))
        );
        let full_digest = identity::blob_digest(&full);
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let compact = compact_bytes(c, p, &mut changed);
        let compact = op.finish(c, compact).unwrap();
        let compact_digest = identity::blob_digest(&compact);
        assert!(full.len() <= p.limits.bytes && compact.len() <= p.limits.bytes);
        c.execute_batch("SAVEPOINT command_encoding_fault").unwrap();
        assert_eq!(
            c.execute(
                "UPDATE runtime_admissions SET body=?2,body_digest=?3 WHERE command_id=?1",
                params![id, full, full_digest]
            )
            .unwrap(),
            1
        );
        assert_eq!(
            c.execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, compact, compact_digest]
            )
            .unwrap(),
            1
        );
        assert_eq!(
            c.execute(
                "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                params![id, compact, compact_digest]
            )
            .unwrap(),
            1
        );
        assert_eq!(c.execute("UPDATE read_projection_versions SET body=?3,body_digest=?4 WHERE entity_key=?1 AND valid_from=?2 AND projection_name='metadata' AND projection_version='1'",
            params![id, sequence, compact, compact_digest]).unwrap(), 1);
        // Preserve a/i.request_digest ORIGINAL and equal, and every non-body SQL
        // field. Full row vs compact fact/receipt/projection are DISTINCT bytes.
        let row_gate: bool = c.query_row(
            "SELECT ((a.state='ADMITTED' AND a.terminal_sequence IS NULL) OR (a.state='TERMINAL' AND a.terminal_sequence IS NOT NULL)) AND a.body_digest=?2 AND f.incarnation=w.incarnation AND f.owner_generation BETWEEN 1 AND w.generation AND f.sequence<=w.last_sequence AND i.operation='admit_task' AND i.request_digest=a.request_digest AND i.committed_sequence=f.sequence AND i.incarnation=f.incarnation FROM runtime_admissions a JOIN facts f ON f.sequence=a.committed_sequence JOIN intents i ON i.intent_id=a.command_id JOIN workspace_header w ON w.singleton=1 WHERE a.command_id=?1",
            params![id, full_digest], |r| r.get(0)).unwrap();
        assert!(row_gate, "{fault}: earlier SQL row gate must pass");
        let copies: bool = c.query_row(
            "SELECT a.body=?3 AND a.body_digest=?4 AND typeof(a.body)='blob' AND f.entity_id=?1 AND f.kind='TASK_ADMITTED' AND f.canonical_body=?5 AND f.body_digest=?6 AND typeof(f.canonical_body)='blob' AND i.receipt_body=?5 AND i.receipt_digest=?6 AND typeof(i.receipt_body)='blob' AND v.body=?5 AND v.body_digest=?6 AND typeof(v.body)='blob' AND v.tombstone=0 AND v.valid_to IS a.terminal_sequence FROM facts f JOIN intents i ON i.intent_id=f.entity_id JOIN runtime_admissions a ON a.command_id=f.entity_id JOIN read_projection_versions v ON v.entity_key=f.entity_id AND v.valid_from=f.sequence AND v.projection_name='metadata' AND v.projection_version='1' WHERE f.sequence=?2",
            params![id, sequence, full, full_digest, compact, compact_digest], |r| r.get(0)).unwrap();
        assert!(
            copies,
            "{fault}: four canonical copies/digests/types consistent"
        );
        let fault_image = task_proposals::controls::image(c);
        take_command_encoding_mint_probe();
        expansion_children::take_command_key_probe();
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let result = load(c, p, id).map(|_| ());
        let result = op.finish(c, result);
        let mints = take_command_encoding_mint_probe();
        let keys = expansion_children::take_command_key_probe();
        let after = task_proposals::controls::image(c);
        c.execute_batch("ROLLBACK TO command_encoding_fault; RELEASE command_encoding_fault")
            .unwrap();
        assert_eq!(result, Err(Error("CORRUPT_STORE")), "{fault}");
        assert_eq!(mints, (0, 0), "{fault}: before representation mint");
        assert_eq!(keys, (0, vec![]), "{fault}: before allocated key work");
        assert_eq!(after, fault_image);
        assert_eq!(task_proposals::controls::image(c), image);
        // Missing reaches exact_fields (frozen line514), other cases digest
        // equality (line523). Terminal metadata is unchanged from genuine load.
        let op = Operation::begin(c, p, Instant::now()).unwrap();
        let reloaded = load(c, p, id);
        let reloaded = op.finish(c, reloaded).unwrap().unwrap();
        assert_eq!(*reloaded, *original, "restored genuine native reload");
        assert!(take_command_encoding_mint_probe().0 >= 1);
    }
}
