//! Genuine native managed-file completion, not a fabricated producer claim.
use super::*;

pub(super) const EXACT_KEYED_ROWS: &[u8] =
    include_bytes!("../../../tests/fixtures/keyed_expansion/exact_rows.jsonl");

thread_local! {
    static MEMBERSHIP_WITNESS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) fn membership_witness_requested() -> bool {
    MEMBERSHIP_WITNESS.with(|requested| requested.get())
}

#[test]
fn fresh_sealed_family_rejects_forged_later_member_without_caching_prefix() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            MEMBERSHIP_WITNESS.with(|requested| requested.set(false));
        }
    }
    MEMBERSHIP_WITNESS.with(|requested| assert!(!requested.replace(true)));
    let _reset = Reset;
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(false),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: true,
        guard_measurement: false,
        discovery: Some((b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n{\"key\":\"b\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"two\"}}}\n", None)),
        discovery_inputs: &["label"],
    });
}

#[test]
fn committed_producer_file_is_required_for_complete_keyed_discovery() {
    for case in [
        (
            b"{\"key\":\"a\",\"inputs\":{}}\n{\"key\":\"b\",\"inputs\":{}}\n".as_slice(),
            None,
        ),
        (b"".as_slice(), None),
        (
            b"{\"key\":\"a\",\"inputs\":{}}\n{\"key\":\"a\",\"inputs\":{}}\n".as_slice(),
            Some("DUPLICATE_EXPANSION_KEY"),
        ),
        (
            b"{\"key\":\"a\",\"inputs\":{}}\n{\"key\":null,\"inputs\":{}}\n".as_slice(),
            Some("INVALID_EXPANSION_KEY"),
        ),
        (
            b"{\"key\":\"a\",\"inputs\":{}}".as_slice(),
            Some("INVALID_EXPANSION_STREAM"),
        ),
        (
            b"{\"key\":\"a\",\"key\":\"b\",\"inputs\":{}}\n".as_slice(),
            Some("DUPLICATE_KEY"),
        ),
    ] {
        genuine_fixture_configured(FixtureSettings {
            pure: false,
            value_len: 64,
            file_completion_abort: Some(false),
            mapped: false,
            diagnostic_budget: None,
            completion_scope: false,
            task_candidate: true,
            cancellation_controls: false,
            sealing: false,
            guard_measurement: false,
            discovery: Some(case),
            discovery_inputs: &[],
        });
    }
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(true),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: false,
        guard_measurement: false,
        discovery: Some((b"{\"key\":\"a\",\"inputs\":{}}\n", None)),
        discovery_inputs: &[],
    });
    genuine_fixture_configured(FixtureSettings {
        pure:false,value_len:64,file_completion_abort:Some(false),mapped:false,
        diagnostic_budget:None,completion_scope:false,task_candidate:true,cancellation_controls:false,sealing:false,guard_measurement:false,
        discovery:Some((b"{\"key\":\"a\",\"inputs\":{\"x\":{\"tag\":\"int\",\"decimal\":\"1\"}}}\n{\"key\":\"b\",\"inputs\":{\"x\":{\"tag\":\"int\",\"decimal\":\"2\"}}}\n",None)),
        discovery_inputs:&["x"],
    });
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(false),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: false,
        guard_measurement: false,
        discovery: Some((b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"result:sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}}}\n{\"key\":\"b\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"two\"}}}\n", None)),
        discovery_inputs: &["label"],
    });
}

pub(super) struct DiscoveryControlCase<'a> {
    pub bytes: &'a [u8],
    pub expected: Option<&'a str>,
    pub sealing: bool,
}

#[test]
fn workflow_expansion_seal_is_durable_and_reserves_original_slots() {
    // This debug fixture tests corruption and rollback, not candidate timing.
    // Give individual reads and the retained writer (whose clock runs across
    // the entire fixture) finite headroom, without changing work or space limits.
    // Explicit snapshot expiry and inherited deadline checks still run below.
    let candidate = flow_model::profile::parse(TASK_CANDIDATE_PROFILE, true).unwrap();
    let mut profile = candidate.payload;
    profile["limits"]["reader_lifetime_ms"] = "8192".into();
    profile["limits"]["invocation_deadline_ms"] = "60000".into();
    profile["profile_id"] = identity::content_id("profile", &profile, candidate.limits)
        .unwrap()
        .into();
    let profile_bytes = serde_json::to_vec(&profile).unwrap();
    genuine_fixture_with_profile(
        FixtureSettings {
            pure: false,
            value_len: 64,
            file_completion_abort: Some(false),
            mapped: false,
            diagnostic_budget: None,
            completion_scope: false,
            task_candidate: true,
            cancellation_controls: false,
            sealing: true,
            guard_measurement: false,
            discovery: Some((b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n{\"key\":\"b\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"two\"}}}\n", None)),
            discovery_inputs: &["label"],
        },
        &profile_bytes,
    );
}

#[test]
fn exact_keyed_rows_survive_retained_workspace_reopen() {
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(false),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: true,
        guard_measurement: false,
        discovery: Some((EXACT_KEYED_ROWS, None)),
        discovery_inputs: &["label"],
    });
}

#[test]
fn observed_empty_family_publication_rolls_back_after_its_fact() {
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: Some(false),
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: true,
        cancellation_controls: false,
        sealing: true,
        guard_measurement: false,
        discovery: Some((b"", None)),
        discovery_inputs: &["label"],
    });
}

#[test]
fn ordinary_admission_guard_is_independent_of_unrelated_result_history() {
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 64,
        file_completion_abort: None,
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: false,
        cancellation_controls: false,
        sealing: false,
        guard_measurement: true,
        discovery: None,
        discovery_inputs: &[],
    });
}

pub(super) fn ordinary_guard_history_controls(
    store: &mut Store<'_>,
    owner: &OwnerStamp,
    spec: AdmissionSpec<'_>,
) {
    let before = super::cancellation_controls::image(&store.connection);
    let mut measurements = Vec::new();
    for count in [0usize, 1_000, 10_000, 34_000] {
        store
            .connection
            .execute_batch("SAVEPOINT guard_history;")
            .unwrap();
        {
            let mut insert = store
                .connection
                .prepare("INSERT INTO records VALUES(?1,'result',1,?2,?3,1)")
                .unwrap();
            for index in 0..count {
                let payload = object!({"diagnostic_unrelated_history":index.to_string()});
                let bytes = canonical(&payload, store.profile).unwrap();
                let id = identity::content_id("result", &payload, store.profile.limits).unwrap();
                insert
                    .execute(params![id, &bytes, identity::blob_digest(&bytes)])
                    .unwrap();
            }
        }
        // Diagnostic rows are not a supported-capacity/profile witness. Replay
        // the genuinely admitted ordinary task through its public native API.
        expansion_publication::arm_guard_probe();
        let replay = store
            .admit_construction_task(
                owner,
                AdmissionSpec {
                    command: spec.command,
                    selection: Selection {
                        interpreter_identity: spec.selection.interpreter_identity,
                        interpreter_digest: spec.selection.interpreter_digest,
                        abi: spec.selection.abi,
                        profile_id: spec.selection.profile_id,
                    },
                    binding: spec.binding,
                    launch_intent_id: spec.launch_intent_id,
                    spawn_request: spec.spawn_request,
                },
            )
            .unwrap();
        assert_eq!(replay.receipt()["command_id"], spec.command["command_id"]);
        measurements.push((
            count,
            expansion_publication::guard_work().expect("real admission reached guard"),
        ));
        store
            .connection
            .execute_batch("ROLLBACK TO guard_history; RELEASE guard_history;")
            .unwrap();
        assert_eq!(
            super::cancellation_controls::image(&store.connection),
            before
        );
    }
    eprintln!(
        "ordinary_admission_guard_native_work={measurements:?}; diagnostic history, not capacity qualification"
    );
    let base = measurements[0].1;
    assert!(base > 0);
    assert!(measurements.iter().all(|(_, work)| *work <= base + 32));
}

pub(super) fn check<'a>(
    store: &mut Store<'a>,
    completion: &Value,
    blob_path: &std::path::Path,
    case: DiscoveryControlCase<'_>,
    graph_profiles: &'a [OperationalProfile; 7],
    inputs: &[String],
) {
    if membership_witness_requested() {
        membership_witness(store, completion, inputs);
        return;
    }
    let DiscoveryControlCase {
        bytes,
        expected,
        sealing,
    } = case;
    if bytes == EXACT_KEYED_ROWS {
        exact_keyed_rows_reopen(store, completion, blob_path, inputs);
        return;
    }
    if super::collection_controls::requested() {
        super::collection_controls::check(store, completion, inputs);
        return;
    }
    if sealing && bytes.is_empty() {
        empty_family_controls(store, completion, inputs);
        return;
    }
    let command = completion["command"]["command_id"].as_str().unwrap();
    let before = state(&store.connection).unwrap();
    let prepared = store.prepare_keyed_discovery(command, "result", inputs);
    match expected {
        Some(code) => assert_eq!(prepared.err().map(|e| e.0), Some(code)),
        None => {
            let prepared = prepared.unwrap();
            assert_eq!(
                prepared.summary().rows,
                if bytes.is_empty() { 0 } else { 2 }
            );
            assert_eq!(prepared.producer()["command_id"], command);
            assert_eq!(prepared.producer()["output_name"], "result");
            assert_eq!(
                prepared.producer()["result_id"],
                completion["outputs"]["result"]["result"]["record_id"]
            );
            assert_eq!(
                prepared.producer()["blob_digest"],
                identity::blob_digest(bytes)
            );
            assert_eq!(
                prepared.producer()["completion_sequence"],
                completion["committed_sequence"]
            );
            assert_eq!(prepared.input_names(), inputs);
            let replay = store
                .prepare_keyed_discovery(command, "result", inputs)
                .unwrap();
            assert_eq!(prepared.summary().rows_digest, replay.summary().rows_digest);
            assert_eq!(prepared.producer(), replay.producer());
        }
    }
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(
        store
            .prepare_keyed_discovery(command, "missing", inputs)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_OUTPUT_MISSING")
    );
    assert_eq!(
        store
            .prepare_keyed_discovery(&event("command", 240), "result", inputs)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_PRODUCER_INCOMPLETE")
    );

    // The scratch validator must consume the inherited native operation rather
    // than restarting a fresh work allowance after completion authentication.
    let op =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let _ = task_completions::read(&store.connection, store.profile, command)
        .unwrap()
        .unwrap();
    let left = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, left.saturating_sub(1)).unwrap();
    let refused = store.prepare_keyed_discovery(command, "result", inputs);
    assert_eq!(refused.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
    assert_eq!(
        op.finish(&store.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );

    if expected.is_none() && !bytes.is_empty() {
        // Reached scratch/model gate: authenticate the producer and begin the
        // real scratch transaction before consuming the inherited remainder.
        let op = read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
            .unwrap();
        let remaining = read_operation::scratch_remaining_probe(&store.connection);
        let meter = read_operation::scratch_meter(&store.connection).unwrap();
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal = reached.clone();
        crate::expansion_spool::arm_row_hook(move || {
            let left = remaining();
            assert!(left > 1);
            meter(left - 1).unwrap();
            signal.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        assert_eq!(
            store
                .prepare_keyed_discovery(command, "result", inputs)
                .err()
                .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
        assert!(reached.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(
            op.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        store
            .prepare_keyed_discovery(command, "result", inputs)
            .unwrap();
    }

    // Same-length well-formed replacement reaches the immutable byte-identity
    // join rather than merely failing JSON syntax. Only this test-owned blob is
    // changed, and its original bytes are restored before fixture teardown.
    if expected.is_none() && !bytes.is_empty() {
        let substituted = std::str::from_utf8(bytes)
            .unwrap()
            .replace("\"key\":\"a\"", "\"key\":\"z\"");
        assert_ne!(substituted.as_bytes(), bytes);
        assert_eq!(substituted.len(), bytes.len());
        fs::write(blob_path, substituted).unwrap();
        assert_eq!(
            store
                .prepare_keyed_discovery(command, "result", inputs)
                .err()
                .map(|e| e.0),
            Some("CORRUPT_ARTIFACT")
        );
        fs::write(blob_path, bytes).unwrap();
        store
            .prepare_keyed_discovery(command, "result", inputs)
            .unwrap();
    }
    assert_eq!(state(&store.connection).unwrap(), before);
    if expected.is_none() {
        publication_controls(
            store,
            command,
            completion["command"]["arguments"]["construction_id"]
                .as_str()
                .unwrap(),
            inputs,
            graph_profiles,
            sealing,
        );
    }
}

fn exact_keyed_rows_reopen(
    store: &mut Store<'_>,
    completion: &Value,
    blob_path: &std::path::Path,
    inputs: &[String],
) {
    use super::cancellation_controls::image;
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let owner = store.stamp();
    let discovery = event("command", 241);
    let prepare_discovery =
        |store: &Store<'_>| store.prepare_keyed_discovery(producer, "result", inputs);
    let published = store
        .publish_keyed_discovery(&owner, &discovery, prepare_discovery(store).unwrap())
        .unwrap();
    let requests = ["down", "unused"].map(|path| KeyedExpansionRequest {
        template_path: path,
        discovery_intent: &discovery,
    });
    let seal_intent = event("command", 250);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let sealed = store
        .seal_workflow_keyed_expansions(&owner, &seal_intent, prepared)
        .unwrap();
    enable_family_fixture(store, false);
    let allocate = |store: &mut Store<'_>, path, ordinal, command| {
        store.allocate_workflow_expansion_child(
            &owner,
            ExpansionChildRequest {
                workflow_id: workflow,
                seal_intent: &seal_intent,
                template_path: path,
                ordinal,
                command_id: &event("command", command),
            },
        )
    };
    let mut children = Vec::new();
    let mut paths = std::collections::BTreeSet::new();
    for (index, request) in requests.iter().enumerate() {
        for (ordinal, (key, label)) in [("a", "one"), ("b", "two")].into_iter().enumerate() {
            let command = 270 + index * 2 + ordinal;
            let child = allocate(store, request.template_path, ordinal as u64, command).unwrap();
            assert_eq!(child["child"]["row"]["key"], key);
            assert_eq!(
                child["child"]["task"]["bindings"]["label"]["value"],
                object!({"tag":"text","value":label})
            );
            assert!(paths.insert(child["child"]["task"]["path"].as_str().unwrap().to_owned()));
            children.push((request.template_path, ordinal as u64, command, child));
        }
    }
    let workspace = store
        .root
        .sqlite_path()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    let retained = image(&store.connection);
    // Separate native reader: the retained seal reauthenticates the original
    // discovery, Definition, and complete ordered candidates after reopen.
    let profile = store.profile;
    let inspect = || {
        Snapshot::open(&workspace, profile)
            .unwrap()
            .workflow_expansion_seal(&seal_intent)
    };
    assert_eq!(inspect().unwrap().unwrap(), sealed);

    // Neither source-order changes nor a changed payload for the same key
    // can replace the accepted bytes, even when lengths and membership match.
    let original = std::str::from_utf8(EXACT_KEYED_ROWS).unwrap();
    let mut lines: Vec<_> = original.split_inclusive('\n').collect();
    lines.reverse();
    for alternate in [lines.concat(), original.replace("\"one\"", "\"new\"")] {
        assert_ne!(alternate.as_bytes(), EXACT_KEYED_ROWS);
        assert_eq!(alternate.len(), EXACT_KEYED_ROWS.len());
        fs::write(blob_path, alternate).unwrap();
        assert_eq!(inspect().unwrap_err(), Error("CORRUPT_ARTIFACT"));
        assert_eq!(
            prepare_discovery(store).err(),
            Some(Error("CORRUPT_ARTIFACT"))
        );
        assert_eq!(
            allocate(store, "down", 0, 274),
            Err(Error("CORRUPT_ARTIFACT"))
        );
        assert_eq!(image(&store.connection), retained);
    }
    fs::write(blob_path, EXACT_KEYED_ROWS).unwrap();

    assert_eq!(inspect().unwrap().unwrap(), sealed);
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, &discovery, prepare_discovery(store).unwrap())
            .unwrap(),
        published
    );
    for (path, ordinal, command, child) in children {
        assert_eq!(allocate(store, path, ordinal, command).unwrap(), child);
    }
    assert_eq!(
        allocate(store, "down", 0, 274),
        Err(Error("EXPANSION_CHILD_ALREADY_ALLOCATED"))
    );
    assert_eq!(image(&store.connection), retained);
}

fn membership_witness(store: &mut Store<'_>, completion: &Value, inputs: &[String]) {
    use super::cancellation_controls::image;
    let owner = store.stamp.clone();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let discovery = event("command", 241);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    store
        .publish_keyed_discovery(&owner, &discovery, prepared)
        .unwrap();
    let requests = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: &discovery,
        },
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: &discovery,
        },
    ];
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let seal = event("command", 250);
    store
        .seal_workflow_keyed_expansions(&owner, &seal, prepared)
        .unwrap();
    enable_family_fixture(store, true);
    let allocate = |store: &mut Store<'_>, command: &str, ordinal| {
        store
            .allocate_workflow_expansion_child(
                &owner,
                ExpansionChildRequest {
                    workflow_id: workflow,
                    seal_intent: &seal,
                    template_path: "down",
                    ordinal,
                    command_id: command,
                },
            )
            .unwrap()
    };
    let first = allocate(store, &event("command", 270), 0);
    let second = allocate(store, &event("command", 271), 1);
    let before = image(&store.connection);
    store
        .connection
        .execute_batch("SAVEPOINT later_pending_member;")
        .unwrap();
    let mut forged = second.clone();
    forged["child"]["row"]["inputs"]["label"] = object!({"tag":"text","value":"forged-later"});
    forged["child"]["task"]["bindings"]["label"]["value"] =
        object!({"tag":"text","value":"forged-later"});
    let allocation = second["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    for (sequence, projection) in [
        (allocation, "workflow-expansion-child"),
        (allocation + 1, "workflow-expansion-child-slot"),
    ] {
        forged["committed_sequence"] = sequence.to_string().into();
        let bytes = canonical(&forged, store.profile).unwrap();
        let digest = identity::blob_digest(&bytes);
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![&bytes, &digest, sequence],
            )
            .unwrap();
        store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND valid_from=?4", params![&bytes, &digest, projection, sequence]).unwrap();
    }
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let stored = expansion_children::read_child(
        &store.connection,
        store.profile,
        second["child"]["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        stored["child"]["row"]["inputs"]["label"]["value"],
        "forged-later"
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let corrupt = image(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    assert_eq!(
        store.workflow_expansion_step(workflow, "down").err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert!(
        !expansion_children::verified_candidate_cached(
            &store.connection,
            store.profile,
            first["child"]["command_id"].as_str().unwrap()
        )
        .unwrap()
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO later_pending_member; RELEASE later_pending_member;")
        .unwrap();
    assert_eq!(image(&store.connection), before);
}

fn publication_controls<'a>(
    store: &mut Store<'a>,
    producer: &str,
    construction: &str,
    inputs: &[String],
    graph_profiles: &'a [OperationalProfile; 7],
    sealing: bool,
) {
    let owner = store.stamp.clone();
    let intent = event("command", 241);
    legacy_publication_refusal(store, producer, &intent, inputs);
    let before = state(&store.connection).unwrap();
    let records: i64 = store
        .connection
        .query_row("SELECT count(*) FROM records", [], |r| r.get(0))
        .unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let signal = reached.clone();
    store
        .connection
        .update_hook(Some(
            move |action: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
                if action == rusqlite::hooks::Action::SQLITE_INSERT {
                    signal.fetch_or(
                        match table {
                            "records" => 1,
                            "facts" => 2,
                            _ => 0,
                        },
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
            },
        ))
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER fail_discovery_receipt BEFORE INSERT ON intents WHEN NEW.operation='publish_keyed_discovery' BEGIN SELECT RAISE(ABORT,'after discovery record/fact writes'); END;").unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, &intent, prepared)
            .err()
            .map(|e| e.0),
        Some("STORAGE_IO")
    );
    assert_eq!(
        reached.load(std::sync::atomic::Ordering::Relaxed),
        3,
        "actual record and fact writes preceded the abort"
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    let after: i64 = store
        .connection
        .query_row("SELECT count(*) FROM records", [], |r| r.get(0))
        .unwrap();
    assert_eq!(records, after);
    assert!(store.keyed_discovery(&intent).unwrap().is_none());
    store
        .connection
        .execute_batch("DROP TRIGGER fail_discovery_receipt;")
        .unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let published = store
        .publish_keyed_discovery(&owner, &intent, prepared)
        .unwrap();
    assert_family_workspace_cut(store, &published["receipt"]);
    let historical = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    let earlier = historical.summary().unwrap();
    assert_eq!(published["record"]["record_type"], "discovery");
    assert_eq!(
        published["record"]["payload"]["producer"]["command_id"],
        producer
    );
    assert_eq!(
        published["record"]["payload"]["input_names"],
        object!(inputs)
    );
    let committed = state(&store.connection).unwrap();
    assert_eq!(store.keyed_discovery(&intent).unwrap().unwrap(), published);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, &intent, prepared)
            .unwrap(),
        published
    );
    assert_eq!(state(&store.connection).unwrap(), committed);
    let other_intent = event("command", 242);
    store.connection.execute_batch("CREATE TEMP TRIGGER discovery_workspace_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='metadata' AND NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='KEYED_DISCOVERY_PUBLISHED' AND sequence=NEW.valid_from) AND (SELECT last_sequence FROM workspace_header)=NEW.valid_from BEGIN SELECT RAISE(ABORT,'discovery fact and header reached'); END;").unwrap();
    let before_late_fault = super::cancellation_controls::image(&store.connection);
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    let failed = store.publish_keyed_discovery(&owner, &other_intent, prepared);
    let used = available - read_operation::remaining_work(&store.connection);
    assert_eq!(
        operation.finish(&store.connection, failed),
        Err(Error("STORAGE_IO"))
    );
    assert_eq!(
        super::cancellation_controls::image(&store.connection),
        before_late_fault
    );
    store
        .connection
        .execute_batch("DROP TRIGGER discovery_workspace_abort;")
        .unwrap();
    for allowance in [0, used - 1] {
        let prepared = store
            .prepare_keyed_discovery(producer, "result", inputs)
            .unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        let available = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, available - allowance).unwrap();
        let refused = store.publish_keyed_discovery(&owner, &other_intent, prepared);
        assert_eq!(
            operation.finish(&store.connection, refused),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            super::cancellation_controls::image(&store.connection),
            before_late_fault
        );
    }
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    read_operation::latch_artifact_deadline_for_test(&store.connection);
    let refused = store.publish_keyed_discovery(&owner, &other_intent, prepared);
    assert_eq!(
        operation.finish(&store.connection, refused),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        super::cancellation_controls::image(&store.connection),
        before_late_fault
    );
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, available - used).unwrap();
    let repeated_content = store
        .publish_keyed_discovery(&owner, &other_intent, prepared)
        .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_family_workspace_cut(store, &repeated_content["receipt"]);
    assert_eq!(historical.summary().unwrap(), earlier);
    let mut reopened = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    reopened.cut = historical.cut;
    assert_eq!(reopened.summary().unwrap(), earlier);
    drop(reopened);
    drop(historical);
    assert_eq!(repeated_content["record"], published["record"]);
    let actual_records: i64 = store
        .connection
        .query_row("SELECT count(*) FROM records", [], |r| r.get(0))
        .unwrap();
    assert_eq!(actual_records, records + 1);
    assert_eq!(
        store.keyed_discovery(&other_intent).unwrap().unwrap(),
        repeated_content
    );
    let committed = state(&store.connection).unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, producer, prepared)
            .err()
            .map(|e| e.0),
        Some("INTENT_COLLISION")
    );
    let record = &published["record"];
    let id = record["record_id"].as_str().unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT corrupt_discovery;")
        .unwrap();
    store
        .connection
        .execute("DELETE FROM records WHERE record_id=?1", [id])
        .unwrap();
    assert!(store.keyed_discovery(&intent).is_err());
    store
        .connection
        .execute_batch("ROLLBACK TO corrupt_discovery; RELEASE corrupt_discovery;")
        .unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT corrupt_discovery;")
        .unwrap();
    store
        .connection
        .execute("DELETE FROM intents WHERE intent_id=?1", [&intent])
        .unwrap();
    assert_eq!(
        store.keyed_discovery(&intent).err().map(|e| e.0),
        Some("CORRUPT_STORE")
    );
    let damaged = state(&store.connection).unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, &intent, prepared)
            .err()
            .map(|e| e.0),
        Some("CORRUPT_STORE")
    );
    assert_eq!(state(&store.connection).unwrap(), damaged);
    store
        .connection
        .execute_batch("ROLLBACK TO corrupt_discovery; RELEASE corrupt_discovery;")
        .unwrap();
    assert_eq!(store.keyed_discovery(&intent).unwrap().unwrap(), published);
    for damage in 0..5 {
        let prepared = store
            .prepare_keyed_discovery(producer, "result", inputs)
            .unwrap();
        store
            .connection
            .execute_batch("SAVEPOINT discovery_provenance;")
            .unwrap();
        match damage {
            0 => {
                store
                    .connection
                    .execute(
                        "UPDATE records SET created_sequence=1 WHERE record_id=?1",
                        [id],
                    )
                    .unwrap();
            }
            1 => {
                let mut body = published["receipt"].clone();
                let next = state(&store.connection).unwrap()["last_sequence"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
                    + 1;
                body["committed_sequence"] = next.to_string().into();
                fact(
                    &store.connection,
                    next,
                    &owner,
                    &intent,
                    "KEYED_DISCOVERY_PUBLISHED",
                    &body,
                    store.profile,
                )
                .unwrap();
                store
                    .connection
                    .execute(
                        "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
                        [next],
                    )
                    .unwrap();
            }
            2 => {
                store
                    .connection
                    .execute(
                        "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                        params![id, "x".repeat(65536)],
                    )
                    .unwrap();
            }
            3 => {
                store
                    .connection
                    .execute(
                        "UPDATE facts SET entity_id=?2 WHERE sequence=?1",
                        params![
                            published["receipt"]["committed_sequence"].as_str().unwrap(),
                            "x".repeat(65536)
                        ],
                    )
                    .unwrap();
            }
            _ => {
                store
                    .connection
                    .execute(
                        "UPDATE intents SET operation=?2 WHERE intent_id=?1",
                        params![&intent, "x".repeat(65536)],
                    )
                    .unwrap();
            }
        }
        let damaged = state(&store.connection).unwrap();
        assert!(
            store.keyed_discovery(&other_intent).is_err(),
            "shared-content reader damage={damage}"
        );
        let new_intent = event("command", 243);
        assert!(
            store
                .publish_keyed_discovery(&owner, &new_intent, prepared)
                .is_err(),
            "writer must not bless existing damaged birth damage={damage}"
        );
        assert_eq!(state(&store.connection).unwrap(), damaged);
        let found: bool = store
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1)",
                [&new_intent],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!found);
        store
            .connection
            .execute_batch("ROLLBACK TO discovery_provenance; RELEASE discovery_provenance;")
            .unwrap();
    }
    assert_eq!(state(&store.connection).unwrap(), committed);
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    let before_join = state(&store.connection).unwrap();
    let joined = store
        .prepare_keyed_expansion(construction, "up", &intent)
        .unwrap();
    assert_eq!(joined.template_contract()["task_path"], "up");
    assert_eq!(
        joined.template_contract()["effect_declaration"]["kind"],
        "OPAQUE"
    );
    assert_eq!(joined.construction()["intent_id"], construction);
    assert_eq!(
        joined.binding_contract()["discovery_id"],
        published["record"]["record_id"]
    );
    assert_eq!(
        joined.binding_contract()["rows_blob"],
        published["record"]["payload"]["producer"]["blob_digest"]
    );
    assert_eq!(joined.discovery(), &published);
    let envelope = joined.task_graph_envelope();
    assert_eq!(envelope.tasks, 3 + joined.candidate_count() as u64);
    assert_eq!(envelope.edges, 2 + 2 * joined.candidate_count() as u64);
    let graph = joined.graph_envelope();
    let asset_fixture = inputs == ["label"];
    assert_eq!(graph.nodes, envelope.tasks + u64::from(asset_fixture));
    assert_eq!(
        graph.edges,
        envelope.edges
            + if asset_fixture {
                2 + joined.candidate_count() as u64
            } else {
                0
            }
    );
    if joined.candidate_count() == 2 {
        let normal = store.profile;
        for (index, diagnostic) in graph_profiles.iter().take(3).enumerate() {
            store.profile = diagnostic;
            let result = store.prepare_keyed_expansion(construction, "up", &intent);
            if index == 0 {
                assert_eq!(result.unwrap().graph_envelope(), graph);
            } else {
                assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
                assert!(expansion_template::graph_preflight_reached());
                assert_eq!(expansion_template::validated_candidate_count(), 0);
            }
            assert_eq!(state(&store.connection).unwrap(), before_join);
        }
        store.profile = normal;
        assert_eq!(
            store
                .prepare_keyed_expansion(construction, "up", &intent)
                .unwrap()
                .task_graph_envelope(),
            envelope
        );
    }
    assert_eq!(
        joined.candidate_count(),
        published["record"]["payload"]["cardinality"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap()
    );
    let mut framed = b"rustflow-keyed-task-candidates-v1\0".to_vec();
    framed.extend_from_slice(&(joined.candidate_count() as u64).to_be_bytes());
    let constructed = constructions::read(&store.connection, store.profile, construction)
        .unwrap()
        .unwrap();
    let template = flow_model::expansion_template::KeyedTemplate::new(
        &constructed["definition"],
        "up",
        inputs,
        store.profile,
    )
    .unwrap();
    let digest = published["record"]["payload"]["producer"]["blob_digest"]
        .as_str()
        .unwrap();
    let bytes = fs::read(
        store
            .root
            .path(&format!("blob-{}", digest.strip_prefix("sha256:").unwrap())),
    )
    .unwrap();
    for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        let row = json::parse(line, store.profile.limits).unwrap();
        let candidate = template
            .candidate(&row, store.profile, &mut |_| Ok(()))
            .unwrap();
        for part in [candidate.canonical_key(), candidate.canonical_bytes()] {
            framed.extend_from_slice(&(part.len() as u64).to_be_bytes());
            framed.extend_from_slice(part);
        }
    }
    assert_eq!(joined.candidates_digest(), identity::blob_digest(&framed));
    assert_eq!(joined.template_contract()["input_names"], object!(inputs));
    if inputs.iter().any(|name| name == "x") {
        // `down.x` is an existing output binding, not a literal placeholder.
        // The same authenticated nonempty discovery must not overwrite it.
        assert_eq!(
            store
                .prepare_keyed_expansion(construction, "down", &intent)
                .err()
                .map(|e| e.0),
            Some("EXPANSION_LITERAL_INPUT_REQUIRED")
        );
    }
    let replay = store
        .prepare_keyed_expansion(construction, "up", &intent)
        .unwrap();
    assert_eq!(joined.binding_contract_id(), replay.binding_contract_id());
    assert_eq!(joined.candidates_digest(), replay.candidates_digest());
    if joined.candidate_count() == 2 {
        let mut callbacks = 0;
        assert_eq!(
            store
                .prepare_keyed_expansion_validated(construction, "up", &intent, &mut |_, _| {
                    callbacks += 1;
                    Err(Error("CANDIDATE_CALLBACK_REFUSED"))
                })
                .err(),
            Some(Error("CANDIDATE_CALLBACK_REFUSED"))
        );
        assert_eq!(callbacks, 1);
        let blob_path = store
            .root
            .path(&format!("blob-{}", digest.strip_prefix("sha256:").unwrap()));
        callbacks = 0;
        // Change the physical producer after complete discovery, while the
        // candidate pass is reading only its private authenticated spool.
        let result =
            store.prepare_keyed_expansion_validated(construction, "up", &intent, &mut |_, _| {
                callbacks += 1;
                if callbacks == 1 {
                    let mut changed = bytes.clone();
                    changed[0] ^= 1;
                    fs::write(&blob_path, changed).unwrap();
                }
                Ok(())
            });
        assert_eq!(result.err(), Some(Error("ARTIFACT_CHANGED_DURING_VERIFY")));
        assert_eq!(callbacks, 2);
        fs::write(&blob_path, &bytes).unwrap();
        assert_eq!(
            store
                .prepare_keyed_expansion(construction, "up", &intent)
                .unwrap()
                .candidates_digest(),
            joined.candidates_digest()
        );
        assert_eq!(state(&store.connection).unwrap(), before_join);
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        let remaining = read_operation::scratch_remaining_probe(&store.connection);
        let meter = read_operation::scratch_meter(&store.connection).unwrap();
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal = reached.clone();
        expansion_template::arm_after_first(move || {
            let left = remaining();
            assert!(left > 1);
            meter(left - 1).unwrap();
            signal.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        assert_eq!(
            store
                .prepare_keyed_expansion(construction, "up", &intent)
                .err()
                .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
        assert!(reached.load(std::sync::atomic::Ordering::Relaxed));
        assert_eq!(expansion_template::validated_candidate_count(), 1);
        assert_eq!(
            operation.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            store
                .prepare_keyed_expansion(construction, "up", &intent)
                .unwrap()
                .candidates_digest(),
            joined.candidates_digest()
        );
    }
    assert_eq!(
        store
            .prepare_keyed_expansion(construction, "absent", &intent)
            .err()
            .map(|e| e.0),
        Some("TASK_NOT_FOUND")
    );
    assert_eq!(
        store
            .prepare_keyed_expansion(construction, "up", &event("command", 244))
            .err()
            .map(|e| e.0),
        Some("DISCOVERY_NOT_FOUND")
    );
    assert_eq!(
        store
            .prepare_keyed_expansion(&event("command", 244), "up", &intent)
            .err()
            .map(|e| e.0),
        Some("CONSTRUCTION_NOT_FOUND")
    );
    assert_eq!(state(&store.connection).unwrap(), before_join);
    let receipt = task_completions::read(&store.connection, store.profile, producer)
        .unwrap()
        .unwrap();
    let workflow = receipt["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    if inputs.is_empty() || inputs == ["label"] {
        composed_controls(
            store,
            construction,
            &intent,
            graph_profiles,
            &before_join,
            inputs == ["label"],
        );
    }
    if inputs.is_empty() || (inputs.len() == 1 && inputs[0] == "label") {
        let scoped = store
            .prepare_workflow_keyed_expansion(workflow, "down", &intent)
            .unwrap();
        assert_eq!(scoped.workflow_scope()["workflow_id"], workflow);
        assert_eq!(
            scoped.expansion().candidate_count(),
            joined.candidate_count()
        );
        for name in ["x", "y"] {
            assert_eq!(
                scoped.input_provenance()[name]["producer_command_id"],
                producer
            );
            assert_eq!(
                scoped.input_provenance()[name]["producer_output_name"],
                "result"
            );
            assert_eq!(
                scoped.file_inputs()[name]["result_id"],
                scoped.input_provenance()[name]["result_id"]
            );
        }
        assert_eq!(
            scoped.pending_runtime_bindings()["run_marker"],
            object!({"kind":"context","field":"run_id"})
        );
        assert_eq!(
            scoped.pending_runtime_bindings()["private_ref"],
            object!({"kind":"secret","reference_id":"fixture-private","capability_scope":"task"})
        );
        assert!(
            scoped.fixed_bindings()["entries"]
                .get("private_ref")
                .is_none()
        );
        assert!(
            scoped.fixed_bindings()["entries"]
                .get("run_marker")
                .is_none()
        );
        if inputs.iter().any(|name| name == "label") {
            assert!(scoped.fixed_bindings()["entries"].get("label").is_none());
            assert!(
                scoped.file_inputs().get("label").is_none(),
                "result-looking literal text grants no file input"
            );
            assert!(scoped.input_provenance().get("label").is_none());
        } else {
            assert_eq!(
                scoped.fixed_bindings()["entries"]["label"],
                object!({"tag":"text","value":"fixed"})
            );
        }
        assert_eq!(
            scoped.fixed_bindings()["entries"]["seed"],
            object!({"tag":"int","decimal":"3"})
        );
        let mut expected = b"rustflow-keyed-known-inputs-v1\0".to_vec();
        for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
            let row = json::parse(line, store.profile.limits).unwrap();
            let mut values = scoped.fixed_bindings().clone();
            for (name, value) in row["inputs"].as_object().unwrap() {
                values["entries"][name] = value.clone();
            }
            let values = flow_model::value::canonical_bytes(&values, store.profile.limits).unwrap();
            let key = row["key"].as_str().unwrap().as_bytes();
            assert!(
                key.is_ascii(),
                "this framing oracle uses independent ASCII fixture keys"
            );
            for part in [key, values.as_slice()] {
                expected.extend_from_slice(&(part.len() as u64).to_be_bytes());
                expected.extend_from_slice(part);
            }
        }
        expected.extend_from_slice(&(scoped.expansion().candidate_count() as u64).to_be_bytes());
        assert_eq!(
            scoped.known_inputs_digest(),
            identity::blob_digest(&expected)
        );
        assert!(
            scoped.read_cut()
                >= published["receipt"]["committed_sequence"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
        );
        let repeated = store
            .prepare_workflow_keyed_expansion(workflow, "down", &intent)
            .unwrap();
        assert_eq!(scoped.known_inputs_digest(), repeated.known_inputs_digest());
        assert_eq!(scoped.template_command(), repeated.template_command());
        assert_eq!(scoped.expansion().task_graph_envelope(), envelope);
        if scoped.expansion().candidate_count() == 2 {
            let normal = store.profile;
            for (index, diagnostic) in graph_profiles.iter().take(3).enumerate() {
                store.profile = diagnostic;
                let result = store.prepare_workflow_keyed_expansion(workflow, "down", &intent);
                if index == 0 {
                    assert_eq!(result.unwrap().expansion().graph_envelope(), graph);
                } else {
                    assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
                    assert!(expansion_template::graph_preflight_reached());
                    assert_eq!(expansion_template::validated_candidate_count(), 0);
                }
                assert_eq!(state(&store.connection).unwrap(), before_join);
            }
            store.profile = normal;
            assert_eq!(
                store
                    .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                    .unwrap()
                    .known_inputs_digest(),
                scoped.known_inputs_digest()
            );
        }
        if inputs.iter().any(|name| name == "label") {
            let row = json::parse(
                bytes.split(|b| *b == b'\n').next().unwrap(),
                store.profile.limits,
            )
            .unwrap();
            let mut combined = scoped.fixed_bindings().clone();
            combined["entries"]["label"] = row["inputs"]["label"].clone();
            let encoded =
                flow_model::value::canonical_bytes(&combined, store.profile.limits).unwrap();
            let short = flow_model::Limits {
                bytes: encoded.len() - 1,
                ..store.profile.limits
            };
            // Both pieces fit separately; only the genuine workflow-bound join
            // exceeds this post-proof diagnostic ceiling.
            flow_model::value::canonical_bytes(scoped.fixed_bindings(), short).unwrap();
            flow_model::value::canonical_bytes(&row["inputs"]["label"], short).unwrap();
            expansion_inputs::arm_known_limits(short);
            assert_eq!(
                store
                    .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                    .err()
                    .map(|e| e.0),
                Some("RESOURCE_LIMIT")
            );
            assert_eq!(expansion_inputs::known_rows(), 1);
            assert_eq!(state(&store.connection).unwrap(), before_join);
            assert_eq!(
                store
                    .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                    .unwrap()
                    .known_inputs_digest(),
                scoped.known_inputs_digest()
            );
        }
        if scoped.expansion().candidate_count() == 2 {
            let operation =
                read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                    .unwrap();
            let remaining = read_operation::scratch_remaining_probe(&store.connection);
            let meter = read_operation::scratch_meter(&store.connection).unwrap();
            let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let signal = reached.clone();
            expansion_template::arm_after_first(move || {
                let left = remaining();
                assert!(left > 1);
                meter(left - 1).unwrap();
                signal.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            assert_eq!(
                store
                    .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                    .err()
                    .map(|e| e.0),
                Some("RESOURCE_LIMIT")
            );
            assert!(reached.load(std::sync::atomic::Ordering::Relaxed));
            assert_eq!(expansion_template::validated_candidate_count(), 1);
            assert_eq!(
                operation.finish(&store.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_join);
            assert_eq!(
                store
                    .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                    .unwrap()
                    .known_inputs_digest(),
                scoped.known_inputs_digest()
            );
        }
    } else {
        assert_eq!(
            store
                .prepare_workflow_keyed_expansion(workflow, "down", &intent)
                .err()
                .map(|e| e.0),
            Some("EXPANSION_LITERAL_INPUT_REQUIRED")
        );
    }
    assert_eq!(
        store
            .prepare_workflow_keyed_expansion(workflow, "up", &intent)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_TEMPLATE_ALREADY_ADMITTED")
    );
    if inputs == ["label"] {
        workflow_composed_controls(store, workflow, &intent, graph_profiles, &before_join);
    } else {
        assert_eq!(
            store
                .prepare_workflow_keyed_expansion(workflow, "unused", &intent)
                .err()
                .map(|e| e.0),
            Some("WORKFLOW_SCOPE_MISMATCH")
        );
    }
    assert_eq!(state(&store.connection).unwrap(), before_join);
    // Genuine second invocation: the old discovery remains valid/readable, but
    if sealing {
        seal_controls(store, workflow, &intent);
        return;
    }
    // cannot silently become this new invocation's discovery authority.
    let mut next = store.workflow_progress_view(workflow).unwrap().initial()["command"].clone();
    store
        .cancel_unstarted_workflow_task(&owner, workflow, "down")
        .unwrap();
    if inputs == ["label"] {
        let canceled = state(&store.connection).unwrap();
        let requests = [
            KeyedExpansionRequest {
                template_path: "unused",
                discovery_intent: &intent,
            },
            KeyedExpansionRequest {
                template_path: "down",
                discovery_intent: &intent,
            },
        ];
        assert_eq!(
            store
                .prepare_workflow_keyed_expansions(workflow, &requests)
                .err()
                .map(|e| e.0),
            Some("WORKFLOW_TASK_CANCELED")
        );
        assert_eq!(expansion_inputs::workflow_batch_progress(), (false, 1));
        assert_eq!(state(&store.connection).unwrap(), canceled);
        store
            .cancel_unstarted_workflow_task(&owner, workflow, "unused")
            .unwrap();
    }
    let terminal = store.finish_workflow(workflow).unwrap();
    assert_eq!(terminal["execution"], "FAILED");
    assert_eq!(terminal["required_outputs"], "MISSING");
    let source: String = store
        .connection
        .query_row(
            "SELECT source_command_id FROM source_construction_links WHERE construction_id=?1",
            [construction],
            |r| r.get(0),
        )
        .unwrap();
    store.finish_source_command(&source).unwrap();
    let next_id = event("command", 245);
    next["command_id"] = next_id.clone().into();
    // Existing explicit reuse-eligible grammar pins a request-specific owner
    // policy. The ordinary same-owner/baseline V1 policy-collision refusal is
    // retained in native-v4, not fixed or reclassified by this control.
    next["arguments"]["reuse_eligible"] = true.into();
    let mut next_commands = object!({"up":event("command",246),"down":event("command",247)});
    if inputs == ["label"] {
        next_commands["unused"] = event("command", 248).into();
    }
    let began = store
        .begin_workflow(&next, &event("run", 245), &next_commands)
        .unwrap();
    assert_eq!(began["reuse"]["action"], "EXECUTE");
    let before = state(&store.connection).unwrap();
    assert_eq!(
        store
            .prepare_workflow_keyed_expansion(&next_id, "up", &intent)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_DISCOVERY_SCOPE_MISMATCH")
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(store.keyed_discovery(&intent).unwrap().unwrap(), published);
}

fn seal_controls(store: &mut Store<'_>, workflow: &str, discovery: &str) {
    use super::cancellation_controls::image;
    let requests = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: discovery,
        },
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: discovery,
        },
    ];
    let owner = store.stamp.clone();
    let intent = event("command", 250);
    let before = image(&store.connection);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let mut stale = owner.clone();
    stale.generation += 1;
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&stale, &intent, prepared)
            .err()
            .map(|e| e.0),
        Some("STALE_OWNER")
    );
    assert_eq!(image(&store.connection), before);
    legacy_seal_refusal(store, workflow, discovery, &intent);
    assert_eq!(image(&store.connection), before);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    expansion_publication::arm_probe();
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, &intent, prepared)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_SEAL_PREPARATION_PROBE")
    );
    let bytes = expansion_publication::observed_batch();
    assert!(bytes > 1);
    assert_eq!(image(&store.connection), before);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    expansion_publication::batch_cap(bytes - 1);
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, &intent, prepared)
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert_eq!(image(&store.connection), before);
    let writes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = writes.clone();
    store
        .connection
        .update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                if action == rusqlite::hooks::Action::SQLITE_INSERT {
                    observed.lock().unwrap().push(table.to_owned());
                }
            },
        ))
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER seal_abort BEFORE INSERT ON intents WHEN NEW.operation='reserve_workflow_expansion_template' BEGIN SELECT RAISE(ABORT,'after primary seal and slot fact'); END;").unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert!(
        store
            .seal_workflow_keyed_expansions(&owner, &intent, prepared)
            .is_err()
    );
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .any(|table| table == "records")
    );
    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .filter(|table| table.as_str() == "facts")
            .count()
            >= 2
    );
    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .any(|table| table == "intents")
    );
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER seal_abort;")
        .unwrap();
    writes.lock().unwrap().clear();
    let observed = writes.clone();
    store
        .connection
        .update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                if action == rusqlite::hooks::Action::SQLITE_INSERT {
                    observed.lock().unwrap().push(table.to_owned());
                }
            },
        ))
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER binding_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='workflow-expansion' BEGIN SELECT RAISE(ABORT,'after binding fact before projection'); END;").unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert!(
        store
            .seal_workflow_keyed_expansions(&owner, &intent, prepared)
            .is_err()
    );
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .filter(|table| table.as_str() == "facts")
            .count()
            >= 4
    );
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER binding_abort;")
        .unwrap();
    let reader = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    let earlier = reader.summary().unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER seal_workspace_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='metadata' AND NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED' AND sequence<=NEW.valid_from) AND (SELECT last_sequence FROM workspace_header)=NEW.valid_from BEGIN SELECT RAISE(ABORT,'seal facts and header reached'); END;").unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert_eq!(
        store.seal_workflow_keyed_expansions(&owner, &intent, prepared),
        Err(Error("STORAGE_IO"))
    );
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER seal_workspace_abort;")
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    expansion_publication::batch_cap(bytes);
    let sealed = store
        .seal_workflow_keyed_expansions(&owner, &intent, prepared)
        .unwrap();
    let final_cut = state(&store.connection).unwrap();
    assert_family_workspace_cut(
        store,
        &object!({"committed_sequence":final_cut["last_sequence"],"owner_generation":owner.generation.to_string()}),
    );
    assert_eq!(reader.summary().unwrap(), earlier);
    if let Ok(destination) = std::env::var("RUSTFLOW_SEAL_RECORD") {
        let destination = std::path::PathBuf::from(destination);
        let scratch = std::env::temp_dir().canonicalize().unwrap();
        assert!(
            destination
                .parent()
                .unwrap()
                .canonicalize()
                .unwrap()
                .starts_with(scratch),
            "RUSTFLOW_SEAL_RECORD must be under the test runner's temporary directory"
        );
        let file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(destination)
            .unwrap();
        serde_json::to_writer_pretty(file, &sealed).unwrap();
    }
    assert_eq!(reader.workflow_expansion_seal(&intent).unwrap(), None);
    drop(reader);
    assert_eq!(
        store.workflow_expansion_seal(&intent).unwrap().unwrap(),
        sealed
    );
    let accepted = image(&store.connection);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, &intent, prepared)
            .unwrap(),
        sealed
    );
    assert_eq!(image(&store.connection), accepted);
    for path in ["down", "unused"] {
        let before = image(&store.connection);
        assert_eq!(
            store
                .cancel_unstarted_workflow_task(&owner, workflow, path)
                .err()
                .map(|e| e.0),
            Some("WORKFLOW_TEMPLATE_SEALED")
        );
        let prepared = store
            .prepare_workflow_keyed_expansion(workflow, path, discovery)
            .unwrap();
        let command = prepared.template_command().clone();
        let environment_bytes: Vec<u8> = store
            .connection
            .query_row(
                "SELECT canonical_body FROM records WHERE record_id=?1",
                [sealed["record"]["payload"]["environment_id"]
                    .as_str()
                    .unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        let environment = json::parse(&environment_bytes, store.profile.limits).unwrap();
        let selection = Selection {
            interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
            interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
            abi: environment["abi"].as_str().unwrap(),
            profile_id: environment["platform_profile_id"].as_str().unwrap(),
        };
        let binding = Binding {
            channel_id: event("channel", 260),
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: sealed["record"]["payload"]["workflow"]["run_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            attempt_id: event("attempt", 260),
            segment_id: event("segment", 260),
            task_path: path.to_owned(),
        };
        let spawn =
            launch::read_body(&store.connection, store.profile, &event("command", 11)).unwrap();
        assert_eq!(
            store
                .admit_construction_task(
                    &owner,
                    AdmissionSpec {
                        command: &command,
                        selection,
                        binding: &binding,
                        launch_intent_id: &event("command", 260),
                        spawn_request: &spawn
                    }
                )
                .err()
                .map(|e| e.0),
            Some("WORKFLOW_TEMPLATE_SEALED")
        );
        let id = store.workflow_progress_view(workflow).unwrap().initial()["task_commands"][path]
            .as_str()
            .unwrap()
            .to_owned();
        for field in ["kind", "command_id"] {
            let subset = store
                .prepare_workflow_keyed_expansions(workflow, &requests[..1])
                .unwrap();
            store.connection.execute_batch("SAVEPOINT hidden_seal; PRAGMA defer_foreign_keys=ON; DELETE FROM intents WHERE operation='reserve_workflow_expansion_template'; DELETE FROM facts WHERE kind='WORKFLOW_EXPANSION_TEMPLATE_RESERVED';").unwrap();
            let mut damaged = sealed["record"]["payload"].clone();
            if field == "kind" {
                damaged["kind"] = object!("HIDDEN_SEAL");
            } else {
                for member in damaged["templates"].as_array_mut().unwrap() {
                    if member["command_id"] == id {
                        member["command_id"] = event("command", 262).into();
                    }
                }
            }
            // Keep the old body digest and content identity: neither raw kind
            // nor member identifiers may turn this corruption into absence.
            store
                .connection
                .execute(
                    "UPDATE records SET canonical_body=?1 WHERE record_id=?2",
                    params![
                        canonical(&damaged, store.profile).unwrap(),
                        sealed["record"]["record_id"].as_str().unwrap()
                    ],
                )
                .unwrap();
            let corrupt = image(&store.connection);
            assert_eq!(
                store
                    .seal_workflow_keyed_expansions(&owner, &event("command", 263), subset)
                    .err(),
                Some(Error("CORRUPT_STORE"))
            );
            assert_eq!(
                store
                    .cancel_unstarted_workflow_task(&owner, workflow, path)
                    .err(),
                Some(Error("CORRUPT_STORE"))
            );
            assert_eq!(
                store
                    .admit_construction_task(
                        &owner,
                        AdmissionSpec {
                            command: &command,
                            selection: Selection {
                                interpreter_identity: environment["interpreter_identity"]
                                    .as_str()
                                    .unwrap(),
                                interpreter_digest: environment["interpreter_digest"]
                                    .as_str()
                                    .unwrap(),
                                abi: environment["abi"].as_str().unwrap(),
                                profile_id: environment["platform_profile_id"].as_str().unwrap(),
                            },
                            binding: &binding,
                            launch_intent_id: &event("command", 260),
                            spawn_request: &spawn,
                        }
                    )
                    .err()
                    .map(|e| e.0),
                Some("CORRUPT_STORE")
            );
            assert_eq!(image(&store.connection), corrupt);
            store
                .connection
                .execute_batch("ROLLBACK TO hidden_seal; RELEASE hidden_seal;")
                .unwrap();
        }
        assert_eq!(
            expansion_publication::reject_reserved(&store.connection, store.profile, &id),
            Err(Error("WORKFLOW_TEMPLATE_SEALED"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let records: i64 = store
        .connection
        .query_row(
            "SELECT record_count FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let repeated = store
        .seal_workflow_keyed_expansions(&owner, &event("command", 251), prepared)
        .unwrap();
    assert_eq!(repeated["record"], sealed["record"]);
    assert_ne!(repeated["receipt"], sealed["receipt"]);
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT record_count FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        records
    );
    let accepted = image(&store.connection);
    for sql in [
        "DELETE FROM intents WHERE intent_id='command:r128:000000000000000000000000000000fa'",
        "UPDATE records SET body_digest='sha256:0000000000000000000000000000000000000000000000000000000000000000' WHERE domain='expansion'",
        "DELETE FROM intents WHERE operation='reserve_workflow_expansion_template'",
        "DELETE FROM intents WHERE operation='reserve_workflow_expansion_template'; DELETE FROM facts WHERE kind='WORKFLOW_EXPANSION_TEMPLATE_RESERVED'",
        "DELETE FROM read_projection_versions WHERE projection_name='workflow-expansion'",
        "DELETE FROM facts WHERE kind='WORKFLOW_EXPANSION_BOUND'",
    ] {
        store
            .connection
            .execute_batch("SAVEPOINT seal_corruption; PRAGMA defer_foreign_keys=ON;")
            .unwrap();
        store.connection.execute_batch(sql).unwrap();
        let corrupt = image(&store.connection);
        assert!(store.workflow_expansion_seal(&intent).is_err());
        for member in sealed["record"]["payload"]["templates"].as_array().unwrap() {
            assert_eq!(
                expansion_publication::reject_reserved(
                    &store.connection,
                    store.profile,
                    member["command_id"].as_str().unwrap()
                ),
                Err(Error("WORKFLOW_TEMPLATE_SEALED"))
            );
        }
        assert_eq!(image(&store.connection), corrupt);
        store
            .connection
            .execute_batch("ROLLBACK TO seal_corruption; RELEASE seal_corruption;")
            .unwrap();
    }
    assert_eq!(image(&store.connection), accepted);
    // A different flat batch cannot add work outside the one composed envelope.
    let original_last: i64 = store
        .connection
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let pre_binding = sealed["receipt"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + sealed["record"]["payload"]["templates"]
            .as_array()
            .unwrap()
            .len() as i64;
    store
        .connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [pre_binding],
        )
        .unwrap();
    let corrupt = image(&store.connection);
    assert_eq!(
        store.workflow_expansion_seal(&intent).err(),
        Some(Error("CORRUPT_STORE"))
    );
    let reader = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    assert_eq!(
        reader.workflow_expansion_seal(&intent).err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [original_last],
        )
        .unwrap();
    // Restoring the header cannot move an already opened reader's captured cut.
    assert_eq!(
        reader.workflow_expansion_seal(&intent).err(),
        Some(Error("CORRUPT_STORE"))
    );
    drop(reader);
    assert_eq!(image(&store.connection), accepted);
    let subset = store
        .prepare_workflow_keyed_expansions(workflow, &requests[..1])
        .unwrap();
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, &event("command", 252), subset)
            .err()
            .map(|e| e.0),
        Some("WORKFLOW_EXPANSION_ALREADY_SEALED")
    );
    assert_eq!(image(&store.connection), accepted);
    // Retained slots without their original seal birth are corruption, not a
    // reusable reservation that a new publication may silently repair.
    store.connection.execute_batch("SAVEPOINT seal_orphan; PRAGMA defer_foreign_keys=ON; DELETE FROM intents WHERE operation='seal_workflow_keyed_expansions'; DELETE FROM facts WHERE kind='WORKFLOW_KEYED_EXPANSION_SEALED'; DELETE FROM records WHERE domain='expansion';").unwrap();
    let corrupt = image(&store.connection);
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, &event("command", 252), prepared)
            .err()
            .map(|e| e.0),
        Some("CORRUPT_STORE")
    );
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO seal_orphan; RELEASE seal_orphan;")
        .unwrap();
    // Swap valid slot facts/receipts coherently: ordinary authentication still
    // succeeds, but deterministic membership offsets must reject this history.
    store
        .connection
        .execute_batch("SAVEPOINT seal_offsets; PRAGMA defer_foreign_keys=ON;")
        .unwrap();
    let birth = sealed["receipt"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let fresh = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert_eq!(
        expansion_publication::verify_prepared_history(store, &fresh, birth),
        Ok(())
    );
    let discovery_sequence = fresh.seal_contract().payload()["templates"][0]["discovery_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    assert_eq!(
        expansion_publication::verify_prepared_history(store, &fresh, discovery_sequence),
        Err(Error("CORRUPT_STORE"))
    );
    for (index, member) in sealed["record"]["payload"]["templates"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let command = member["command_id"].as_str().unwrap();
        let sequence = birth + 2 - index as i64;
        let body = object!({"intent_id":command,"record_id":sealed["record"]["record_id"],"workflow_id":workflow,"task_path":member["task_path"],"incarnation":owner.incarnation,"owner_generation":owner.generation.to_string(),"committed_sequence":sequence.to_string()});
        let bytes = canonical(&body, store.profile).unwrap();
        let digest = identity::blob_digest(&bytes);
        store
            .connection
            .execute(
                "UPDATE facts SET entity_id=?1,canonical_body=?2,body_digest=?3 WHERE sequence=?4",
                params![command, &bytes, &digest, sequence],
            )
            .unwrap();
        store.connection.execute("UPDATE intents SET committed_sequence=?1,receipt_body=?2,receipt_digest=?3 WHERE intent_id=?4",params![sequence,&bytes,&digest,command]).unwrap();
    }
    let corrupt = image(&store.connection);
    assert!(store.workflow_expansion_seal(&intent).is_err());
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert!(
        store
            .seal_workflow_keyed_expansions(&owner, &event("command", 252), prepared)
            .is_err()
    );
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO seal_offsets; RELEASE seal_offsets;")
        .unwrap();
    assert_eq!(image(&store.connection), accepted);
    let mut expired = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    expired.opened_at = Instant::now()
        .checked_sub(std::time::Duration::from_millis(
            store.profile.limit("reader_lifetime_ms").unwrap() as u64 + 1,
        ))
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            expired.workflow_expansion_seal(&intent).err(),
            Some(Error("ARTIFACT_DEADLINE"))
        );
    }
    assert_eq!(image(&store.connection), accepted);
    drop(expired);
    let reader = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    assert_eq!(
        reader.workflow_expansion_seal(&intent).unwrap().unwrap(),
        sealed
    );
    drop(reader);
    child_membership_controls(store, workflow, &intent);
}

fn child_membership_controls(store: &mut Store<'_>, workflow: &str, seal_intent: &str) {
    use super::cancellation_controls::image;
    let owner = store.stamp.clone();
    let allocate = |store: &mut Store<'_>, command: &str, ordinal| {
        store.allocate_workflow_expansion_child(
            &owner,
            ExpansionChildRequest {
                workflow_id: workflow,
                seal_intent,
                template_path: "down",
                ordinal,
                command_id: command,
            },
        )
    };
    let before = image(&store.connection);
    assert_eq!(
        allocate(store, &event("command", 270), 0).err(),
        Some(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    assert_eq!(image(&store.connection), before);
    enable_family_fixture(store, true);
    workflow_recovery::pending_source_control(store, workflow, super::cancellation_controls::image);
    let before = image(&store.connection);
    assert_eq!(
        allocate(store, &event("command", 270), 2).err(),
        Some(Error("EXPANSION_CHILD_NOT_FOUND"))
    );
    assert_eq!(image(&store.connection), before);
    store.connection.execute_batch("CREATE TEMP TRIGGER child_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='workflow-expansion-child-slot' BEGIN SELECT RAISE(ABORT,'after child and slot facts'); END;").unwrap();
    assert!(allocate(store, &event("command", 270), 0).is_err());
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER child_abort;")
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER allocation_workspace_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='metadata' AND NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_SLOT_ALLOCATED' AND sequence=NEW.valid_from) AND (SELECT last_sequence FROM workspace_header)=NEW.valid_from BEGIN SELECT RAISE(ABORT,'child allocation slot and header reached'); END;").unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    let failed = allocate(store, &event("command", 270), 0);
    let used = available - read_operation::remaining_work(&store.connection);
    assert_eq!(
        operation.finish(&store.connection, failed),
        Err(Error("STORAGE_IO"))
    );
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER allocation_workspace_abort;")
        .unwrap();
    for allowance in [0, used - 1] {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        let available = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, available - allowance).unwrap();
        let refused = allocate(store, &event("command", 270), 0);
        assert_eq!(
            operation.finish(&store.connection, refused),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    read_operation::latch_artifact_deadline_for_test(&store.connection);
    let refused = allocate(store, &event("command", 270), 0);
    assert_eq!(
        operation.finish(&store.connection, refused),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(image(&store.connection), before);
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, available - used).unwrap();
    let first = allocate(store, &event("command", 270), 0).unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    let final_cut = state(&store.connection).unwrap();
    assert_family_workspace_cut(
        store,
        &object!({"committed_sequence":final_cut["last_sequence"],"owner_generation":owner.generation.to_string()}),
    );
    let historical = Snapshot::open(
        store.root.sqlite_path().unwrap().parent().unwrap(),
        store.profile,
    )
    .unwrap();
    let earlier = historical.summary().unwrap();
    assert!(
        first["child"]["task"]["path"]
            .as_str()
            .unwrap()
            .starts_with("down.__map_")
    );
    assert_eq!(
        first["child"]["task"]["bindings"]["label"]["value"],
        object!({"tag":"text","value":"one"})
    );
    let after = image(&store.connection);
    assert_eq!(allocate(store, &event("command", 270), 0).unwrap(), first);
    assert_eq!(image(&store.connection), after);
    assert_eq!(
        allocate(store, &event("command", 271), 0).err(),
        Some(Error("EXPANSION_CHILD_ALREADY_ALLOCATED"))
    );
    assert_eq!(image(&store.connection), after);
    let second = allocate(store, &event("command", 271), 1).unwrap();
    let final_cut = state(&store.connection).unwrap();
    assert_family_workspace_cut(
        store,
        &object!({"committed_sequence":final_cut["last_sequence"],"owner_generation":owner.generation.to_string()}),
    );
    assert_eq!(historical.summary().unwrap(), earlier);
    drop(historical);
    assert_ne!(
        first["child"]["task"]["path"],
        second["child"]["task"]["path"]
    );
    let before_family = image(&store.connection);
    assert_eq!(
        store
            .finish_workflow_expansion_family(&owner, workflow, "down")
            .err(),
        Some(Error("WORKFLOW_INCOMPLETE"))
    );
    assert_eq!(image(&store.connection), before_family);
    store
        .connection
        .execute_batch("SAVEPOINT later_pending_member;")
        .unwrap();
    let mut forged = second.clone();
    forged["child"]["row"]["inputs"]["label"] = object!({"tag":"text","value":"forged-later"});
    forged["child"]["task"]["bindings"]["label"]["value"] =
        object!({"tag":"text","value":"forged-later"});
    let allocation = second["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    for (sequence, projection) in [
        (allocation, "workflow-expansion-child"),
        (allocation + 1, "workflow-expansion-child-slot"),
    ] {
        forged["committed_sequence"] = sequence.to_string().into();
        let bytes = canonical(&forged, store.profile).unwrap();
        let digest = identity::blob_digest(&bytes);
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![&bytes, &digest, sequence],
            )
            .unwrap();
        store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND valid_from=?4",params![&bytes,&digest,projection,sequence]).unwrap();
    }
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let stored = expansion_children::read_child(
        &store.connection,
        store.profile,
        second["child"]["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        stored["child"]["row"]["inputs"]["label"]["value"],
        "forged-later"
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let corrupt = image(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    assert_eq!(
        store.workflow_expansion_step(workflow, "down").err(),
        Some(Error("CORRUPT_STORE"))
    );
    // Ordinal zero was checked before the later mismatched retained member.
    // The failed complete walk must not publish its valid prefix as authority.
    assert!(
        !expansion_children::verified_candidate_cached(
            &store.connection,
            store.profile,
            first["child"]["command_id"].as_str().unwrap()
        )
        .unwrap()
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(image(&store.connection), corrupt);
    store
        .connection
        .execute_batch("ROLLBACK TO later_pending_member; RELEASE later_pending_member;")
        .unwrap();
    assert_eq!(image(&store.connection), before_family);
    let before_selection = image(&store.connection);
    match store
        .workflow_expansion_step(workflow, "down")
        .unwrap()
        .unwrap()
    {
        ExpansionFamilyStep::Run {
            ordinal,
            command_id,
            ..
        } => {
            assert_eq!(ordinal, 0);
            assert_eq!(command_id.as_deref(), first["child"]["command_id"].as_str());
        }
        ExpansionFamilyStep::Finish => panic!("allocated children have no completions"),
    }
    assert_eq!(image(&store.connection), before_selection);
    let seal = store.workflow_expansion_seal(seal_intent).unwrap().unwrap();
    let discovery = seal["record"]["payload"]["templates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["task_path"] == "down")
        .unwrap()["discovery_intent"]
        .as_str()
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansion(workflow, "down", discovery)
        .unwrap();
    let mut command = prepared.template_command().clone();
    command["command_id"] = first["child"]["command_id"].clone();
    command["arguments"]["task_path"] = first["child"]["task"]["path"].clone();
    let cold = {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        assert!(
            !expansion_children::verified_candidate_cached(
                &store.connection,
                store.profile,
                first["child"]["command_id"].as_str().unwrap()
            )
            .unwrap()
        );
        let initial = workflows::initial(&store.connection, store.profile, workflow)
            .unwrap()
            .unwrap();
        let task = expansion_children::task_for_command(
            &store.connection,
            store.profile,
            &command,
            &initial["construction"]["definition"],
        )
        .unwrap()
        .into_owned();
        operation.finish(&store.connection, Ok(task)).unwrap()
    };
    {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        store
            .workflow_expansion_step(workflow, "down")
            .unwrap()
            .unwrap();
        assert!(
            expansion_children::verified_candidate_cached(
                &store.connection,
                store.profile,
                first["child"]["command_id"].as_str().unwrap()
            )
            .unwrap()
        );
        let initial = workflows::initial(&store.connection, store.profile, workflow)
            .unwrap()
            .unwrap();
        let warm = expansion_children::task_for_command(
            &store.connection,
            store.profile,
            &command,
            &initial["construction"]["definition"],
        )
        .unwrap()
        .into_owned();
        assert_eq!(warm, cold);
        operation.finish(&store.connection, Ok(())).unwrap();
    }
    {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        assert!(
            !expansion_children::verified_candidate_cached(
                &store.connection,
                store.profile,
                first["child"]["command_id"].as_str().unwrap()
            )
            .unwrap()
        );
        operation.finish(&store.connection, Ok(())).unwrap();
    }
    allocated_task_view_controls(store, workflow, &command, &first, &second);
    let bytes: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [seal["record"]["payload"]["environment_id"]
                .as_str()
                .unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let environment = json::parse(&bytes, store.profile.limits).unwrap();
    let before = image(&store.connection);
    let reviewed = store
        .review_construction_task(
            &owner,
            &command,
            environment["interpreter_identity"].as_str().unwrap(),
            environment["interpreter_digest"].as_str().unwrap(),
            environment["abi"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(reviewed["task_path"], first["child"]["task"]["path"]);
    assert_eq!(
        reviewed["input_bindings"]["entries"]["label"],
        object!({"tag":"text","value":"one"})
    );
    assert_eq!(reviewed["execution_authorized"], false);
    assert_eq!(image(&store.connection), before);
    for substitute in ["authored_path", "foreign_workflow"] {
        let mut wrong = command.clone();
        if substitute == "authored_path" {
            wrong["arguments"]["task_path"] = object!("down");
        } else {
            wrong["arguments"]["workflow_id"] = event("command", 272).into();
        }
        assert_eq!(
            store
                .review_construction_task(
                    &owner,
                    &wrong,
                    environment["interpreter_identity"].as_str().unwrap(),
                    environment["interpreter_digest"].as_str().unwrap(),
                    environment["abi"].as_str().unwrap(),
                )
                .err(),
            Some(Error(if substitute == "foreign_workflow" {
                "INTENT_COLLISION"
            } else {
                "WORKFLOW_SCOPE_MISMATCH"
            }))
        );
        assert_eq!(image(&store.connection), before);
    }
    let environment_record = object!({"schema_version":1,"record_type":"environment",
        "record_id":seal["record"]["payload"]["environment_id"],"payload":environment});
    assert_eq!(
        store
            .register_environment(&owner, &event("command", 270), &environment_record)
            .err(),
        Some(Error("INTENT_COLLISION"))
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(allocate(store, &event("command", 270), 0).unwrap(), first);
    assert_eq!(image(&store.connection), before);
    // A retained immutable read view is not a fresh public review permission.
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let held_view = expansion_children::task_view_for_command(
        &store.connection,
        store.profile,
        &command,
        &initial["construction"]["definition"],
    )
    .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT child_receipt_sequence;")
        .unwrap();
    let actual = first["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let mut forged = first.clone();
    forged["committed_sequence"] = (actual + 1).to_string().into();
    let bytes = canonical(&forged, store.profile).unwrap();
    let digest = identity::blob_digest(&bytes);
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
            params![&bytes, &digest, actual],
        )
        .unwrap();
    store.connection.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-child' AND entity_key=?3",params![&bytes,&digest,event("command",270)]).unwrap();
    let corrupt = image(&store.connection);
    assert_eq!(
        allocate(store, &event("command", 270), 0).err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(
        store
            .review_construction_task(
                &owner,
                &command,
                environment["interpreter_identity"].as_str().unwrap(),
                environment["interpreter_digest"].as_str().unwrap(),
                environment["abi"].as_str().unwrap(),
            )
            .err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(image(&store.connection), corrupt);
    assert_eq!(held_view.as_ref(), &first["child"]["task"]);
    store
        .connection
        .execute_batch("ROLLBACK TO child_receipt_sequence; RELEASE child_receipt_sequence;")
        .unwrap();
    assert_eq!(image(&store.connection), before);
    let binding = Binding {
        channel_id: event("channel", 270),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: seal["record"]["payload"]["workflow"]["run_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        attempt_id: event("attempt", 270),
        segment_id: event("segment", 270),
        task_path: command["arguments"]["task_path"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":reviewed["execution_cwd"],"environment":{},"bootstrap":{
            "interpreter_digest":environment["interpreter_digest"],
            "source_digest":identity::blob_digest(include_bytes!("../../../python/rustflow_worker/bootstrap.py")),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,
                "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,
                "attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},
            "profile_id":store.profile.profile_id}});
    let spawn = store.file_task_spawn_request(&reviewed, spawn).unwrap();
    let admission_operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let before_work = read_operation::remaining_work(&store.connection);
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command: &command,
                selection: Selection {
                    interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                    interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                    abi: environment["abi"].as_str().unwrap(),
                    profile_id: &store.profile.profile_id,
                },
                binding: &binding,
                launch_intent_id: &event("command", 273),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    let admission_work = before_work - read_operation::remaining_work(&store.connection);
    eprintln!(
        "sealed_child_native_admission_work={admission_work}; original fixture budget={before_work}; no real worker in this control"
    );
    admission_operation
        .finish(&store.connection, Ok(()))
        .unwrap();
    assert_eq!(
        admitted.receipt()["context"]["input_bindings"]["entries"]["label"],
        object!({"tag":"text","value":"one"})
    );
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let loaded = runtime_admissions::load(&store.connection, store.profile, &event("command", 270))
        .unwrap()
        .unwrap();
    assert_eq!(loaded["context"]["task_path"], binding.task_path);
    operation.finish(&store.connection, Ok(())).unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let initial = workflows::initial(&store.connection, store.profile, workflow)
        .unwrap()
        .unwrap();
    let (usage, active) =
        runtime_admissions::workflow_reservations(&store.connection, store.profile, &initial)
            .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(
        active[0].receipt()["command_id"],
        first["child"]["command_id"]
    );
    assert_eq!(
        usage,
        flow_model::task_context::ResourceUsage::from_task(
            &first["child"]["task"]["resources"],
            store.profile
        )
        .unwrap()
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    // No real worker is claimed by this native membership/admission control.
    let before_selection = image(&store.connection);
    assert_eq!(
        store.workflow_expansion_step(workflow, "down").err(),
        Some(Error("RESOURCE_BUSY"))
    );
    assert_eq!(image(&store.connection), before_selection);
    // Its held launch remains unfinished; the dedicated empty-family fixture
    // below reaches publication rollback without credentials or fake outputs.
}

pub(super) fn enable_family_fixture(store: &mut Store<'_>, recovery: bool) {
    // Explicit test-owned matched successor, never a product migration.
    let path = store.root.path("format.json");
    let mut format = json::parse(&fs::read(&path).unwrap()[5..], store.profile.limits).unwrap();
    for name in [
        crate::storage_format::EXPANSION_CHILDREN,
        crate::storage_format::EXPANSION_FAMILIES,
    ] {
        format["record_contracts"]["required_contracts"][name] = object!(1);
    }
    if super::collection_controls::requested() {
        for name in [
            crate::storage_format::EXPANSION_CONTROL_JOIN,
            crate::storage_format::EXPANSION_COLLECTION_DATA,
        ] {
            format["record_contracts"]["required_contracts"][name] = object!(1);
        }
    }
    if recovery {
        format["record_contracts"]["required_contracts"]
            [crate::storage_format::FINALIZATION_RECOVERY] = object!(1);
    }
    if super::collection_controls::asset_controls_requested() {
        format["record_contracts"]["required_contracts"]
            [crate::storage_format::ASSET_COLLECTION_CONSUMPTION] = object!(1);
    }
    format["record_contracts_digest"] = crate::storage_format::digest(&format["record_contracts"])
        .unwrap()
        .into();
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        format["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = format["record_contracts"].clone();
    genesis["record_contracts_digest"] = format["record_contracts_digest"].clone();
    let bytes = canonical(&genesis, store.profile).unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![&bytes, identity::blob_digest(&bytes)],
        )
        .unwrap();
    let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&format, store.profile).unwrap());
    fs::write(path, bytes).unwrap();
    check_header(&store.connection, &format, store.profile).unwrap();
}

// Reuse the genuine discovery/seal/allocation fixture. These are immutable read
// handles, never a replacement for fresh_task_for_command or public review.
fn allocated_task_view_controls(
    store: &mut Store<'_>,
    workflow: &str,
    command: &Value,
    first: &Value,
    second: &Value,
) {
    use super::cancellation_controls::image;
    let c = &store.connection;
    let p = store.profile;
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    let initial = workflows::initial(c, p, workflow).unwrap().unwrap();
    operation.finish(c, Ok(())).unwrap();
    let definition = &initial["construction"]["definition"];
    let expected = canonical(&first["child"]["task"], p).unwrap();
    let command_bytes = canonical(command, p).unwrap();
    let plain_key = format!(
        "expansion-task:{}:{}",
        definition["record_id"].as_str().unwrap(),
        identity::blob_digest(&command_bytes)
    );
    let view_key = plain_key.replacen("expansion-task:", "expansion-task-view:", 1);

    // No candidate proof exists: cold view must reconstruct the native task.
    // Repeating the read must hold the same allocation-body subtree, not a copy.
    let held = {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        assert!(
            !expansion_children::verified_candidate_cached(
                c,
                p,
                command["command_id"].as_str().unwrap()
            )
            .unwrap()
        );
        let view = expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        let repeated =
            expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        assert!(std::ptr::eq(view.as_ref(), repeated.as_ref()));
        assert_eq!(canonical(view.as_ref(), p).unwrap(), expected);
        let owned = expansion_children::task_for_command(c, p, command, definition)
            .unwrap()
            .into_owned();
        assert_eq!(canonical(&owned, p).unwrap(), expected);
        // A real plain-task memo now takes precedence over the allocation body.
        let plain = expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        assert!(!std::ptr::eq(view.as_ref(), plain.as_ref()));
        assert_eq!(canonical(plain.as_ref(), p).unwrap(), expected);

        // Only bounded, unrelated dummy entries create cache pressure. They are
        // never placed under native authority keys or consumed as native proofs.
        for index in 0..p.query_rows {
            read_operation::memo_prepared(c, &format!("test-only-view-pressure:{index}"), || {
                Ok(Some(read_operation::ReadValue::with_size_bound(
                    object!(null),
                    4,
                )))
            })
            .unwrap();
        }
        assert!(
            read_operation::memo_prepared(c, &view_key, || Ok(None))
                .unwrap()
                .is_none()
        );
        assert!(
            read_operation::memo_prepared(c, &plain_key, || Ok(None))
                .unwrap()
                .is_none()
        );
        assert_eq!(canonical(view.as_ref(), p).unwrap(), expected);
        let reloaded =
            expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        assert!(!std::ptr::eq(view.as_ref(), reloaded.as_ref()));
        assert_eq!(canonical(reloaded.as_ref(), p).unwrap(), expected);
        operation.finish(c, Ok(view)).unwrap()
    };
    assert_eq!(canonical(held.as_ref(), p).unwrap(), expected);

    // Both cold branches: full reconstruction and a genuine verified candidate
    // from the complete family walk. Compare independent operations so neither
    // path benefits from the other's membership/body memo. The owned cold path
    // retains both task-sized copy charges; the view adds only its key lookup.
    for verified in [false, true] {
        let mut costs = [0; 2];
        for (index, owned) in [false, true].into_iter().enumerate() {
            let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
            if verified {
                store
                    .workflow_expansion_step(workflow, "down")
                    .unwrap()
                    .unwrap();
            }
            assert_eq!(
                expansion_children::verified_candidate_cached(
                    c,
                    p,
                    command["command_id"].as_str().unwrap()
                )
                .unwrap(),
                verified
            );
            let available = read_operation::remaining_work(c);
            let bytes = if owned {
                let task = expansion_children::task_for_command(c, p, command, definition).unwrap();
                canonical(task.as_ref(), p).unwrap()
            } else {
                let task =
                    expansion_children::task_view_for_command(c, p, command, definition).unwrap();
                canonical(task.as_ref(), p).unwrap()
            };
            costs[index] = available - read_operation::remaining_work(c);
            assert_eq!(bytes, expected);
            operation.finish(c, Ok(())).unwrap();
        }
        assert_eq!(costs[1] + plain_key.len(), costs[0] + 2 * expected.len());
        for allowance in [costs[0], costs[0] - 1, 0] {
            let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
            if verified {
                store
                    .workflow_expansion_step(workflow, "down")
                    .unwrap()
                    .unwrap();
            }
            // Match the oracle's candidate-cache probe before the bounded call.
            assert_eq!(
                expansion_children::verified_candidate_cached(
                    c,
                    p,
                    command["command_id"].as_str().unwrap()
                )
                .unwrap(),
                verified
            );
            let available = read_operation::remaining_work(c);
            read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
            let result = expansion_children::task_view_for_command(c, p, command, definition);
            if allowance == costs[0] {
                assert_eq!(canonical(result.unwrap().as_ref(), p).unwrap(), expected);
                assert_eq!(read_operation::remaining_work(c), 0);
                operation.finish(c, Ok(())).unwrap();
            } else {
                assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
                assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
            }
        }
    }

    // These exact warm-path oracles retain all existing lookup/key charges.
    // A view hit adds no task-sized copy; a real owned conversion still does.
    for plain in [false, true] {
        let view_work = command_bytes.len() + if plain { 1 } else { plain_key.len() + 2 };
        for allowance in [view_work, view_work - 1, 0] {
            let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
            if plain {
                expansion_children::task_for_command(c, p, command, definition).unwrap();
            }
            let retained =
                expansion_children::task_view_for_command(c, p, command, definition).unwrap();
            let available = read_operation::remaining_work(c);
            read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
            let result = expansion_children::task_view_for_command(c, p, command, definition);
            if allowance == view_work {
                assert_eq!(canonical(result.unwrap().as_ref(), p).unwrap(), expected);
                assert_eq!(read_operation::remaining_work(c), 0);
                operation.finish(c, Ok(())).unwrap();
            } else {
                assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
                assert_eq!(
                    expansion_children::verify_task_for_command(c, p, command, definition),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
            }
            // Even a stopped operation does not mutate a retained read-only tree.
            assert_eq!(canonical(retained.as_ref(), p).unwrap(), expected);
        }
    }
    let owned_work = command_bytes.len() + 2 + expected.len();
    for allowance in [owned_work, owned_work - 1, 0] {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        expansion_children::task_for_command(c, p, command, definition).unwrap();
        let retained =
            expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        let available = read_operation::remaining_work(c);
        read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
        let result = expansion_children::task_for_command(c, p, command, definition);
        if allowance == owned_work {
            assert_eq!(canonical(result.unwrap().as_ref(), p).unwrap(), expected);
            assert_eq!(read_operation::remaining_work(c), 0);
            operation.finish(c, Ok(())).unwrap();
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(canonical(retained.as_ref(), p).unwrap(), expected);
    }

    // Different command/path, workflow and validly re-identified Definition
    // cannot borrow an earlier command's cached view, even inside its operation.
    {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let retained =
            expansion_children::task_view_for_command(c, p, command, definition).unwrap();
        let mut foreign = command.clone();
        foreign["command_id"] = second["child"]["command_id"].clone();
        assert_eq!(
            expansion_children::task_view_for_command(c, p, &foreign, definition).err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
        foreign = command.clone();
        foreign["arguments"]["workflow_id"] = event("command", 280).into();
        assert_eq!(
            expansion_children::task_view_for_command(c, p, &foreign, definition).err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
        let mut foreign_definition = definition.clone();
        foreign_definition["payload"]["dag_id"] = "foreign_view_control".into();
        foreign_definition["record_id"] =
            identity::content_id("definition", &foreign_definition["payload"], p.limits)
                .unwrap()
                .into();
        assert_eq!(
            expansion_children::task_view_for_command(c, p, command, &foreign_definition).err(),
            Some(Error("CORRUPT_STORE"))
        );
        assert_eq!(canonical(retained.as_ref(), p).unwrap(), expected);
        operation.finish(c, Ok(())).unwrap();
    }

    // Reuse the existing later-member corruption technique with matched fact
    // and projection bytes/digests. Read-child succeeds before the named gate.
    // A coherent row+task substitution needs the fresh complete seal walk;
    // a held ordinal-zero view must not authorize around that later mismatch.
    let before = image(c);
    for substitute in ["row", "candidate", "row_and_candidate"] {
        c.execute_batch("SAVEPOINT task_view_later_member;")
            .unwrap();
        let mut forged = second.clone();
        if substitute != "candidate" {
            forged["child"]["row"]["inputs"]["label"] =
                object!({"tag":"text","value":"forged-view-control"});
        }
        if substitute != "row" {
            forged["child"]["task"]["bindings"]["label"]["value"] =
                object!({"tag":"text","value":"forged-view-control"});
        }
        let allocation = second["committed_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        for (sequence, projection) in [
            (allocation, "workflow-expansion-child"),
            (allocation + 1, "workflow-expansion-child-slot"),
        ] {
            forged["committed_sequence"] = sequence.to_string().into();
            let bytes = canonical(&forged, p).unwrap();
            let digest = identity::blob_digest(&bytes);
            c.execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![&bytes, &digest, sequence],
            )
            .unwrap();
            c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND valid_from=?4", params![&bytes, &digest, projection, sequence]).unwrap();
        }
        let corrupt = image(c);
        {
            let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
            let stored = expansion_children::read_child(
                c,
                p,
                second["child"]["command_id"].as_str().unwrap(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(stored["child"], forged["child"]);
            if substitute != "row_and_candidate" {
                let mut later_command = command.clone();
                later_command["command_id"] = second["child"]["command_id"].clone();
                later_command["arguments"]["task_path"] = second["child"]["task"]["path"].clone();
                assert_eq!(
                    expansion_children::task_view_for_command(c, p, &later_command, definition)
                        .err(),
                    Some(Error("CORRUPT_STORE"))
                );
            }
            operation.finish(c, Ok(())).unwrap();
        }
        assert_eq!(
            expansion_children::fresh_task_for_command(c, p, &store.root, command, definition)
                .err(),
            Some(Error("CORRUPT_STORE"))
        );
        assert_eq!(canonical(held.as_ref(), p).unwrap(), expected);
        assert_eq!(image(c), corrupt);
        c.execute_batch("ROLLBACK TO task_view_later_member; RELEASE task_view_later_member;")
            .unwrap();
        assert_eq!(image(c), before);
    }
}

fn empty_family_controls(store: &mut Store<'_>, completion: &Value, inputs: &[String]) {
    let owner = store.stamp.clone();
    let producer = completion["command"]["command_id"].as_str().unwrap();
    let workflow = completion["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    assert_eq!(prepared.summary().rows, 0);
    let discovery = event("command", 241);
    store
        .publish_keyed_discovery(&owner, &discovery, prepared)
        .unwrap();
    let prepared = store
        .prepare_workflow_keyed_expansions(
            workflow,
            &[
                KeyedExpansionRequest {
                    template_path: "down",
                    discovery_intent: &discovery,
                },
                KeyedExpansionRequest {
                    template_path: "unused",
                    discovery_intent: &discovery,
                },
            ],
        )
        .unwrap();
    store
        .seal_workflow_keyed_expansions(&owner, &event("command", 250), prepared)
        .unwrap();
    enable_family_fixture(store, true);
    family_fault_controls(store, workflow);
    workflow_recovery::controls(store, workflow, super::cancellation_controls::image);
}

fn family_fault_controls(store: &mut Store<'_>, workflow: &str) {
    use super::cancellation_controls::image;
    let owner = store.stamp.clone();
    let before = image(&store.connection);
    let mut stale = owner.clone();
    stale.generation += 1;
    assert_eq!(
        store.finish_workflow_expansion_family(&stale, workflow, "down"),
        Err(Error("STALE_OWNER"))
    );
    assert_eq!(image(&store.connection), before);
    assert!(
        store
            .finish_workflow_expansion_family(&owner, workflow, "not-a-template")
            .is_err()
    );
    assert_eq!(image(&store.connection), before);
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = reached.clone();
    store
        .connection
        .update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                    observed.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            },
        ))
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TRIGGER family_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='workflow-expansion-family' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED' AND entity_id=NEW.entity_key AND sequence=NEW.valid_from) BEGIN SELECT RAISE(ABORT,'family fact reached before projection'); END;").unwrap();
    assert_eq!(
        store
            .finish_workflow_expansion_family(&owner, workflow, "down")
            .err(),
        Some(Error("STORAGE_IO"))
    );
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    assert!(reached.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER family_abort;")
        .unwrap();
    // Fail at the new final workspace projection, after the family fact,
    // family projection and header advance. Every logical table must roll back.
    store.connection.execute_batch("CREATE TEMP TRIGGER workspace_abort BEFORE INSERT ON read_projection_versions WHEN NEW.projection_name='metadata' AND NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED' AND sequence=NEW.valid_from) AND (SELECT last_sequence FROM workspace_header)=NEW.valid_from BEGIN SELECT RAISE(ABORT,'family and header reached before workspace'); END;").unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let available = read_operation::remaining_work(&store.connection);
    let failed = store.finish_workflow_expansion_family(&owner, workflow, "down");
    let used = available - read_operation::remaining_work(&store.connection);
    assert_eq!(
        operation.finish(&store.connection, failed),
        Err(Error("STORAGE_IO"))
    );
    assert_eq!(image(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER workspace_abort;")
        .unwrap();
    assert!(used > 1);
    for allowance in [0, used - 1] {
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        let available = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, available - allowance).unwrap();
        let refused = store.finish_workflow_expansion_family(&owner, workflow, "down");
        assert_eq!(
            operation.finish(&store.connection, refused),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    read_operation::latch_artifact_deadline_for_test(&store.connection);
    let refused = store.finish_workflow_expansion_family(&owner, workflow, "down");
    assert_eq!(
        operation.finish(&store.connection, refused),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(image(&store.connection), before);
    eprintln!(
        "family_final_cut_work={used}; zero/one-short/deadline/fence/invalid/late-workspace-write preserve all logical tables"
    );
    let workspace = store.root.sqlite_path().unwrap();
    let workspace = workspace.parent().unwrap();
    let mut historical = Snapshot::open(workspace, store.profile).unwrap();
    // Select the actual preceding workspace publication. With committed-cut
    // projection this is the seal's final cut, never an intermediate slot.
    historical.cut = store.connection.query_row(
        "SELECT valid_from FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_to IS NULL",
        [], |row| row.get(0),
    ).unwrap();
    let earlier = historical.summary().unwrap();
    let family = store
        .finish_workflow_expansion_family(&owner, workflow, "down")
        .unwrap();
    assert_family_workspace_cut(store, &family);
    assert_eq!(historical.summary().unwrap(), earlier);
    // A newly opened reader can also select the genuine earlier published cut;
    // the newer workspace projection must not replace its historical body.
    let mut reopened = Snapshot::open(workspace, store.profile).unwrap();
    reopened.cut = historical.cut;
    assert_eq!(reopened.summary().unwrap(), earlier);
    assert_eq!(family["kind"], expansion_families::KIND);
    assert_eq!(family["candidate_count"], "0");
    assert_eq!(family["children"], object!([]));
    assert_eq!(family["outputs"]["result"]["collection"], object!([]));
    let after = image(&store.connection);
    assert_eq!(
        store
            .finish_workflow_expansion_family(&owner, workflow, "down")
            .unwrap(),
        family
    );
    assert_eq!(image(&store.connection), after);
}

pub(super) fn assert_family_workspace_cut(store: &Store<'_>, family: &Value) {
    use super::cancellation_controls::image;
    let before = image(&store.connection);
    let database = store.root.sqlite_path().unwrap();
    let snapshot = Snapshot::open(database.parent().unwrap(), store.profile).unwrap();
    let summary = snapshot.summary().unwrap();
    let actual = state(&store.connection).unwrap();
    assert_eq!(actual["last_sequence"], family["committed_sequence"]);
    assert_eq!(summary["read_cut"], actual["last_sequence"]);
    for (key, value) in actual.as_object().unwrap() {
        assert_eq!(&summary[key], value, "workspace field {key}");
    }
    let (from, bytes, digest): (i64, Vec<u8>, String) = store.connection.query_row(
        "SELECT valid_from,body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_to IS NULL",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(from.to_string(), actual["last_sequence"].as_str().unwrap());
    assert_eq!(bytes, canonical(&actual, store.profile).unwrap());
    assert_eq!(digest, identity::blob_digest(&bytes));
    assert_eq!(summary["generation"], family["owner_generation"]);
    assert_eq!(snapshot.connection.total_changes(), 0);
    assert_eq!(image(&store.connection), before);
}

fn legacy_seal_refusal(store: &mut Store<'_>, workflow: &str, discovery: &str, intent: &str) {
    let owner = store.stamp.clone();
    let requests = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: discovery,
        },
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: discovery,
        },
    ];
    let prepared = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    let path = store.root.path("format.json");
    let original = fs::read(&path).unwrap();
    let mut legacy = json::parse(&original[5..], store.profile.limits).unwrap();
    assert_eq!(
        legacy["record_contracts"]["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove("workflow-keyed-expansion-seal"),
        Some(object!(1))
    );
    legacy["record_contracts_digest"] = crate::storage_format::digest(&legacy["record_contracts"])
        .unwrap()
        .into();
    let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&legacy, store.profile).unwrap());
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        legacy["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = legacy["record_contracts"].clone();
    genesis["record_contracts_digest"] = legacy["record_contracts_digest"].clone();
    let genesis = canonical(&genesis, store.profile).unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT legacy_seal;")
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![&genesis, identity::blob_digest(&genesis)],
        )
        .unwrap();
    fs::write(&path, &bytes).unwrap();
    check_header(&store.connection, &legacy, store.profile).unwrap();
    let before = super::cancellation_controls::image(&store.connection);
    assert_eq!(
        store
            .seal_workflow_keyed_expansions(&owner, intent, prepared)
            .err()
            .map(|e| e.0),
        Some("UNSUPPORTED_STORE_CONTRACT")
    );
    assert_eq!(
        super::cancellation_controls::image(&store.connection),
        before
    );
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::write(&path, original).unwrap();
    store
        .connection
        .execute_batch("ROLLBACK TO legacy_seal; RELEASE legacy_seal;")
        .unwrap();
}

fn workflow_composed_controls<'a>(
    store: &mut Store<'a>,
    workflow: &str,
    intent: &str,
    profiles: &'a [OperationalProfile; 7],
    before: &Value,
) {
    let requests = [
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: intent,
        },
    ];
    let batch = store
        .prepare_workflow_keyed_expansions(workflow, &requests)
        .unwrap();
    assert_eq!(batch.workflow_id(), workflow);
    assert_eq!(
        (batch.graph_envelope().nodes, batch.graph_envelope().edges),
        (8, 10)
    );
    assert_eq!(batch.expansions().len(), 2);
    let contract = batch.seal_contract();
    assert_eq!(contract.payload()["workflow"]["workflow_id"], workflow);
    assert_eq!(
        contract.payload()["graph_envelope"],
        object!({"nodes":"8","edges":"10"})
    );
    assert_eq!(contract.payload()["templates"][0]["task_path"], "down");
    assert_eq!(contract.payload()["templates"][1]["task_path"], "unused");
    assert!(
        !serde_json::to_string(contract.payload())
            .unwrap()
            .contains("fixture-private"),
        "seal candidate retains declaration digests, not runtime secrets or private declarations"
    );
    let reversed = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: intent,
        },
    ];
    let reordered = store
        .prepare_workflow_keyed_expansions(workflow, &reversed)
        .unwrap();
    assert_eq!(contract.payload(), reordered.seal_contract().payload());
    assert_eq!(
        contract.contract_id(),
        reordered.seal_contract().contract_id()
    );
    let constraints = batch.dispatch_constraints();
    for path in ["up", "down", "unused"] {
        assert_eq!(
            constraints.requirement(path).unwrap(),
            flow_model::expansion_safety::ConcurrencyRequirement::Exclusive
        );
    }
    assert_eq!(
        constraints.check_dispatch("down", [], store.profile, &mut |_| Ok(())),
        Ok(())
    );
    assert_eq!(
        constraints.check_dispatch("down", ["unused"], store.profile, &mut |_| Ok(())),
        Err(Error("EXPANSION_EFFECT_CONFLICT"))
    );
    for member in batch.expansions() {
        let path = member.template_command()["arguments"]["task_path"]
            .as_str()
            .unwrap();
        assert_eq!(member.workflow_scope()["workflow_id"], workflow);
        let single = store
            .prepare_workflow_keyed_expansion(workflow, path, intent)
            .unwrap();
        assert_eq!(member.known_inputs_digest(), single.known_inputs_digest());
        assert_eq!(member.fixed_bindings(), single.fixed_bindings());
        assert_eq!(member.input_provenance(), single.input_provenance());
        assert_eq!(
            member.pending_runtime_bindings(),
            single.pending_runtime_bindings()
        );
        let sealed = contract.payload()["templates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["task_path"] == path)
            .unwrap();
        assert_eq!(
            sealed["command_id"],
            member.template_command()["command_id"]
        );
        assert_eq!(sealed["discovery_intent"], intent);
        assert_eq!(sealed["candidate_count"], "2");
        assert_eq!(
            sealed["candidates_digest"],
            member.expansion().candidates_digest()
        );
        assert_eq!(sealed["known_inputs_digest"], member.known_inputs_digest());
        for (field, value) in [
            ("fixed_bindings_digest", member.fixed_bindings()),
            ("input_provenance_digest", member.input_provenance()),
            (
                "deferred_bindings_digest",
                member.pending_runtime_bindings(),
            ),
        ] {
            assert_eq!(
                sealed[field],
                identity::blob_digest(&canonical(value, store.profile).unwrap())
            );
        }
        if path == "down" {
            assert!(member.file_inputs().get("x").is_some());
        } else {
            assert_eq!(member.file_inputs(), &object!({}));
        }
    }
    let empty = store
        .prepare_workflow_keyed_expansions(workflow, &[])
        .unwrap();
    assert_eq!(
        (empty.graph_envelope().nodes, empty.graph_envelope().edges),
        (4, 4)
    );
    let duplicate = [
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: intent,
        },
    ];
    assert_eq!(
        store
            .prepare_workflow_keyed_expansions(workflow, &duplicate)
            .err()
            .map(|e| e.0),
        Some("DUPLICATE_EXPANSION_TEMPLATE")
    );
    let missing = event("command", 244);
    let late_missing = [
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: &missing,
        },
    ];
    assert_eq!(
        store
            .prepare_workflow_keyed_expansions(workflow, &late_missing)
            .err()
            .map(|e| e.0),
        Some("DISCOVERY_NOT_FOUND")
    );
    assert_eq!(expansion_inputs::workflow_batch_progress(), (false, 1));
    assert_eq!(&state(&store.connection).unwrap(), before);
    let admitted = [
        KeyedExpansionRequest {
            template_path: "unused",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "up",
            discovery_intent: intent,
        },
    ];
    assert_eq!(
        store
            .prepare_workflow_keyed_expansions(workflow, &admitted)
            .err()
            .map(|e| e.0),
        Some("EXPANSION_TEMPLATE_ALREADY_ADMITTED")
    );
    assert_eq!(expansion_inputs::workflow_batch_progress(), (false, 1));
    assert_eq!(&state(&store.connection).unwrap(), before);
    let normal = store.profile;
    for (index, diagnostic) in profiles.iter().enumerate().skip(5) {
        store.profile = diagnostic;
        let result = store.prepare_workflow_keyed_expansions(workflow, &requests);
        assert_eq!(expansion_inputs::workflow_batch_progress(), (true, 2));
        if index == 5 {
            assert_eq!(result.unwrap().graph_envelope(), batch.graph_envelope());
        } else {
            assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        }
        assert_eq!(&state(&store.connection).unwrap(), before);
    }
    store.profile = normal;
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let remaining = read_operation::scratch_remaining_probe(&store.connection);
    let meter = read_operation::scratch_meter(&store.connection).unwrap();
    expansion_inputs::arm_after_workflow_first(move || {
        let left = remaining();
        assert!(left > 1);
        meter(left - 1).unwrap();
    });
    assert_eq!(
        store
            .prepare_workflow_keyed_expansions(workflow, &requests)
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert_eq!(expansion_inputs::workflow_batch_progress(), (false, 1));
    assert_eq!(
        operation.finish(&store.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        store
            .prepare_workflow_keyed_expansions(workflow, &requests)
            .unwrap()
            .graph_envelope(),
        batch.graph_envelope()
    );
    assert_eq!(&state(&store.connection).unwrap(), before);
}

fn composed_controls<'a>(
    store: &mut Store<'a>,
    construction: &str,
    intent: &str,
    profiles: &'a [OperationalProfile; 7],
    before: &Value,
    assets: bool,
) {
    let requests = [
        KeyedExpansionRequest {
            template_path: "up",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: intent,
        },
    ];
    let batch = store
        .prepare_keyed_expansions(construction, &requests)
        .unwrap();
    assert_eq!(batch.expansions().len(), 2);
    let count = batch.expansions()[0].candidate_count() as u64;
    assert_eq!(batch.expansions()[1].candidate_count() as u64, count);
    let family = 1 + count;
    assert_eq!(
        batch.graph_envelope().nodes,
        3 + 2 * count + u64::from(assets)
    );
    assert_eq!(
        batch.graph_envelope().edges,
        2 * family * family + if assets { 2 * family } else { 0 }
    );
    let empty = store.prepare_keyed_expansions(construction, &[]).unwrap();
    assert_eq!(empty.graph_envelope().nodes, 3 + u64::from(assets));
    let duplicate = [
        KeyedExpansionRequest {
            template_path: "up",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "up",
            discovery_intent: intent,
        },
    ];
    assert_eq!(
        store
            .prepare_keyed_expansions(construction, &duplicate)
            .err()
            .map(|e| e.0),
        Some("DUPLICATE_EXPANSION_TEMPLATE")
    );
    let missing = event("command", 244);
    let late_missing = [
        KeyedExpansionRequest {
            template_path: "up",
            discovery_intent: intent,
        },
        KeyedExpansionRequest {
            template_path: "down",
            discovery_intent: &missing,
        },
    ];
    assert_eq!(
        store
            .prepare_keyed_expansions(construction, &late_missing)
            .err()
            .map(|e| e.0),
        Some("DISCOVERY_NOT_FOUND")
    );
    assert_eq!(expansion_template::batch_progress(), (false, 1));
    if count == 2 {
        let normal = store.profile;
        for (index, diagnostic) in profiles.iter().enumerate().skip(3).take(2) {
            store.profile = diagnostic;
            let result = store.prepare_keyed_expansions(construction, &requests);
            assert_eq!(expansion_template::batch_progress(), (true, 2));
            if index == 3 {
                assert_eq!(result.unwrap().graph_envelope(), batch.graph_envelope());
            } else {
                assert_eq!(result.err().map(|e| e.0), Some("RESOURCE_LIMIT"));
            }
            assert_eq!(&state(&store.connection).unwrap(), before);
        }
        store.profile = normal;
        let operation =
            read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                .unwrap();
        let remaining = read_operation::scratch_remaining_probe(&store.connection);
        let meter = read_operation::scratch_meter(&store.connection).unwrap();
        expansion_template::arm_after_batch_first(move || {
            let left = remaining();
            assert!(left > 1);
            meter(left - 1).unwrap();
        });
        assert_eq!(
            store
                .prepare_keyed_expansions(construction, &requests)
                .err()
                .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
        assert_eq!(expansion_template::batch_progress(), (false, 1));
        assert_eq!(
            operation.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            store
                .prepare_keyed_expansions(construction, &requests)
                .unwrap()
                .graph_envelope(),
            batch.graph_envelope()
        );
    }
    assert_eq!(&state(&store.connection).unwrap(), before);
}

fn legacy_publication_refusal(
    store: &mut Store<'_>,
    producer: &str,
    intent: &str,
    inputs: &[String],
) {
    let owner = store.stamp.clone();
    let prepared = store
        .prepare_keyed_discovery(producer, "result", inputs)
        .unwrap();
    let path = store.root.path("format.json");
    let original = fs::read(&path).unwrap();
    let mut legacy = json::parse(&original[5..], store.profile.limits).unwrap();
    assert_eq!(
        legacy["record_contracts"]["required_contracts"]
            .as_object_mut()
            .unwrap()
            .remove("keyed-discovery"),
        Some(object!(1))
    );
    legacy["record_contracts"]["required_contracts"]
        .as_object_mut()
        .unwrap()
        .remove("workflow-keyed-expansion-seal");
    legacy["record_contracts_digest"] = crate::storage_format::digest(&legacy["record_contracts"])
        .unwrap()
        .into();
    let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&legacy, store.profile).unwrap());
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        legacy["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = legacy["record_contracts"].clone();
    genesis["record_contracts_digest"] = legacy["record_contracts_digest"].clone();
    let genesis = canonical(&genesis, store.profile).unwrap();
    store
        .connection
        .execute_batch("SAVEPOINT legacy_discovery;")
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![&genesis, identity::blob_digest(&genesis)],
        )
        .unwrap();
    fs::write(&path, &bytes).unwrap();
    let before = state(&store.connection).unwrap();
    check_header(&store.connection, &legacy, store.profile).unwrap();
    assert_eq!(
        store
            .publish_keyed_discovery(&owner, intent, prepared)
            .err()
            .map(|e| e.0),
        Some("UNSUPPORTED_STORE_CONTRACT")
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    fs::write(&path, original).unwrap();
    store
        .connection
        .execute_batch("ROLLBACK TO legacy_discovery; RELEASE legacy_discovery;")
        .unwrap();
}
