//! Complete accepted-coverage proof and projection budgets on real public work.
use super::*;
use crate::test_scratch::Scratch;
use std::{
    fs,
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

fn fixture_file(path: &Path, size: u64) -> Vec<u8> {
    let metadata = fs::symlink_metadata(path)
        .unwrap_or_else(|error| panic!("fixture file {}: {error}", path.display()));
    assert!(metadata.is_file(), "not a fixture file: {}", path.display());
    assert_eq!(
        metadata.len(),
        size,
        "fixture file size mismatch: {}",
        path.display()
    );
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| {
            file.take(size.checked_add(1).unwrap())
                .read_to_end(&mut bytes)
        })
        .unwrap_or_else(|error| panic!("fixture file {}: {error}", path.display()));
    assert_eq!(
        bytes.len() as u64,
        size,
        "fixture read size mismatch: {}",
        path.display()
    );
    bytes
}

fn coverage_meter_fixture(
    manifest_path: &Path,
    pinned_digest: Option<&str>,
) -> (Scratch, PathBuf, Value) {
    let bytes = if pinned_digest.is_some() {
        fixture_file(manifest_path, 4_069)
    } else {
        fs::read(manifest_path).unwrap()
    };
    if let Some(digest) = pinned_digest {
        assert_eq!(
            identity::blob_digest(&bytes),
            digest,
            "completeness fixture manifest digest mismatch: {}",
            manifest_path.display()
        );
    }
    let manifest: Value = serde_json::from_slice(&bytes).unwrap();
    let fixture = manifest_path.parent().unwrap();
    let scratch = Scratch::new("accepted-coverage");
    let parent = scratch.path();
    let path = parent.join(format!(
        "accepted-coverage-{}",
        event_id("command").unwrap()
    ));
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, item) in manifest["files"].as_object().unwrap() {
        assert!(!name.is_empty() && name != "." && !name.contains('/') && !name.contains(".."));
        let bytes = fixture_file(&fixture.join(name), item["size_bytes"].as_u64().unwrap());
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", item["sha256"].as_str().unwrap()),
            "completeness fixture file digest mismatch: {name}"
        );
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (scratch, path, manifest)
}

fn historical_coverage_meter_fixture() -> (Scratch, PathBuf, Value) {
    let manifest_path = PathBuf::from(
        std::env::var_os("FLOW_COMPLETENESS_100K_FIXTURE")
            .expect("FLOW_COMPLETENESS_100K_FIXTURE must name the exact historical manifest file"),
    );
    // Archive custody includes SQLite sidecars, but the original consumers
    // open only copies of the files bound by this manifest.
    coverage_meter_fixture(
        &manifest_path,
        Some("sha256:3c7b7c8b6b6571c7f51223d4f8729420f817032600a2bd838ce01a3c0ef9bd09"),
    )
}

#[test]
fn repair_member_evidence_joins_at_one_cut_and_inherits_budget() {
    let mut p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    p.payload["limits"]["reader_lifetime_ms"] =
        crate::test_profiles::FIXTURE_READER_LIFETIME_MS.into();
    let manifest_path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../tests/fixtures/store/workflow-members-one-dx008-completeness-meter/manifest.json",
    );
    let (_scratch, path, manifest) = coverage_meter_fixture(&manifest_path, None);
    // The checked-in store is bound to the unchanged candidate identity, so it
    // cannot use a re-identified `test_profiles` profile. Its wall-clock reader
    // lifetime is raised in this profile value only (same identity): one
    // unoptimized repair_member_evidence observation alone can exceed the
    // shipped 1024 ms on a loaded host, and this test asserts work, coverage
    // and the one-cut join, not elapsed time.
    // The store has no writer, so every reader observes the same cut. Give each
    // independent observation its own finite reader lease: time spent verifying
    // an earlier observation must not exhaust a later one on a loaded host.
    // The one-cut join itself is checked inside each repair_member_evidence call.
    let open = || Snapshot::open(&path, &p).unwrap();
    let before = state(&open().connection).unwrap();
    let request = &manifest["requests"]["stale"];
    let coverage = open().partition_completeness(request).unwrap();
    let missing = coverage["missing_member_indices"][0].as_u64().unwrap() as usize;
    let result = open().repair_member_evidence(request, missing).unwrap();
    assert_eq!(result["coverage"], coverage);
    assert_eq!(result["membership"], "MISSING");
    assert!(result["direct_observed_impact"].is_null());
    assert_eq!(result["validity"], "UNKNOWN");
    assert_eq!(result["repair_plan"], "NOT_COMPUTED");
    assert_eq!(result["repair_authorized"], false);
    assert_eq!(
        open().repair_member_evidence(
            request,
            coverage["expected_count"].as_u64().unwrap() as usize
        ),
        Err(Error("PARTITION_MEMBER_NOT_FOUND"))
    );

    let request = &manifest["requests"]["complete"];
    let coverage = open().partition_completeness(request).unwrap();
    let member = coverage["covered"][0]["member_index"].as_u64().unwrap() as usize;
    let id = coverage["covered"][0]["materialization_id"]
        .as_str()
        .unwrap();
    let impact = open().materialization_impact(id, None).unwrap();
    // Each work-budget probe gets a fresh finite reader lease. Time spent
    // verifying the earlier evidence must not exhaust the later probe's lease.
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    let joined = snapshot.repair_member_evidence(request, member).unwrap();
    let cost = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(joined["coverage"], coverage);
    assert_eq!(joined["direct_observed_impact"], impact);
    assert_eq!(
        joined["coverage"]["read_cut"],
        joined["direct_observed_impact"]["read_cut"]
    );
    assert_eq!(joined["membership"], "ACCEPTED");
    assert_eq!(joined["reuse"], "NOT_ASSESSED");
    drop(snapshot);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    read_operation::step(&snapshot.connection, initial - (cost - 1)).unwrap();
    assert_eq!(
        snapshot.repair_member_evidence(request, member),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        operation.finish(&snapshot.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
}

// Linux diagnostic counters only, not an allocator or hard-memory oracle.
// Keep raw ticks (host CLK_TCK is recorded with the run); process I/O includes
// observer reads and RSS/HWM describe the test process, not the query's heap.
fn capacity_os_counters() -> Value {
    let read = |path: &str| -> Value {
        match fs::read_to_string(path) {
            Ok(text) => text.into(),
            Err(error) => object!({"unavailable":error.to_string()}),
        }
    };
    object!({
        "thread_stat":read("/proc/thread-self/stat"),
        "process_io":read("/proc/self/io"),
        "process_status":read("/proc/self/status"),
    })
}

#[test]
fn real_accepted_partition_coverage_inherits_complete_operation_and_response_bounds() {
    // Positive coverage proof at the task envelope, followed by the same
    // measured exact/short/zero and public-response refusal controls.
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let manifest_path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../tests/fixtures/store/workflow-members-one-dx008-completeness-meter/manifest.json",
    );
    let (_scratch, path, manifest) = coverage_meter_fixture(&manifest_path, None);
    for (name, input) in manifest["requests"].as_object().unwrap() {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let before = state(&snapshot.connection).unwrap();
        let records = |snapshot: &Snapshot<'_>| {
            snapshot
                .connection
                .prepare("SELECT record_id,canonical_body FROM records ORDER BY record_id")
                .unwrap()
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let original = records(&snapshot);
        let expected = snapshot.partition_completeness(input).unwrap();
        assert_eq!(expected["status"], manifest["expected"][name]["status"]);
        assert_eq!(
            expected["assessment_id"],
            manifest["expected"][name]["assessment_id"]
        );
        drop(snapshot);
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        assert_eq!(snapshot.partition_completeness(input).unwrap(), expected);
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        drop(snapshot);
        for allowed in [cost, cost - 1, 0] {
            // Each independent probe owns its normal finite snapshot lease.
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            let result = snapshot.partition_completeness(input);
            if allowed == cost {
                assert_eq!(result, Ok(expected.clone()));
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())).is_ok(),
                allowed == cost
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
            assert_eq!(records(&snapshot), original);
        }
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(snapshot.partition_completeness(input).unwrap(), expected);
        eprintln!(
            "accepted_coverage_complete_work={cost} mode={name} exact_one_short_zero_fresh=true full_header_records_unchanged=true"
        );
    }
    // Inject only the native reader's final reply predicate, retaining the
    // fixture's policy/profile identity and every preceding proof/work bound.
    let input = &manifest["requests"]["complete"];
    let expected = Snapshot::open(&path, &p)
        .unwrap()
        .partition_completeness(input)
        .unwrap();
    let bytes = canonical(&expected, &p).unwrap().len();
    for cap in [bytes, bytes - 1] {
        let mut reader = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux-dx008.json"),
            true,
        )
        .unwrap();
        reader.query_bytes = cap;
        let snapshot = Snapshot::open(&path, &reader).unwrap();
        let before = state(&snapshot.connection).unwrap();
        let actual = snapshot.partition_completeness(input);
        if cap == bytes {
            assert_eq!(actual, Ok(expected.clone()));
        } else {
            assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    fs::remove_dir_all(path).unwrap();
}

#[test]
#[ignore = "requires FLOW_COMPLETENESS_100K_FIXTURE; exploratory operation budgets, not profile qualification"]
fn diagnose_complete_accepted_coverage_operation_cost() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, path, manifest) = historical_coverage_meter_fixture();
    // Inject ONLY the outer cooperative budget, like the existing exact/short
    // and query-response predicates. Keep the actual snapshot profile, original
    // document/node limits, policy identities and fixture bytes unchanged. This
    // deliberately is not a parsed successor profile or supported admission.
    let mut meter = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let mut complete_responses = BTreeMap::new();
    for budget in [100_000, 150_000, 200_000] {
        meter.payload["limits"]["parser_work"] = budget.to_string().into();
        for (name, input) in manifest["requests"].as_object().unwrap() {
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let before = state(&snapshot.connection).unwrap();
            let writes = snapshot.connection.total_changes();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &meter, Instant::now())
                    .unwrap();
            let os_before = capacity_os_counters();
            let started = Instant::now();
            let result = snapshot.partition_completeness(input);
            let elapsed = started.elapsed();
            let spent = budget - read_operation::remaining_work(&snapshot.connection);
            let os_after = capacity_os_counters();
            let outcome = operation.finish(&snapshot.connection, result);
            if budget == 100_000 && name == "complete" {
                assert_eq!(outcome, Err(Error("RESOURCE_LIMIT")));
            } else {
                let data = outcome
                    .as_ref()
                    .expect("sampled successful budget regressed");
                assert_eq!(data["status"], manifest["expected"][name]["status"]);
                assert_eq!(
                    data["assessment_id"],
                    manifest["expected"][name]["assessment_id"]
                );
                if let Some(expected) = complete_responses.get(name) {
                    assert_eq!(data, expected);
                } else {
                    complete_responses.insert(name.clone(), data.clone());
                }
            }
            assert_eq!(snapshot.connection.total_changes(), writes);
            assert_eq!(state(&snapshot.connection).unwrap(), before);
            eprintln!(
                "coverage_operation_measurement {}",
                serde_json::json!({
                    "scope":"EXPLORATORY_INJECTED_WORK_BUDGET_NOT_QUALIFICATION",
                    "mode":name,"budget":budget,"work_spent":spent,
                    "wall_ns":elapsed.as_nanos().to_string(),
                    "error":outcome.as_ref().err().map(|error| error.0),
                    "document_node_limit":p.limits.nodes,
                    "workspace":path,"profile_id":p.profile_id,
                    "os_before":os_before,"os_after":os_after,
                })
            );
        }
    }
    // Retain the hash-checked fixture copy even after successful diagnostics.
}

#[test]
#[ignore = "requires FLOW_COMPLETENESS_100K_FIXTURE; exploratory unrelated-history scaling, not profile qualification"]
fn diagnose_accepted_coverage_unrelated_history_scaling() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, path, manifest) = historical_coverage_meter_fixture();
    let mut meter = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    // Only the inherited operation budget is injected; structural/document
    // limits and durable profile identity remain those of the original fixture.
    meter.payload["limits"]["parser_work"] = "200000".into();
    let mut added = 0;
    for target in [0, 32, 128, 512] {
        if added < target {
            let mut store = Store::open(&path, &p).unwrap();
            let owner = store.stamp.clone();
            while added < target {
                let record = flow_model::asset::AssetPayload::Key(flow_model::asset::AssetKey {
                    namespace: "capacity_history".into(),
                    path: vec![format!("unrelated_{added}")],
                })
                .record(p.limits)
                .unwrap();
                store
                    .register_asset_record(&owner, &event_id("command").unwrap(), &record)
                    .unwrap();
                added += 1;
            }
        }
        for (name, input) in manifest["requests"].as_object().unwrap() {
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let before = state(&snapshot.connection).unwrap();
            let writes = snapshot.connection.total_changes();
            let facts: i64 = snapshot
                .connection
                .query_row("SELECT count(*) FROM facts", [], |r| r.get(0))
                .unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &meter, Instant::now())
                    .unwrap();
            let mut cold_response = None;
            for cache in ["cold_operation", "warm_same_operation"] {
                let start_work = read_operation::remaining_work(&snapshot.connection);
                let os_before = capacity_os_counters();
                let started = Instant::now();
                let data = snapshot.partition_completeness(input).unwrap();
                let elapsed = started.elapsed();
                let spent = start_work - read_operation::remaining_work(&snapshot.connection);
                let os_after = capacity_os_counters();
                assert_eq!(data["status"], manifest["expected"][name]["status"]);
                assert_eq!(
                    data["assessment_id"],
                    manifest["expected"][name]["assessment_id"]
                );
                if let Some(cold) = &cold_response {
                    assert_eq!(&data, cold);
                } else {
                    cold_response = Some(data);
                }
                eprintln!(
                    "coverage_history_measurement {}",
                    serde_json::json!({
                        "scope":"EXPLORATORY_UNRELATED_HISTORY_NOT_QUALIFICATION",
                        "added_unrelated_records":added,"facts":facts,"mode":name,"cache":cache,
                        "work_spent":spent,"wall_ns":elapsed.as_nanos().to_string(),
                        "document_node_limit":p.limits.nodes,"inherited_budget":200000,
                        "workspace":path,"profile_id":p.profile_id,
                        "os_before":os_before,"os_after":os_after,
                    })
                );
            }
            operation.finish(&snapshot.connection, Ok(())).unwrap();
            assert_eq!(snapshot.connection.total_changes(), writes);
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
    }
    // Retain the grown ordinary registry and its original accepted history.
}

#[test]
#[ignore = "requires FLOW_COMPLETENESS_100K_FIXTURE; exploratory accepted-ancestry scaling, not profile qualification"]
fn diagnose_accepted_coverage_publication_ancestry_scaling() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let (_scratch, path, manifest) = historical_coverage_meter_fixture();
    let mut meter = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    // Explicit test-only operation-budget injection, NOT an approved profile.
    // All bodies, structural limits, contextual proofs and write guards retain
    // the original fixture profile. Grow history only through the live writer.
    let budget = 1_000_000;
    meter.payload["limits"]["parser_work"] = budget.to_string().into();
    let mut latest = manifest["requests"]["complete"].clone();
    let mut baseline_covered = None;
    let mut added = 0;
    for target in [0, 1, 2, 4, 8, 16, 32, 64, 128] {
        // Every publication pair is a separate finite invocation. Do not hold
        // one writer across the entire growth experiment and mistake expiry of
        // its invocation lease for exhaustion of a single query's deadline.
        while added < target {
            let mut store = Store::open(&path, &p).unwrap();
            let owner = store.stamp.clone();
            let operation =
                read_operation::Operation::begin(&store.connection, &meter, Instant::now())
                    .unwrap();
            let started = Instant::now();
            let prepared = store.prepare_publication(
                &owner,
                &event_id("command").unwrap(),
                latest["acceptance_event_id"].as_str().unwrap(),
                &[],
                &[],
            );
            let elapsed = started.elapsed();
            let spent = budget - read_operation::remaining_work(&store.connection);
            if prepared.is_err() || [0, 1, 3, 7, 15, 31, 63, 95, 111, 119, 127].contains(&added) {
                eprintln!(
                    "publication_growth_measurement {}",
                    serde_json::json!({
                        "scope":"EXPLORATORY_INJECTED_BUDGET_NOT_QUALIFICATION",
                        "stage":"prepare","completed_additional_publications":added,
                        "work_spent":spent,"wall_ns":elapsed.as_nanos().to_string(),
                        "error":prepared.as_ref().err().map(|error|error.0),
                        "workspace":path,"injected_budget":budget,
                    "reader_lifetime_ms":p.limit("reader_lifetime_ms").unwrap(),
                    "invocation_deadline_ms":p.limit("invocation_deadline_ms").unwrap(),
                    })
                );
            }
            let prepared = operation.finish(&store.connection, prepared).unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &meter, Instant::now())
                    .unwrap();
            let started = Instant::now();
            let accepted = store.accept_publication(
                &owner,
                &event_id("command").unwrap(),
                prepared["candidate_id"].as_str().unwrap(),
            );
            let elapsed = started.elapsed();
            let spent = budget - read_operation::remaining_work(&store.connection);
            if accepted.is_err() || [0, 1, 3, 7, 15, 31, 63, 95, 111, 119, 127].contains(&added) {
                eprintln!(
                    "publication_growth_measurement {}",
                    serde_json::json!({
                        "scope":"EXPLORATORY_INJECTED_BUDGET_NOT_QUALIFICATION",
                        "stage":"accept","completed_additional_publications":added,
                        "work_spent":spent,"wall_ns":elapsed.as_nanos().to_string(),
                        "error":accepted.as_ref().err().map(|error|error.0),
                        "workspace":path,"injected_budget":budget,
                    "reader_lifetime_ms":p.limit("reader_lifetime_ms").unwrap(),
                    "invocation_deadline_ms":p.limit("invocation_deadline_ms").unwrap(),
                    })
                );
            }
            let accepted = operation.finish(&store.connection, accepted).unwrap();
            latest["acceptance_event_id"] = accepted["event_id"].clone();
            added += 1;
        }
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let before = state(&snapshot.connection).unwrap();
        let writes = snapshot.connection.total_changes();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &meter, Instant::now()).unwrap();
        let start_work = read_operation::remaining_work(&snapshot.connection);
        let os_before = capacity_os_counters();
        let started = Instant::now();
        let data = snapshot.partition_completeness(&latest).unwrap();
        let elapsed = started.elapsed();
        let spent = start_work - read_operation::remaining_work(&snapshot.connection);
        let os_after = capacity_os_counters();
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        assert_eq!(data["status"], "COMPLETE");
        assert_eq!(data["expected_count"], 3);
        assert_eq!(data["missing_member_indices"], object!([]));
        assert_eq!(data["acceptance_event_id"], latest["acceptance_event_id"]);
        if let Some(covered) = &baseline_covered {
            assert_eq!(&data["covered"], covered);
        } else {
            assert_eq!(
                data["assessment_id"],
                manifest["expected"]["complete"]["assessment_id"]
            );
            baseline_covered = Some(data["covered"].clone());
        }
        assert_eq!(snapshot.connection.total_changes(), writes);
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        eprintln!(
            "coverage_ancestry_measurement {}",
            serde_json::json!({
                "scope":"EXPLORATORY_ACCEPTED_ANCESTRY_NOT_QUALIFICATION",
                "additional_publications":added,"work_spent":spent,
                "wall_ns":elapsed.as_nanos().to_string(),"injected_budget":budget,
                "document_node_limit":p.limits.nodes,"workspace":path,"profile_id":p.profile_id,
                "os_before":os_before,"os_after":os_after,
            })
        );
    }
    // Retain the grown accepted chain, including all prepared/check receipts.
}
