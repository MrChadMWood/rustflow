//! Collector asset controls over genuine native admission, grants and completion.
//! Process observations are synthetic. No Python execution or approval claim.
use super::*;
use flow_model::publication_policy::{AllowedProducer, ProducerEligibility, PublicationMember};
use std::collections::BTreeSet;

thread_local! {
    static REQUESTED: Cell<bool> = const { Cell::new(false) };
}

pub(super) fn requested() -> bool {
    REQUESTED.with(Cell::get)
}

fn asset_fixture(case: Case, rows: &'static [u8]) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            REQUESTED.with(|value| value.set(false));
        }
    }
    REQUESTED.with(|value| assert!(!value.replace(true)));
    let _reset = Reset;
    fixture(case, rows);
}

#[test]
fn native_empty_collector_asset_preserves_named_empty_family_dependencies() {
    asset_fixture(Case::ClosedEmpty, b"");
}

#[test]
fn native_two_member_collector_asset_queries_exact_physical_sources() {
    asset_fixture(
        Case::ClosedTwo { same_value: false },
        b"{\"key\":\"zeta\",\"inputs\":{}}\n{\"key\":\"alpha\",\"inputs\":{}}\n",
    );
}

#[test]
fn native_equal_result_collector_asset_does_not_conflate_member_commands() {
    asset_fixture(
        Case::ClosedTwo { same_value: true },
        b"{\"key\":\"zeta\",\"inputs\":{}}\n{\"key\":\"alpha\",\"inputs\":{}}\n",
    );
}

fn complete_collector(
    store: &mut Store<'_>,
    command: &Value,
    initial: &WorkflowInitialView,
) -> Value {
    let owner = store.stamp();
    let bytes: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [initial["construction"]["bindings"]["environment_id"]
                .as_str()
                .unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let environment = json::parse(&bytes, store.profile.limits).unwrap();
    let reviewed = store
        .review_construction_task(
            &owner,
            command,
            environment["interpreter_identity"].as_str().unwrap(),
            environment["interpreter_digest"].as_str().unwrap(),
            environment["abi"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(reviewed["secret_bindings"], object!({}));
    let binding = Binding {
        channel_id: event("channel", 500),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: initial["records"]["run"]["record_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        attempt_id: event("attempt", 500),
        segment_id: event("segment", 500),
        task_path: "collector".into(),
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
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command,
                selection: Selection {
                    interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                    interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                    abi: environment["abi"].as_str().unwrap(),
                    profile_id: &store.profile.profile_id,
                },
                binding: &binding,
                launch_intent_id: &event("command", 501),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    assert_eq!(
        admitted.receipt()["context"]["input_provenance"]
            .as_object()
            .unwrap()
            .len(),
        2
    );
    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
    let process = object!({"pid":"500","start_ticks":"567","boot_id":"fixture-boot",
        "containment":"fixture-namespace","channel_id":binding.channel_id});
    store
        .register_admitted_process(&admitted, &launch, &process)
        .unwrap();
    drop(store.permit_launch(&launch).unwrap());
    store
        .task_execution_permit(&admitted)
        .unwrap()
        .authorize(&binding, &process)
        .unwrap();
    // The empty-family collector still produces an actual PRESENT scalar JSON
    // Result. Empty upstream membership is not an absent collector output.
    let proposal = super::super::completion(
        &binding,
        object!({"tag":"int","decimal":"7"}),
        store.profile,
    );
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let completed = store
        .commit_task_completion(&admitted, &proposal, &exit)
        .unwrap();
    assert_eq!(completed["execution"], "SUCCEEDED");
    assert_eq!(completed["required_outputs"], "COMPLETE");
    assert_eq!(completed["shutdown"], "QUIESCENT");
    assert_eq!(completed["outputs"]["result"]["presence"], "PRESENT");
    assert_eq!(
        completed["outputs"]["result"]["result"]["payload"]["value"],
        object!({"tag":"int","decimal":"7"})
    );
    assert_eq!(store.task_completion(command).unwrap().unwrap(), completed);
    completed
}

pub(super) fn check(store: &mut Store<'_>, command: &Value, initial: &WorkflowInitialView) {
    let completed = complete_collector(store, command, initial);
    let command_id = command["command_id"].as_str().unwrap();
    let admission = runtime_admissions::load(&store.connection, store.profile, command_id)
        .unwrap()
        .unwrap();
    let owner = store.stamp();
    let definition = &initial["construction"]["definition"];
    assert!(
        flow_model::asset::declarations(&definition["payload"], store.profile.limits)
            .unwrap()
            .is_empty()
    );
    // Match actual selected template paths, not instantiated physical children.
    let paths: BTreeSet<String> =
        admission["context"]["workflow_scope"]["plan"]["payload"]["units"]
            .as_array()
            .unwrap()
            .iter()
            .map(|unit| unit["unit"]["task_path"].as_str().unwrap().to_owned())
            .collect();
    assert!(paths.contains("collector"));
    assert!(paths.contains("down"));
    let mut footprint = Vec::new();
    let mut effect_scopes = BTreeSet::new();
    let mut opaque = false;
    for path in &paths {
        let task =
            flow_model::task_context::select_task(definition, path, store.profile.limits).unwrap();
        for output in task["outputs"].as_array().unwrap() {
            footprint.push((path.clone(), output["name"].as_str().unwrap().to_owned()));
        }
        if let Some(scope) = task["effect_contract"]["scope_id"].as_str() {
            effect_scopes.insert(scope.to_owned());
        } else if task["effect_contract"]["kind"] == "OPAQUE" {
            opaque = true;
        }
    }
    footprint.sort();
    let footprint: Vec<Value> = footprint
        .into_iter()
        .map(|(path, output)| object!({"task_path":path,"output_name":output}))
        .collect();
    let scope = object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
    let key = asset_record(
        store,
        &owner,
        510,
        "asset_key",
        object!({"namespace":"fixture","path":["collector"]}),
    );
    let asset = asset_record(
        store,
        &owner,
        511,
        "asset_definition",
        object!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"",
            "owners":[],"tags":{},"partition_space_id":null,"inputs":[],
            "producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,
            "publication_scope":["fixture"]}),
    );
    let producer = asset_record(
        store,
        &owner,
        512,
        "producer_binding",
        object!({"producer_name":"fixture","definition_id":definition["record_id"],
            "environment_id":admission["context"]["environment_id"],"scope":scope,
            "outputs":[{"asset_key_id":key,"asset_definition_id":asset,
                "output":{"task_path":"collector","output_name":"result"}}],
            "subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":paths,
            "execution_footprint":footprint,"effect_scope_ids":effect_scopes,
            "unscoped_effects":opaque}),
    );
    let binding = asset_record(
        store,
        &owner,
        513,
        "asset_binding",
        object!({"asset_key_id":key,"asset_definition_id":asset,"scope":scope,"partition":null,
            "target":{"kind":"PRODUCED","producer_binding_id":producer,
                "output":{"task_path":"collector","output_name":"result"}}}),
    );
    // Root::path requires a name and exposes a trusted fd path; Snapshot::open
    // requires the actual workspace directory rather than the metadata file.
    let path = fs::canonicalize(store.root.path("")).unwrap();
    let old = Snapshot::open(&path, store.profile).unwrap();
    assets::take_materialization_derivation_probe(command_id);
    let materialized = store
        .record_asset_materialization(
            &owner,
            &event("command", 514),
            &binding,
            command_id,
            &object!({"tag":"map","entries":{}}),
        )
        .unwrap();
    assert_eq!(
        assets::take_materialization_derivation_probe(command_id),
        1,
        "native handoff derives the physical candidate root exactly once"
    );
    let record = &materialized["record"];
    let id = record["record_id"].as_str().unwrap();
    let payload = &record["payload"];
    assert_eq!(
        payload["result_id"],
        completed["outputs"]["result"]["result"]["record_id"]
    );
    assert_eq!(payload["consumed_result_ids"], object!({}));
    assert_eq!(
        payload["consumed_collections"].as_object().unwrap().len(),
        2
    );
    let proof = &admission["context"]["input_provenance"];
    for name in ["a", "b"] {
        assert_eq!(
            payload["consumed_collections"][name],
            object!({
            "workflow_id":proof[name]["workflow_id"],"run_id":proof[name]["run_id"],
            "producer_task_path":"down","reference":command["arguments"]["input_collections"][name]})
        );
        assert_eq!(
            payload["consumed_collections"][name]["reference"]
                .as_object()
                .unwrap()
                .len(),
            6
        );
    }
    assert_eq!(
        old.materialization_dependencies(id),
        Err(Error("CONTEXT_NOT_AT_CUT"))
    );
    assert_eq!(
        old.materialization_impact(id, None),
        Err(Error("CONTEXT_NOT_AT_CUT"))
    );
    drop(old);
    assets::handoff_controls_check(store, &binding, command_id, record);
    if CASE.with(Cell::get) == Some(Case::ClosedEmpty) {
        // The empty collector fits publication within this writer's original
        // invocation lifetime. The longer nonempty campaigns below keep their
        // direct committed-slot frontier check without changing the profile.
        let coordinate = flow_model::release::AssetCoordinate {
            asset_key_id: key,
            scope: serde_json::from_value(scope).unwrap(),
            partition: None,
        };
        let coordinate_id = coordinate.id(store.profile.limits).unwrap();
        let genesis = state(&store.connection).unwrap()["head_acceptance"]
            .as_str()
            .unwrap()
            .to_owned();
        // This fixture uses construction controls, not an authorized source
        // run. Bind the exact native producer in the policy.
        let member = PublicationMember {
            coordinate,
            producer_rule: ProducerEligibility::Exact {
                allowed_producers: vec![AllowedProducer {
                    asset_definition_id: asset,
                    producer_binding_id: producer,
                }],
            },
        };
        let policy = exact_upstream_tests::activate(store, &owner, 515, &genesis, member);
        let accepted = exact_upstream_tests::publish(store, &owner, 516, &policy, id);
        let reader = Snapshot::open(&path, store.profile).unwrap();
        let graph = reader
            .exact_accepted_upstream(&coordinate_id, &accepted)
            .unwrap();
        assert_eq!(graph["status"], "INCOMPLETE");
        assert_eq!(graph["root_materialization_id"], id);
        assert_eq!(graph["root_node"], 0);
        assert_eq!(graph["nodes"].as_array().unwrap().len(), 1);
        assert_eq!(graph["nodes"][0]["producer_command_id"], command_id);
        let edges = graph["edges"].as_array().unwrap();
        assert_eq!(edges.len(), 2);
        for (name, edge) in ["a", "b"].into_iter().zip(edges) {
            assert_eq!(edge["input_name"], name);
            assert_eq!(edge["status"], "COLLECTION_NOT_TRAVERSED");
            assert_eq!(edge["upstream_node"], Value::Null);
            assert_eq!(edge["proof"], proof[name]);
        }
        assert_eq!(reader.connection.total_changes(), 0);
        exact_upstream_tests::operator_reads(&path, &[(&coordinate_id, &accepted, Ok(&graph))]);
    }
    expansion_families::encoding_controls::check(store, initial, "down");
    let reuse_image = image(&store.connection);
    let reuse_header = fs::read(store.root.path("format.json")).unwrap();
    data_inputs::preflight_reuse_controls::check(store, command, initial);
    data_inputs::preflight_reuse_controls::check_private(store, command, initial);
    assert_eq!(image(&store.connection), reuse_image);
    assert_eq!(
        fs::read(store.root.path("format.json")).unwrap(),
        reuse_header
    );
    expansion_children::allocation_encoding_controls::check(store, initial, "down");
    runtime_admissions::command_encoding_controls::check(store, initial, "down");

    // The fixture installs exactly one captured UTF-8 source file. Temporarily
    // hold it aside (never delete it) to make passive source-free inspection an
    // actual witness, rather than infer it from a reader's API signature.
    let sources: Vec<_> = fs::read_dir(&path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("source-")
                && path
                    .extension()
                    .is_some_and(|extension| extension == "utf8")
        })
        .collect();
    assert_eq!(sources.len(), 1);
    struct HeldSource {
        original: std::path::PathBuf,
        held: std::path::PathBuf,
    }
    impl Drop for HeldSource {
        fn drop(&mut self) {
            fs::rename(&self.held, &self.original).expect("restore test-owned captured source");
        }
    }
    let held_source = HeldSource {
        original: sources[0].clone(),
        held: sources[0].with_extension("utf8.asset-controls-held"),
    };
    assert!(!held_source.held.exists());
    fs::rename(&held_source.original, &held_source.held).unwrap();
    assert!(!held_source.original.exists());
    let snapshot = Snapshot::open(&path, store.profile).unwrap();
    let before = image(&store.connection);
    let header = fs::read(store.root.path("format.json")).unwrap();
    assets::take_collection_consumption_probe();
    data_inputs::take_collection_comparison_probe();
    collection_inputs::take_projection_probe();
    let dependencies = snapshot.materialization_dependencies(id).unwrap();
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        2,
        "All compares a/b once"
    );
    assert_eq!(collection_inputs::take_projection_probe(), (0, 0));
    assert_eq!(
        assets::take_collection_consumption_probe(),
        2,
        "All constructs only the native root a/b wrappers"
    );
    assert_eq!(dependencies["native_checks"], "NOT_RUN");
    assert_eq!(dependencies["publication"], "NOT_PUBLISHED");
    assert_eq!(dependencies["inputs"].as_object().unwrap().len(), 2);
    for name in ["a", "b"] {
        assert_eq!(dependencies["inputs"][name]["kind"], "COLLECTION");
        assert_eq!(dependencies["inputs"][name]["proof"], proof[name]);
        assert!(
            dependencies["inputs"][name]["proof"]
                .get("members")
                .is_none()
        );
        assert_eq!(
            dependencies["inputs"][name]["producer_partition"],
            Value::Null
        );
    }
    let operation =
        read_operation::Operation::begin(&snapshot.connection, store.profile, Instant::now())
            .unwrap();
    assets::take_collection_consumption_probe();
    data_inputs::take_collection_comparison_probe();
    collection_inputs::take_projection_probe();
    let identity = snapshot.observed_materialization_identity(id).unwrap();
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        4,
        "public Identity retains two unchanged validation calls, each comparing a/b once"
    );
    assert_eq!(collection_inputs::take_projection_probe(), (0, 0));
    assert_eq!(
        assets::take_collection_consumption_probe(),
        2,
        "Identity constructs only the native root a/b wrappers"
    );
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(identity["producer_command_id"], command_id);
    assert_eq!(identity["result_id"], payload["result_id"]);
    assert_eq!(identity["inputs"], object!({}));
    drop(snapshot);
    let operation =
        read_operation::Operation::begin(&store.connection, store.profile, Instant::now()).unwrap();
    let family = expansion_families::read(&store.connection, store.profile, initial, "down")
        .unwrap()
        .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(
        family["command_id"],
        command["arguments"]["input_collections"]["a"]["producer_command_id"]
    );
    let members = family["outputs"]["result"]["collection"]
        .as_array()
        .unwrap();
    assert_eq!(
        members.len(),
        if matches!(CASE.with(Cell::get), Some(Case::ClosedEmpty)) {
            0
        } else {
            2
        }
    );
    if matches!(
        CASE.with(Cell::get),
        Some(Case::ClosedTwo { same_value: true })
    ) {
        assert_eq!(members[0]["result_id"], members[1]["result_id"]);
        assert_ne!(members[0]["command_id"], members[1]["command_id"]);
    }
    // Independent setup oracle: actual immutable admission rows, outside every
    // measured public query. No successor token API or task-key helper is used.
    let mut expected_command_keys = Vec::new();
    for member in members {
        let source = member["command_id"].as_str().unwrap();
        let (bytes, row_digest): (Vec<u8>, String) = store
            .connection
            .query_row(
                "SELECT body,body_digest FROM runtime_admissions WHERE command_id=?1",
                [source],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(identity::blob_digest(&bytes), row_digest);
        let body = json::parse(&bytes, store.profile.limits).unwrap();
        assert_eq!(body["command_id"], source);
        assert_eq!(body["command"]["command_id"], source);
        let command_bytes = identity::canonical(&body["command"], store.profile.limits).unwrap();
        let command_digest = identity::blob_digest(&command_bytes);
        assert_eq!(body["request_digest"], command_digest);
        let definition_id = body["context"]["definition_id"].as_str().unwrap();
        let key = format!("expansion-task:{definition_id}:{command_digest}");
        expected_command_keys.push(key.clone());
        expected_command_keys.push(key);
    }
    expected_command_keys.sort();
    assert_eq!(expected_command_keys.len(), members.len() * 2);
    if !members.is_empty() {
        assert_eq!(expected_command_keys.len(), 4);
        assert_ne!(expected_command_keys[0], expected_command_keys[2]);
    }
    let mut bounded_member_cases = Vec::new();
    for (ordinal, member) in members.iter().enumerate() {
        // Each independent member probe owns one reader for its initial
        // and repeated query. Preparing another probe does not age it.
        let snapshot = Snapshot::open(&path, store.profile).unwrap();
        let source = member["command_id"].as_str().unwrap();
        collection_inputs::take_preparation_probe();
        assets::take_collection_consumption_probe();
        data_inputs::take_collection_comparison_probe();
        collection_inputs::take_projection_probe();
        expansion_children::take_allocation_reference_encoding_probe();
        expansion_children::take_command_key_probe();
        let impact = snapshot
            .native_output_impact(source, "result", None)
            .unwrap();
        assert_public_command_keys(&expected_command_keys);
        assert_eq!(image(&store.connection), before);
        assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
        assert_eq!(
            expansion_children::take_allocation_reference_encoding_probe(),
            0,
            "whole physical-member query uses borrowed allocation references"
        );
        assert_eq!(
            data_inputs::take_collection_comparison_probe(),
            2,
            "Matching reuses whole-map preflight a/b comparisons"
        );
        assert_eq!(
            collection_inputs::take_projection_probe(),
            (2, 2),
            "one exact physical row per named a/b projection"
        );
        assert_eq!(
            assets::take_collection_consumption_probe(),
            2,
            "member Matching constructs only the native root a/b wrappers"
        );
        assert_eq!(collection_inputs::take_preparation_probe(), 2);
        assert_eq!(impact["producer_command_id"], source);
        assert_eq!(impact["output_name"], "result");
        assert_eq!(impact["result_id"], member["result_id"]);
        assert_eq!(impact["native_checks"], "NOT_RUN");
        assert_eq!(impact["publication"], "NOT_PUBLISHED");
        let edges = impact["consumers"].as_array().unwrap();
        assert_eq!(edges.len(), 2);
        for (edge, name) in edges.iter().zip(["a", "b"]) {
            assert_eq!(edge["materialization_id"], id);
            assert_eq!(edge["input_name"], name);
            let mut flat = edge["proof"].clone();
            let matched = flat.as_object_mut().unwrap().remove("members").unwrap();
            assert_eq!(flat, proof[name]);
            assert_eq!(flat["output_name"], "result");
            assert_eq!(matched.as_array().unwrap().len(), 1);
            assert_eq!(matched[0]["command_id"], source);
            assert_eq!(matched[0]["producer_task_path"], impact["task_path"]);
            assert_eq!(matched[0]["result_id"], member["result_id"]);
            assert_eq!(matched[0]["ordinal"], ordinal.to_string());
            assert_eq!(matched[0]["key"], ["zeta", "alpha"][ordinal]);
        }
        // A second complete public invocation owns a new cold operation. Keep
        // its whole DATA and full-key multiset equal, not just a digest suffix.
        expansion_children::take_command_key_probe();
        let repeated = snapshot
            .native_output_impact(source, "result", None)
            .unwrap();
        assert_public_command_keys(&expected_command_keys);
        assert_eq!(repeated, impact);
        assert_eq!(image(&store.connection), before);
        assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
        bounded_member_cases.push((source.to_owned(), impact));
    }
    // This genuine collector output is not a physical family member. Even an
    // empty result must authenticate both root bindings before filtering.
    let snapshot = Snapshot::open(&path, store.profile).unwrap();
    collection_inputs::take_preparation_probe();
    assets::take_collection_consumption_probe();
    data_inputs::take_collection_comparison_probe();
    collection_inputs::take_projection_probe();
    expansion_children::take_command_key_probe();
    let self_impact = snapshot
        .native_output_impact(command_id, "result", None)
        .unwrap();
    assert_public_command_keys(&expected_command_keys);
    assert_eq!(image(&store.connection), before);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        2,
        "self nonmatch validates both names, even empty families"
    );
    assert_eq!(
        collection_inputs::take_projection_probe(),
        (2, 0),
        "nonmatch copies no member response"
    );
    assert_eq!(
        assets::take_collection_consumption_probe(),
        2,
        "self nonmatch constructs only the native root a/b wrappers"
    );
    assert_eq!(collection_inputs::take_preparation_probe(), 2);
    assert_eq!(self_impact["consumers"], object!([]));
    expansion_children::take_command_key_probe();
    let repeated_self_impact = snapshot
        .native_output_impact(command_id, "result", None)
        .unwrap();
    assert_public_command_keys(&expected_command_keys);
    assert_eq!(repeated_self_impact, self_impact);
    assert_eq!(image(&store.connection), before);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    bounded_member_cases.push((command_id.to_owned(), self_impact));
    assert_eq!(
        snapshot.materialization_impact(id, None).unwrap()["consumers"],
        object!([])
    );
    assets::take_collection_consumption_probe();
    data_inputs::take_collection_comparison_probe();
    // This is a new operation, not a new Snapshot lifetime. The self-impact
    // queries and independent assertions age this same reader.
    // Never renew it merely to force a second positive All observation.
    let lifetime = std::time::Duration::from_millis(
        u64::try_from(store.profile.limit("reader_lifetime_ms").unwrap()).unwrap(),
    );
    let changes = snapshot.connection.total_changes();
    let before_age = snapshot.opened_at.elapsed();
    let repeated = snapshot.materialization_dependencies(id);
    let after_age = snapshot.opened_at.elapsed();
    let comparisons = data_inputs::take_collection_comparison_probe();
    let consumptions = assets::take_collection_consumption_probe();
    assert_eq!(snapshot.connection.total_changes(), changes);
    match repeated {
        Ok(repeated) => {
            assert_eq!(repeated, dependencies);
            assert_eq!(comparisons, 2, "repeat All is unchanged");
            assert_eq!(
                consumptions, 2,
                "repeat All still constructs the native root a/b wrappers"
            );
            eprintln!(
                "collector_late_all=LIVE_REPEAT members={} before_ns={} after_ns={} lifetime_ns={} comparisons={} consumptions={}",
                members.len(),
                before_age.as_nanos(),
                after_age.as_nanos(),
                lifetime.as_nanos(),
                comparisons,
                consumptions,
            );
        }
        Err(Error("ARTIFACT_DEADLINE")) => {
            assert!(after_age >= lifetime, "deadline before Snapshot expiry");
            eprintln!(
                "collector_late_all=EXPIRED_NOT_POSITIVE_REPEAT members={} before_ns={} after_ns={} lifetime_ns={} comparisons={} consumptions={}",
                members.len(),
                before_age.as_nanos(),
                after_age.as_nanos(),
                lifetime.as_nanos(),
                comparisons,
                consumptions,
            );
            assert_eq!(image(&store.connection), before);
            assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
            // Expiry closes this reader. A second public invocation cannot
            // replace its original opened_at or obtain a fresh lifetime.
            assert_eq!(
                snapshot.materialization_dependencies(id),
                Err(Error("ARTIFACT_DEADLINE"))
            );
            let expired_comparisons = data_inputs::take_collection_comparison_probe();
            let expired_consumptions = assets::take_collection_consumption_probe();
            assert_eq!(expired_comparisons, 0);
            assert_eq!(expired_consumptions, 0);
            assert_eq!(snapshot.connection.total_changes(), changes);
            eprintln!(
                "collector_expired_same_reader=REFUSED comparisons={} consumptions={}",
                expired_comparisons, expired_consumptions,
            );
        }
        Err(error) => panic!("unexpected late All refusal: {error:?}"),
    }
    assert_eq!(image(&store.connection), before);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    drop(snapshot);
    // Each bounds campaign owns fresh readers. Do not retain the original
    // reader across unrelated campaigns or extend its selected lifetime.
    for (source, impact) in bounded_member_cases {
        retained_member_impact_bounds(store, &path, &source, &impact);
    }
    retained_proof_reader_bounds(store, &path, id, &dependencies);
    retained_admission_fault_controls(
        store,
        &path,
        id,
        command_id,
        proof,
        &dependencies,
        members
            .first()
            .map(|member| member["command_id"].as_str().unwrap()),
    );
    assert!(!held_source.original.exists());
    assert_eq!(image(&store.connection), before);
    assert_eq!(fs::read(store.root.path("format.json")).unwrap(), header);
    drop(held_source);
    assert!(sources[0].exists());

    forged_materialization_controls(store, record);
    if !members.is_empty() {
        let reader = Snapshot::open(&path, store.profile).unwrap();
        assets::exact_upstream::assert_collection_frontier(&reader, &owner, &completed, proof);
    }
    eprintln!(
        "collector_downstream_controls=COMPLETE members={} source_restored=true",
        members.len(),
    );
}

// API-neutral observer: old production can use this exact assertion with its
// actual allocated canonical-entry/full-format probes. Compare complete keys
// FIRST so an old4-vs-required0 failure cannot hide a changed-key regression.
fn assert_public_command_keys(expected: &[String]) {
    let (raw_entries, mut actual) = expansion_children::take_command_key_probe();
    actual.sort();
    assert_eq!(
        actual.as_slice(),
        expected,
        "whole public query full-key multiset"
    );
    assert_eq!(
        raw_entries, 0,
        "whole public query avoids allocated-key re-encoding"
    );
}

// Reopened cold operations and operation-local warm reuse must produce exactly
// the same flat proofs. These are native acceptance fixtures, not worker runs.
fn retained_proof_reader_bounds(
    store: &Store<'_>,
    path: &std::path::Path,
    id: &str,
    expected: &Value,
) {
    let before = image(&store.connection);
    let reader = Snapshot::open(path, store.profile).unwrap();
    assert_eq!(reader.materialization_dependencies(id).unwrap(), *expected);
    let c = &reader.connection;
    let p = store.profile;
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    assert_eq!(reader.materialization_dependencies(id).unwrap(), *expected);
    collection_inputs::take_preparation_probe();
    collection_inputs::take_copy_probe();
    let available = read_operation::remaining_work(c);
    assert_eq!(reader.materialization_dependencies(id).unwrap(), *expected);
    let cost = available - read_operation::remaining_work(c);
    // Both named inputs are still natively prepared by root validation. All
    // renders the retained proof only after that gate, without preparing twice.
    assert_eq!(collection_inputs::take_preparation_probe(), 2);
    assert_eq!(collection_inputs::take_copy_probe(), 0);
    assert!(cost > 0);
    operation.finish(c, Ok(())).unwrap();
    for allowance in [cost, cost - 1, 0] {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        assert_eq!(reader.materialization_dependencies(id).unwrap(), *expected);
        let available = read_operation::remaining_work(c);
        read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
        let result = reader.materialization_dependencies(id);
        if allowance == cost {
            assert_eq!(result.unwrap(), *expected);
            assert_eq!(read_operation::remaining_work(c), 0);
            operation.finish(c, Ok(())).unwrap();
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                reader.materialization_dependencies(id),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(image(&store.connection), before);
    }
    drop(reader);
    let bytes = canonical(expected, p).unwrap().len();
    for allowance in [bytes, bytes - 1] {
        // Only the reply cap is tightened; no profile identity, parser work,
        // document bounds, native proof checks or shipped profile is changed.
        let mut bounded = p.clone();
        bounded.query_bytes = allowance;
        let reader = Snapshot::open(path, &bounded).unwrap();
        let result = reader.materialization_dependencies(id);
        if allowance == bytes {
            assert_eq!(result.unwrap(), *expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(image(&store.connection), before);
    }
    let reopened = Snapshot::open(path, p).unwrap();
    assert_eq!(
        reopened.materialization_dependencies(id).unwrap(),
        *expected
    );
}

// Public Matching path: reopened cold and inherited bounded operations retain
// both named edges (even equal Results), without a second collection prepare.
fn retained_member_impact_bounds(
    store: &Store<'_>,
    path: &std::path::Path,
    source: &str,
    expected: &Value,
) {
    let p = store.profile;
    let before = image(&store.connection);
    let header_path = store.root.path("format.json");
    let header = fs::read(&header_path).unwrap();
    let reader = Snapshot::open(path, p).unwrap();
    let c = &reader.connection;
    collection_inputs::take_preparation_probe();
    data_inputs::take_collection_comparison_probe();
    assert_eq!(
        reader.native_output_impact(source, "result", None).unwrap(),
        *expected
    );
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        2,
        "reopened Matching compares a/b once"
    );
    assert_eq!(
        collection_inputs::take_preparation_probe(),
        2,
        "cold root a/b"
    );
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    collection_inputs::take_preparation_probe();
    data_inputs::take_collection_comparison_probe();
    let available = read_operation::remaining_work(c);
    assert_eq!(
        reader.native_output_impact(source, "result", None).unwrap(),
        *expected
    );
    let cold_cost = available - read_operation::remaining_work(c);
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        2,
        "repeat inherited Matching compares a/b once"
    );
    assert_eq!(
        collection_inputs::take_preparation_probe(),
        2,
        "inherited root a/b"
    );
    assert!(cold_cost > 0);
    operation.finish(c, Ok(())).unwrap();
    for allowance in [cold_cost, cold_cost - 1, 0] {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let available = read_operation::remaining_work(c);
        read_operation::step(c, available.checked_sub(allowance).unwrap()).unwrap();
        let result = reader.native_output_impact(source, "result", None);
        if allowance == cold_cost {
            assert_eq!(result.unwrap(), *expected);
            assert_eq!(read_operation::remaining_work(c), 0);
            operation.finish(c, Ok(())).unwrap();
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                reader.native_output_impact(source, "result", None),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
    }
    // Existing native-phase seam expires the inherited operation, not a new
    // profile or longer/shorter production deadline.
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    read_operation::expire_after_native_phase(c, 1);
    assert_eq!(
        reader.native_output_impact(source, "result", None),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(operation.finish(c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(c.total_changes(), 0);
    drop(reader);
    let bytes = canonical(expected, p).unwrap().len();
    for allowance in [bytes, bytes - 1] {
        let mut bounded = p.clone();
        bounded.query_bytes = allowance;
        let reader = Snapshot::open(path, &bounded).unwrap();
        let result = reader.native_output_impact(source, "result", None);
        if allowance == bytes {
            assert_eq!(result.unwrap(), *expected);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(reader.connection.total_changes(), 0);
    }
    assert_eq!(image(&store.connection), before);
    assert_eq!(fs::read(header_path).unwrap(), header);
}

// Select an actual upstream rows-file completion, independently of collector
// admission. SQL only enumerates candidates; native read authenticates the source.
fn upstream_rows_source(store: &Store<'_>) -> String {
    let c = &store.connection;
    let operation = read_operation::Operation::begin(c, store.profile, Instant::now()).unwrap();
    let ids: Vec<String> = c
        .prepare("SELECT command_id FROM task_completions ORDER BY command_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let sources: Vec<String> = ids
        .into_iter()
        .filter(|id| {
            let completed = task_completions::read(c, store.profile, id)
                .unwrap()
                .unwrap();
            completed["command"]["arguments"]["task_path"] == "up"
                && completed["outputs"]["result"]["presence"] == "PRESENT"
        })
        .collect();
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(sources.len(), 1);
    sources.into_iter().next().unwrap()
}

// SQL below injects NEGATIVE faults into this test-owned genuine fixture only.
// Keep all immutable workflow/Definition/Plan/Run/attempt/segment, launch grants,
// completions, family members and materialization records untouched. Match all
// admission copies and their digests so refusal cannot be a stale-copy/hash test.
fn retained_admission_fault_controls(
    store: &Store<'_>,
    path: &std::path::Path,
    id: &str,
    command_id: &str,
    proof: &Value,
    expected: &Value,
    member_source: Option<&str>,
) {
    let c = &store.connection;
    let p = store.profile;
    let before = image(c);
    let header_path = store.root.path("format.json");
    let header = fs::read(&header_path).unwrap();
    let rows_source = upstream_rows_source(store);
    let reader = Snapshot::open(path, p).unwrap();
    collection_inputs::take_preparation_probe();
    assets::take_collection_consumption_probe();
    data_inputs::take_collection_comparison_probe();
    collection_inputs::take_projection_probe();
    let no_edges = reader
        .native_output_impact(&rows_source, "result", None)
        .unwrap();
    assert_eq!(
        data_inputs::take_collection_comparison_probe(),
        2,
        "upstream nonmatch still validates a/b"
    );
    assert_eq!(collection_inputs::take_projection_probe(), (2, 0));
    assert_eq!(
        assets::take_collection_consumption_probe(),
        2,
        "exact nonmatch constructs only the native root a/b wrappers"
    );
    assert_eq!(no_edges["consumers"], object!([]));
    assert_eq!(
        collection_inputs::take_preparation_probe(),
        2,
        "nonmatch full root"
    );
    drop(reader);
    let (full, sequence): (Vec<u8>, i64) = c
        .query_row(
            "SELECT body,committed_sequence FROM runtime_admissions WHERE command_id=?1",
            [command_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let compact: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |row| row.get(0),
        )
        .unwrap();
    let unmatched = object!({"producer_command_id":event("command", 999),
        "task_path":"unmatched","output_name":"result","result_id":expected["result_id"]});
    for field in [
        "workflow_id",
        "producer_task_path",
        "seal_id",
        "family_digest",
        "output_name",
        "missing_b",
        "missing_run_id",
        "kind",
        "producer_command_id",
        "family_sequence",
        "run_id",
        "extra_name",
        "extra_b_field",
        "null_b",
    ] {
        let mut wrong = proof.clone();
        match field {
            "workflow_id" => wrong["b"][field] = event("command", 999).into(),
            "producer_task_path" => wrong["b"][field] = "up".into(),
            "seal_id" => wrong["b"][field] = format!("expansion:sha256:{}", "0".repeat(64)).into(),
            "family_digest" => wrong["b"][field] = format!("sha256:{}", "0".repeat(64)).into(),
            "output_name" => wrong["b"][field] = "other".into(),
            "missing_b" => {
                wrong.as_object_mut().unwrap().remove("b");
            }
            "missing_run_id" => {
                wrong["b"].as_object_mut().unwrap().remove("run_id");
            }
            "kind" => wrong["b"][field] = "OTHER:1".into(),
            "producer_command_id" => wrong["b"][field] = event("command", 999).into(),
            "family_sequence" => wrong["b"][field] = "999999999".into(),
            "run_id" => wrong["b"][field] = event("run", 999).into(),
            "extra_name" => wrong["extra"] = proof["a"].clone(),
            "extra_b_field" => wrong["b"]["extra"] = Value::Null,
            "null_b" => wrong["b"] = Value::Null,
            _ => unreachable!(),
        }
        assert_eq!(wrong["a"], proof["a"]);
        let alter = |bytes: &[u8]| {
            let mut body = json::parse(bytes, p.limits).unwrap();
            body["context"]["input_provenance"] = wrong.clone();
            canonical(&body, p).unwrap()
        };
        replace_admission_fault_copies(c, command_id, sequence, &alter(&full), &alter(&compact));
        let fault_image = image(c);
        // Independent operations prevent a previously authenticated admission
        // memo from masking the fault. Require load and completion to succeed:
        // the intended refusal is the root's full DATA proof comparison.
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let loaded = runtime_admissions::load(c, p, command_id)
            .map(|body| body.map(|body| body["context"]["input_provenance"].clone()));
        let loaded = operation.finish(c, loaded);
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let completed = task_completions::read(c, p, command_id).map(|body| body.is_some());
        let completed = operation.finish(c, completed);
        let reader = Snapshot::open(path, p).unwrap();
        collection_inputs::take_preparation_probe();
        let all = reader.materialization_dependencies(id);
        let root_preparations = collection_inputs::take_preparation_probe();
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        let identity = reader.observed_materialization_identity(id);
        let identity = operation.finish(&reader.connection, identity);
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        collection_inputs::take_projection_probe();
        let matching = reader.observed_dependencies_matching(id, Some(&unmatched));
        let matching = operation.finish(&reader.connection, matching);
        let matching_projection = collection_inputs::take_projection_probe();
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        let unfiltered = reader.observed_dependencies_matching(id, None);
        let unfiltered = operation.finish(&reader.connection, unfiltered);
        // Real physical members reach the Matching branch on the nonempty
        // fixtures. An early matching a must not hide the later corrupt b.
        collection_inputs::take_projection_probe();
        let public_matching =
            member_source.map(|source| reader.native_output_impact(source, "result", None));
        let public_matching_projection = collection_inputs::take_projection_probe();
        collection_inputs::take_preparation_probe();
        collection_inputs::take_projection_probe();
        let public_nonmatch = reader.native_output_impact(&rows_source, "result", None);
        let public_nonmatch_projection = collection_inputs::take_projection_probe();
        let public_preparations = collection_inputs::take_preparation_probe();
        let read_only = reader.connection.total_changes() == 0 && image(c) == fault_image;
        drop(reader);
        // Restore exact original bytes before checking the fault outcomes. No
        // SQL-fabricated admission is ever used as a positive authority witness.
        replace_admission_fault_copies(c, command_id, sequence, &full, &compact);
        assert_eq!(image(c), before, "restore {field}");
        assert_eq!(loaded.unwrap().unwrap(), wrong, "admission gate {field}");
        assert_eq!(completed, Ok(true), "completion gate {field}");
        assert_eq!(root_preparations, 2, "root prepared a and late b {field}");
        assert_eq!(
            matching_projection,
            (0, 0),
            "preflight refuses before projection {field}"
        );
        assert_eq!(
            public_matching_projection,
            (0, 0),
            "physical match cannot project before complete preflight {field}"
        );
        assert_eq!(
            public_nonmatch_projection,
            (0, 0),
            "nonmatch cannot project before complete preflight {field}"
        );
        assert_eq!(
            public_preparations, 2,
            "public nonmatch reached root a/b {field}"
        );
        assert_eq!(
            public_nonmatch,
            Err(Error("PERMIT_BINDING_MISMATCH")),
            "public nonmatch {field}"
        );
        assert_eq!(all, Err(Error("PERMIT_BINDING_MISMATCH")), "all {field}");
        assert_eq!(
            identity,
            Err(Error("PERMIT_BINDING_MISMATCH")),
            "identity {field}"
        );
        assert_eq!(
            matching,
            Err(Error("PERMIT_BINDING_MISMATCH")),
            "unmatched {field}"
        );
        assert_eq!(
            unfiltered,
            Err(Error("PERMIT_BINDING_MISMATCH")),
            "None selector still validates the full root {field}"
        );
        if let Some(result) = public_matching {
            assert_eq!(
                result,
                Err(Error("PERMIT_BINDING_MISMATCH")),
                "matching a cannot hide late b {field}"
            );
        }
        assert!(read_only, "passive refusal {field}");
        assert_eq!(
            fs::read(&header_path).unwrap(),
            header,
            "passive header {field}"
        );
        let reader = Snapshot::open(path, p).unwrap();
        assert_eq!(reader.materialization_dependencies(id).unwrap(), *expected);
        assert_eq!(
            reader
                .native_output_impact(&rows_source, "result", None)
                .unwrap(),
            no_edges
        );
    }
}

fn replace_admission_fault_copies(
    c: &Connection,
    command_id: &str,
    sequence: i64,
    full: &[u8],
    compact: &[u8],
) {
    c.execute_batch("SAVEPOINT asset_admission_fault").unwrap();
    let full_digest = identity::blob_digest(full);
    let compact_digest = identity::blob_digest(compact);
    assert_eq!(
        c.execute(
            "UPDATE runtime_admissions SET body=?1,body_digest=?2 WHERE command_id=?3",
            params![full, full_digest, command_id],
        )
        .unwrap(),
        1
    );
    assert_eq!(c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3 AND kind='TASK_ADMITTED'",
        params![compact, &compact_digest, sequence],
    ).unwrap(), 1);
    assert_eq!(c.execute(
        "UPDATE intents SET receipt_body=?1,receipt_digest=?2 WHERE intent_id=?3 AND operation='admit_task'",
        params![compact, &compact_digest, command_id],
    ).unwrap(), 1);
    assert_eq!(c.execute(
        "UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE entity_key=?3 AND valid_from=?4 AND projection_name='metadata' AND projection_version='1'",
        params![compact, &compact_digest, command_id, sequence],
    ).unwrap(), 1);
    // Release the outermost savepoint so a new read-only connection sees the
    // fault, rather than accidentally testing an old SQLite snapshot.
    c.execute_batch("RELEASE asset_admission_fault").unwrap();
}

fn forged_materialization_controls(store: &mut Store<'_>, genuine: &Value) {
    let owner = store.stamp();
    // Positive direct registration with identical native provenance proves all
    // earlier registry/reference/completion gates are reachable without SQL.
    store
        .register_asset_record(&owner, &event("command", 520), genuine)
        .unwrap();
    for (index, field) in [
        "workflow_id",
        "run_id",
        "producer_task_path",
        "seal_id",
        "output_name",
        "family_digest",
        "family_sequence",
        "missing_map",
        "cross_map",
        "missing_field",
        "extra_field",
    ]
    .into_iter()
    .enumerate()
    {
        let mut forged = genuine.clone();
        let collection = &mut forged["payload"]["consumed_collections"]["b"];
        match field {
            "workflow_id" => collection[field] = event("command", 999).into(),
            "run_id" => collection[field] = event("run", 999).into(),
            "producer_task_path" => collection[field] = "up".into(),
            "seal_id" => {
                collection["reference"][field] =
                    format!("expansion:sha256:{}", "0".repeat(64)).into()
            }
            "output_name" => collection["reference"][field] = "other".into(),
            "family_digest" => {
                collection["reference"][field] = format!("sha256:{}", "0".repeat(64)).into()
            }
            "family_sequence" => {
                let sequence = collection["reference"][field]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                collection["reference"][field] = (sequence + 1).to_string().into();
            }
            "missing_map" => {
                forged["payload"]["consumed_collections"]
                    .as_object_mut()
                    .unwrap()
                    .remove("b");
            }
            "cross_map" => {
                forged["payload"]["consumed_result_ids"]["b"] =
                    genuine["payload"]["result_id"].clone();
            }
            "missing_field" => {
                collection.as_object_mut().unwrap().remove("run_id");
            }
            _ => collection["extra"] = "not-authority".into(),
        }
        forged["record_id"] =
            identity::content_id("materialization", &forged["payload"], store.profile.limits)
                .unwrap()
                .into();
        let before = image(&store.connection);
        let result = store.register_asset_record(&owner, &event("command", 530 + index), &forged);
        let expected = match field {
            "missing_field" | "extra_field" => "INVALID_ASSET_RECORD",
            "cross_map" => "DUPLICATE_ASSET_INPUT",
            _ => "MATERIALIZATION_PROVENANCE_MISMATCH",
        };
        assert_eq!(result.err(), Some(Error(expected)), "{field}");
        assert_eq!(image(&store.connection), before, "{field}");
    }
}
