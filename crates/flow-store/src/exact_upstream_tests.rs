//! Genuine native admissions, output commits and publication acceptance;
//! process/worker messages are controller-synthetic, like the parent fixture.
use super::*;
use flow_model::{
    publication_policy::{self, PublicationMember, PublicationMode, PublicationPolicy},
    release::AssetCoordinate,
};
use std::{
    collections::BTreeMap,
    path::Path,
    process::{Command, Output},
};

pub(super) const SOURCE: &[u8] = b"def up(context): return 7\ndef mid(context): return 7\n\
def left(context): return 7\ndef right(context): return 7\ndef down(context): return 7\n";

const TASKS: [(usize, &str, &str); 5] = [
    (10, "up", "seed_value"),
    (20, "mid", "mid_value"),
    (30, "left", "left_value"),
    (40, "right", "right_value"),
    (50, "down", "result"),
];
const DATA: [(&str, &str, &str); 5] = [
    ("mid", "seed", "up"),
    ("left", "base", "mid"),
    ("right", "shared", "mid"),
    ("down", "lhs", "left"),
    ("down", "rhs", "right"),
];
const LATER_PORT: &str = "result_later";

fn port(path: &str) -> &str {
    TASKS.iter().find(|(_, task, _)| *task == path).unwrap().2
}

pub(super) fn activate(
    store: &mut Store<'_>,
    owner: &OwnerStamp,
    n: usize,
    genesis: &str,
    member: PublicationMember,
) -> String {
    let policy = PublicationPolicy {
        kind: publication_policy::KIND.to_owned(),
        revision: "1".to_owned(),
        mode: PublicationMode::NativeJsonResults,
        members: vec![member],
        requirements: vec![],
        release_groups: vec![],
    };
    let receipt = store
        .activate_publication_policy(owner, &event("command", n), genesis, &policy)
        .unwrap();
    receipt["event_id"].as_str().unwrap().to_owned()
}

pub(super) fn publish(
    store: &mut Store<'_>,
    owner: &OwnerStamp,
    n: usize,
    parent: &str,
    materialization: &str,
) -> String {
    let candidate = store
        .prepare_publication(
            owner,
            &event("command", n),
            parent,
            &[materialization.to_owned()],
            &[],
        )
        .unwrap();
    let accepted = store
        .accept_publication(
            owner,
            &event("command", n + 1),
            candidate["candidate_id"].as_str().unwrap(),
        )
        .unwrap();
    accepted["event_id"].as_str().unwrap().to_owned()
}

fn cli(path: &Path, binary: &Path, args: &[&str], candidate: bool, profile: &str) -> Command {
    let profile = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../profiles/candidates")
        .join(profile);
    let mut process = Command::new(binary);
    process
        .env_clear()
        .args(args)
        .arg("--workspace")
        .arg(path)
        .arg("--profile")
        .arg(profile);
    if candidate {
        process.arg("--candidate-profile");
    }
    process
}

fn read_only(path: &Path, process: &mut Command) -> Output {
    fn digests(dir: &Path) -> BTreeMap<std::path::PathBuf, String> {
        fn visit(dir: &Path, files: &mut BTreeMap<std::path::PathBuf, String>) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    visit(&entry.path(), files);
                } else if entry.file_name() != "metadata.sqlite-shm" {
                    // SQLite may update ephemeral WAL reader bookkeeping in
                    // -shm. The database, WAL, and workspace data must not change.
                    files.insert(
                        entry.path(),
                        identity::blob_digest(&fs::read(entry.path()).unwrap()),
                    );
                }
            }
        }
        let mut files = BTreeMap::new();
        visit(dir, &mut files);
        files
    }

    let before = digests(path);
    assert!(before.contains_key(&path.join("metadata.sqlite")));
    let output = process.output().unwrap();
    assert_eq!(digests(path), before);
    output
}

const DIAMOND_PROFILE: &str = "builder-linux-dx008.json";

fn check_raw(output: Output, expected: Result<&Value, Error>) {
    match expected {
        Ok(graph) => {
            assert!(output.status.success(), "{output:?}");
            assert!(output.stderr.is_empty(), "{output:?}");
            assert_eq!(output.stdout, format!("{graph}\n").as_bytes());
        }
        Err(error) => {
            assert!(!output.status.success(), "{output:?}");
            assert!(output.stdout.is_empty(), "{output:?}");
            assert_eq!(output.stderr, format!("{}\n", error.0).as_bytes());
        }
    }
}

// Use the actual feature-built flow, not an alternate child test entry point.
// A plain library test still exercises the same query without the subprocess.
pub(super) fn operator_reads(path: &Path, queries: &[(&str, &str, Result<&Value, Error>)]) {
    let Some(binary) = std::env::var_os("RF_EXACT_UPSTREAM_FLOW") else {
        return;
    };
    for (coordinate, acceptance, expected) in queries {
        let args = ["asset", "exact-upstream", coordinate, "--at", acceptance];
        let mut process = cli(path, Path::new(&binary), &args, true, DIAMOND_PROFILE);
        check_raw(read_only(path, &mut process), *expected);
    }
    eprintln!("exact_upstream_operator_processes={}", queries.len());
}

fn operator_controls(
    path: &Path,
    coordinate: &str,
    acceptance: &str,
    work: usize,
    graph: &Value,
    direct: &Value,
) {
    let Some(binary) = std::env::var_os("RF_EXACT_UPSTREAM_FLOW") else {
        return;
    };
    let binary = Path::new(&binary);
    let args = ["asset", "exact-upstream", coordinate, "--at", acceptance];
    let exact = |limit: usize| {
        let mut process = cli(path, binary, &args, true, DIAMOND_PROFILE);
        process.args(["--work-limit", &limit.to_string()]);
        process
    };
    check_raw(read_only(path, &mut exact(work)), Ok(graph));
    check_raw(
        read_only(path, &mut exact(work - 1)),
        Err(Error("RESOURCE_LIMIT")),
    );
    let hard_work = flow_model::profile::parse(TASK_CANDIDATE_PROFILE, true)
        .unwrap()
        .limit("parser_work")
        .unwrap();
    check_raw(
        read_only(path, &mut exact(hard_work + 1)),
        Err(Error("RESOURCE_LIMIT")),
    );
    for (limit, code) in [(work, None), (work - 1, Some("RESOURCE_LIMIT"))] {
        let output = read_only(path, exact(limit).arg("--json"));
        assert_eq!(output.status.success(), code.is_none(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        let envelope: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(envelope["operation"], "asset");
        assert_eq!(
            envelope["outcomes"],
            flow_model::command::no_domain_outcomes()
        );
        if let Some(code) = code {
            assert_eq!(envelope["error"]["code"], code);
            assert!(envelope["data"].is_null(), "{envelope}");
        } else {
            assert!(envelope["error"].is_null(), "{envelope}");
            assert_eq!(envelope["data"], *graph);
        }
    }
    for invalid in [
        &args[..2], // no coordinate
        &args[..3], // no acceptance
        &args[..4], // missing --at value
        &["asset", "exact-upstream", coordinate, "--head", acceptance],
    ] {
        let mut process = cli(path, binary, invalid, true, DIAMOND_PROFILE);
        check_raw(
            read_only(path, &mut process),
            Err(Error("INVALID_ARGUMENTS")),
        );
    }
    for (candidate, profile, error) in [
        (false, DIAMOND_PROFILE, "UNSUPPORTED_PROFILE"),
        (true, "builder-linux.json", "PROFILE_CONFLICT"),
    ] {
        let mut process = cli(path, binary, &args, candidate, profile);
        check_raw(read_only(path, &mut process), Err(Error(error)));
    }
    let asset = direct["materialization_id"].as_str().unwrap();
    let direct_args = ["asset", "dependencies", asset];
    let mut enabled = cli(path, binary, &direct_args, true, DIAMOND_PROFILE);
    check_raw(read_only(path, &mut enabled), Ok(direct));
    let default = std::env::var_os("RF_EXACT_UPSTREAM_DEFAULT_FLOW")
        .expect("pair the feature reader with the default build");
    for (args, expected) in [
        (&args[..], Err(Error("INVALID_ARGUMENTS"))),
        (&direct_args[..], Ok(direct)),
    ] {
        let mut process = cli(path, Path::new(&default), args, true, DIAMOND_PROFILE);
        check_raw(read_only(path, &mut process), expected);
    }
}

pub(super) fn define(
    definition: &mut Value,
    p: &OperationalProfile,
    factory: impl Fn(&str, Value) -> Value,
) {
    let mut tasks = BTreeMap::new();
    let mut edges = Vec::new();
    for (_, task, output) in TASKS {
        let mut bindings = serde_json::Map::new();
        for (_, name, from) in DATA.iter().filter(|(to, _, _)| *to == task) {
            bindings.insert(
                (*name).to_owned(),
                object!({"kind":"output","task_path":from,"output_name":port(from)}),
            );
            edges.push(object!({
                "from_task":from,"to_task":task,"kind":"DATA","input_name":name,"output_name":port(from),
            }));
        }
        let mut spec = factory(task, bindings.into());
        spec["outputs"][0]["name"] = output.into();
        if task == "down" {
            let mut sibling = spec["outputs"][0].clone();
            sibling["name"] = LATER_PORT.into();
            spec["outputs"].as_array_mut().unwrap().push(sibling);
        }
        tasks.insert(task, spec);
    }
    definition["payload"]["tasks"] = Value::Array(tasks.into_values().collect());
    definition["payload"]["edges"] = edges.into();
    definition["record_id"] = identity::content_id("definition", &definition["payload"], p.limits)
        .unwrap()
        .into();
}

#[test]
fn exact_accepted_upstream_lineage() {
    genuine_fixture_with_lineage(
        FixtureSettings {
            pure: false,
            value_len: 0,
            file_completion_abort: None,
            mapped: false,
            diagnostic_budget: None,
            completion_scope: false,
            task_candidate: true,
            cancellation_controls: false,
            sealing: false,
            guard_measurement: false,
            discovery: None,
            discovery_inputs: &[],
        },
        TASK_CANDIDATE_PROFILE,
        None,
        None,
        true,
    );
}

pub(super) fn exercise(
    mut store: Store<'_>,
    source: &Value,
    definition: &Value,
    selection: Selection<'_>,
    bootstrap: &[u8],
    path: &Path,
) {
    let p = store.profile;
    let owner = store.stamp();
    let workflow = store.source_workflow_request(source).unwrap();
    let workflow_id = workflow["command_id"].as_str().unwrap();
    let run = event("run", 9);
    let children: BTreeMap<_, _> = TASKS
        .iter()
        .map(|(n, task, _)| (*task, event("command", *n)))
        .collect();
    store
        .begin_workflow(&workflow, &run, &object!(children))
        .unwrap();
    let mut results: BTreeMap<&str, Value> = BTreeMap::new();
    for (n, task, output) in TASKS {
        let mut command = object!({"schema_version":1,"command_id":children[task],"workspace":workflow["workspace"],"operation":"run",
            "arguments":{"construction_id":workflow["arguments"]["construction_id"],"construction_request_digest":workflow["arguments"]["construction_request_digest"],
                "task_path":task,"workflow_id":workflow_id},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        let inputs: BTreeMap<_, _> = DATA
            .iter()
            .filter(|(to, _, _)| *to == task)
            .map(|(_, name, from)| (*name, &results[from]))
            .collect();
        if !inputs.is_empty() {
            command["arguments"]["input_results"] = object!(inputs);
        }
        let binding = Binding {
            channel_id: event("channel", n),
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: run.clone(),
            attempt_id: event("attempt", n),
            segment_id: event("segment", n),
            task_path: task.into(),
        };
        let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],"cwd":path.to_str().unwrap(),"environment":{},
            "bootstrap":{"interpreter_digest":selection.interpreter_digest,"source_digest":identity::blob_digest(bootstrap),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,
                "attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":p.profile_id}});
        let admitted = store
            .admit_construction_task(
                &owner,
                AdmissionSpec {
                    command: &command,
                    selection: Selection { ..selection },
                    binding: &binding,
                    launch_intent_id: &event("command", n + 1),
                    spawn_request: &spawn,
                },
            )
            .unwrap();
        let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
        let process = object!({"pid":n.to_string(),"start_ticks":"567","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
        store
            .register_admitted_process(&admitted, &launch, &process)
            .unwrap();
        drop(store.permit_launch(&launch).unwrap());
        store
            .task_execution_permit(&admitted)
            .unwrap()
            .authorize(&binding, &process)
            .unwrap();
        let exit = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let mut proposal = completion(&binding, object!({"tag":"int","decimal":"7"}), p);
        let slots = proposal["payload"]["entries"]["output_slots"]["items"]
            .as_array_mut()
            .unwrap();
        slots[0]["entries"]["output_name"]["value"] = output.into();
        if task == "down" {
            let mut sibling = slots[0].clone();
            sibling["entries"]["output_name"]["value"] = LATER_PORT.into();
            slots.push(sibling);
        }
        let committed = store
            .commit_task_completion(&admitted, &proposal, &exit)
            .unwrap();
        results.insert(task, object!({"producer_command_id":children[task],"output_name":output,"result_id":committed["outputs"][output]["result"]["record_id"]}));
    }
    store.finish_workflow(workflow_id).unwrap();
    store
        .finish_source_command(source["command_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(results["left"]["result_id"], results["right"]["result_id"]);
    let scope = object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
    let key = asset_record(
        &mut store,
        &owner,
        60,
        "asset_key",
        object!({"namespace":"fixture","path":["lineage"]}),
    );
    let finish = asset_record(
        &mut store,
        &owner,
        61,
        "asset_definition",
        object!({
            "asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":null,
            "inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"],
        }),
    );
    let mut slots: Vec<_> = TASKS
        .iter()
        .map(|(_, task, output)| (*task, *output))
        .chain(std::iter::once(("down", LATER_PORT)))
        .collect();
    slots.sort_unstable();
    let paths: std::collections::BTreeSet<_> = slots.iter().map(|(task, _)| *task).collect();
    let footprint: Vec<_> = slots
        .into_iter()
        .map(|(task, output)| object!({"task_path":task,"output_name":output}))
        .collect();
    let make_binding = |store: &mut Store<'_>, n, output| {
        let producer = asset_record(
            store,
            &owner,
            n,
            "producer_binding",
            object!({
                "producer_name":"fixture","definition_id":definition["record_id"],"environment_id":definition["payload"]["tasks"][0]["implementation"]["environment_id"],
                "scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":finish,"output":{"task_path":"down","output_name":output}}],
                "subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":paths,
                "execution_footprint":footprint,"effect_scope_ids":[],"unscoped_effects":true,
            }),
        );
        asset_record(
            store,
            &owner,
            n + 1,
            "asset_binding",
            object!({
                "asset_key_id":key,"asset_definition_id":finish,"scope":scope,"partition":null,
                "target":{"kind":"PRODUCED","producer_binding_id":producer,"output":{"task_path":"down","output_name":output}},
            }),
        )
    };
    let binding = make_binding(&mut store, 62, "result");
    let later_binding = make_binding(&mut store, 71, LATER_PORT);
    let coordinate = AssetCoordinate {
        asset_key_id: key,
        scope: serde_json::from_value(scope).unwrap(),
        partition: None,
    };
    let id = coordinate.id(p.limits).unwrap();
    let genesis = state(&store.connection).unwrap()["head_acceptance"]
        .as_str()
        .unwrap()
        .to_owned();
    let materialize = |store: &mut Store<'_>, n, binding: &str| {
        let got = store
            .record_asset_materialization(
                &owner,
                &event("command", n),
                binding,
                &children["down"],
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        got["record"]["record_id"].as_str().unwrap().to_owned()
    };
    let first_materialization = materialize(&mut store, 64, &binding);
    let activated = activate(
        &mut store,
        &owner,
        65,
        &genesis,
        PublicationMember::native_source_runs(coordinate),
    );
    let first = publish(&mut store, &owner, 66, &activated, &first_materialization);
    let snapshot = Snapshot::open(path, p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let inspect = || snapshot.exact_accepted_upstream(&id, &first);
    let operation = snapshot.read_operation().unwrap();
    let start = read_operation::remaining_work(&snapshot.connection);
    let graph = inspect().unwrap();
    let work = start - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(graph["status"], "COMPLETE_NATIVE_DATA");
    assert_eq!(graph["root_materialization_id"], first_materialization);
    assert_eq!(graph["root_node"], 0);
    assert_eq!(graph["nodes"][0]["output_name"], "result");
    let nodes = graph["nodes"].as_array().unwrap();
    let edges = graph["edges"].as_array().unwrap();
    assert_eq!(nodes.len(), TASKS.len());
    assert_eq!(edges.len(), DATA.len());
    for (to, name, from) in DATA {
        let (index, _) = nodes
            .iter()
            .enumerate()
            .find(|(_, node)| node["task_path"] == to)
            .unwrap();
        let edge = edges
            .iter()
            .find(|edge| edge["consumer_node"] == index && edge["input_name"] == name)
            .unwrap();
        assert_eq!(edge["status"], "EXACT_NATIVE_OUTPUT");
        let target = &nodes[edge["upstream_node"].as_u64().unwrap() as usize];
        assert_eq!(target["task_path"], from);
        assert_eq!(target["output_name"], port(from));
        let (n, _, _) = TASKS.iter().find(|(_, task, _)| *task == from).unwrap();
        assert_eq!(target["producer_command_id"], event("command", *n));
        assert_eq!(target["producer_attempt_id"], event("attempt", *n));
        for field in ["producer_command_id", "producer_attempt_id", "result_id"] {
            assert_eq!(edge["proof"][field], target[field]);
        }
        assert_eq!(edge["proof"]["producer_output_name"], target["output_name"]);
    }
    let direct = snapshot
        .materialization_dependencies(&first_materialization)
        .unwrap();
    assert_eq!(direct["scope"], "DIRECT_OBSERVED_DATA_INPUTS");
    assert_eq!(direct["inputs"].as_object().unwrap().len(), 2);
    assert!(direct.get("nodes").is_none());
    for edge in edges.iter().filter(|edge| edge["consumer_node"] == 0) {
        assert_eq!(
            edge["proof"],
            direct["inputs"][edge["input_name"].as_str().unwrap()]["proof"]
        );
    }
    let no_binding = snapshot.exact_accepted_upstream(&id, &genesis).unwrap();
    assert_eq!(no_binding["status"], "NO_ACCEPTED_BINDING");
    assert_eq!(no_binding["root_node"], Value::Null);
    let unknown = event("acceptance", 999);
    let invalid = [
        (
            "not-a-coordinate",
            first.as_str(),
            Error("PUBLICATION_SELECTOR"),
        ),
        (id.as_str(), "current", Error("PUBLICATION_SELECTOR")),
        (
            id.as_str(),
            unknown.as_str(),
            Error("PUBLICATION_ACCEPTANCE_NOT_FOUND"),
        ),
    ];
    for (coordinate, acceptance, error) in invalid {
        assert_eq!(
            snapshot.exact_accepted_upstream(coordinate, acceptance),
            Err(error)
        );
    }
    for allowed in [work, work - 1] {
        let operation = snapshot.read_operation().unwrap();
        read_operation::step(&snapshot.connection, start - allowed).unwrap();
        let result = inspect();
        if allowed == work {
            assert_eq!(read_operation::remaining_work(&snapshot.connection), 0);
            assert_eq!(
                operation.finish(&snapshot.connection, result).unwrap(),
                graph
            );
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    assert_eq!(snapshot.connection.total_changes(), 0);
    drop(snapshot);

    let mut queries = vec![
        (id.as_str(), first.as_str(), Ok(&graph)),
        (id.as_str(), genesis.as_str(), Ok(&no_binding)),
    ];
    queries.extend(
        invalid.map(|(coordinate, acceptance, error)| (coordinate, acceptance, Err(error))),
    );
    operator_reads(path, &queries);

    // Process launches and file hashing are not part of the cut-isolation
    // query. Give that control a fresh lifetime at the same pre-successor cut.
    let snapshot = Snapshot::open(path, p).unwrap();
    let later_materialization = materialize(&mut store, 68, &later_binding);
    assert_ne!(first_materialization, later_materialization);
    let later = publish(&mut store, &owner, 69, &first, &later_materialization);
    let after_publication = state(&snapshot.connection).unwrap();
    assert_ne!(after_publication, before);
    assert_eq!(
        snapshot.exact_accepted_upstream(&id, &first).unwrap(),
        graph
    );
    assert_eq!(
        snapshot.exact_accepted_upstream(&id, &later),
        Err(Error("CONTEXT_NOT_AT_CUT"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), after_publication);
    assert_eq!(snapshot.connection.total_changes(), 0);
    drop(store);
    let fresh = Snapshot::open(path, p).unwrap();
    let current = fresh.exact_accepted_upstream(&id, &later).unwrap();
    assert_eq!(current["root_materialization_id"], later_materialization);
    assert_eq!(current["nodes"][0]["output_name"], LATER_PORT);
    for field in ["producer_command_id", "producer_attempt_id", "result_id"] {
        assert_eq!(current["nodes"][0][field], graph["nodes"][0][field]);
    }
    let operation = fresh.read_operation().unwrap();
    let start = read_operation::remaining_work(&fresh.connection);
    let mut historical = fresh.exact_accepted_upstream(&id, &first).unwrap();
    let work = start - read_operation::remaining_work(&fresh.connection);
    operation.finish(&fresh.connection, Ok(())).unwrap();
    let direct = fresh
        .materialization_dependencies(&first_materialization)
        .unwrap();
    operator_controls(path, &id, &first, work, &historical, &direct);
    operator_reads(
        path,
        &[(&id, &first, Ok(&historical)), (&id, &later, Ok(&current))],
    );
    historical["read_cut"] = graph["read_cut"].clone();
    assert_eq!(historical, graph);
    assert_eq!(fresh.connection.total_changes(), 0);
}
