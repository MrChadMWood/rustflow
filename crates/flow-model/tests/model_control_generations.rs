//! Independent ancestry oracle over explicit fixture adjacency, not planner output.
use flow_model::{
    Error, asset_graph, identity,
    keyed_expansions::{GenerationPlan, KeyedExpansions, KeyedExpansionsVersion},
    profile::{self, OperationalProfile},
    workflow,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn profile() -> OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}
fn task(path: &str, file: bool) -> Value {
    json!({"path":path,"implementation":{"kind":"python","module":"tasks","qualname":"work.__wrapped__","source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":if file {json!({})} else {json!({"chunk":{"kind":"literal","value":{"tag":"null"}}})},
        "outputs":[{"name":"result","optional":false,"codec":if file {"file"} else {"json"},"codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":if file {"4096"} else {"0"},"log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]})
}
fn control(from: &str, to: &str) -> Value {
    json!({"from_task":from,"to_task":to,"kind":"CONTROL","output_name":null,"input_name":null})
}
fn reseal(record: &mut Value, p: &OperationalProfile) {
    record["record_id"] = identity::content_id("definition", &record["payload"], p.limits)
        .unwrap()
        .into();
}
struct Fixture {
    definition: Value,
    adjacency: Vec<(String, String)>,
    templates: Vec<String>,
}
impl Fixture {
    fn new(n: usize, p: &OperationalProfile) -> Self {
        let mut tasks = Vec::new();
        let mut edges = Vec::new();
        let mut declarations = Vec::new();
        let mut adjacency = Vec::new();
        let mut templates = Vec::new();
        for i in 0..n {
            let producer = format!("p{i}");
            let template = format!("t{i}");
            tasks.push(task(&producer, true));
            tasks.push(task(&template, false));
            edges.push(control(&producer, &template));
            adjacency.push((producer.clone(), template.clone()));
            declarations.push(json!({"task_path":template,"producer":{"task_path":producer,"output_name":"result"},"input_names":["chunk"]}));
            templates.push(template);
        }
        let payload = json!({"dag_id":"independent_generation_oracle","tasks":tasks,"edges":edges,
            "keyed_expansions":{"format_version":2,"templates":declarations},"component_lock_ids":[],"construction_observation_ids":[],
            "parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
        let mut definition = json!({"schema_version":1,"record_type":"definition","record_id":id("definition"),"payload":payload});
        reseal(&mut definition, p);
        Self {
            definition,
            adjacency,
            templates,
        }
    }
    fn bridge(&mut self, from: usize, to: usize, data: bool, p: &OperationalProfile) {
        let source = format!("t{from}");
        let destination = format!("p{to}");
        if data {
            let input = format!("from_{from}");
            let target = self.definition["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|t| t["path"] == destination)
                .unwrap();
            target["bindings"][&input] =
                json!({"kind":"collection","task_path":source,"output_name":"result"});
            self.definition["payload"]["edges"].as_array_mut().unwrap().push(json!({"from_task":source,"to_task":destination,"kind":"DATA","output_name":"result","input_name":input}));
        } else {
            self.definition["payload"]["edges"]
                .as_array_mut()
                .unwrap()
                .push(control(&source, &destination));
        }
        self.adjacency.push((source, destination));
        reseal(&mut self.definition, p);
    }
    fn paths(&self) -> Vec<&str> {
        self.definition["payload"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["path"].as_str().unwrap())
            .collect()
    }
}

// Reachability closure by repeated set expansion, then resolve template ancestor
// sets. This is deliberately not the production topological max propagation.
fn oracle(f: &Fixture, selected: &[&str]) -> Result<Vec<(usize, Vec<String>)>, Error> {
    let templates: BTreeSet<_> = f.templates.iter().cloned().collect();
    let mut ancestors = BTreeMap::new();
    for template in &f.templates {
        let mut reached = BTreeSet::from([template.clone()]);
        loop {
            let before = reached.len();
            for (from, to) in &f.adjacency {
                if reached.contains(to) {
                    reached.insert(from.clone());
                }
            }
            if reached.len() == before {
                break;
            }
        }
        reached.remove(template);
        ancestors.insert(
            template.clone(),
            reached
                .intersection(&templates)
                .cloned()
                .collect::<BTreeSet<_>>(),
        );
    }
    let mut ranks = BTreeMap::new();
    while ranks.len() < templates.len() {
        let before = ranks.len();
        for (template, parents) in &ancestors {
            if !ranks.contains_key(template) && parents.iter().all(|a| ranks.contains_key(a)) {
                let rank = parents.iter().map(|a| ranks[a] + 1).max().unwrap_or(0);
                ranks.insert(template.clone(), rank);
            }
        }
        assert!(ranks.len() > before, "invalid oracle DAG fixture");
    }
    let mut groups: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for template in &f.templates {
        if !selected.contains(&template.as_str()) {
            continue;
        }
        let producer = template.replacen('t', "p", 1);
        if !selected.contains(&producer.as_str())
            || !ancestors[template]
                .iter()
                .all(|a| selected.contains(&a.as_str()))
        {
            return Err(Error("INCOMPLETE_EXPANSION_GENERATION_SELECTION"));
        }
        groups
            .entry(ranks[template])
            .or_default()
            .push(template.clone());
    }
    for members in groups.values_mut() {
        members.sort();
    }
    Ok(groups.into_iter().collect())
}
fn actual(plan: &GenerationPlan<'_>) -> Vec<(usize, Vec<String>)> {
    plan.cohorts()
        .iter()
        .map(|c| {
            (
                c.index(),
                c.templates().iter().map(|p| p.to_string()).collect(),
            )
        })
        .collect()
}
fn refusal(record: &Value, p: &OperationalProfile, paths: &[&str], code: &'static str) {
    let bytes = serde_json::to_vec(record).unwrap();
    let profile_bytes = serde_json::to_vec(&p.payload).unwrap();
    let paths_before = paths.to_vec();
    assert_eq!(
        GenerationPlan::new_with_meter(record, p, paths, &mut |_| Ok(())).err(),
        Some(Error(code))
    );
    assert_eq!(serde_json::to_vec(record).unwrap(), bytes);
    assert_eq!(serde_json::to_vec(&p.payload).unwrap(), profile_bytes);
    assert_eq!(paths, paths_before);
}

#[test]
fn independent_oracle_exhausts_small_dags_orders_and_selected_template_subsets() {
    let p = profile();
    let permutations = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut calls = 0;
    for mask in 0..8 {
        for permutation in permutations {
            for data in [false, true] {
                let mut f = Fixture::new(3, &p);
                for (bit, (from, to)) in [(0, 1), (0, 2), (1, 2)].into_iter().enumerate() {
                    if mask & (1 << bit) != 0 {
                        f.bridge(from, to, data, &p);
                    }
                }
                let original = f.definition["payload"]["keyed_expansions"]["templates"]
                    .as_array()
                    .unwrap()
                    .clone();
                f.definition["payload"]["keyed_expansions"]["templates"] =
                    permutation.iter().map(|i| original[*i].clone()).collect();
                if permutation[0] != 0 {
                    f.definition["payload"]["tasks"]
                        .as_array_mut()
                        .unwrap()
                        .reverse();
                    f.definition["payload"]["edges"]
                        .as_array_mut()
                        .unwrap()
                        .reverse();
                }
                reseal(&mut f.definition, &p);
                workflow::validate_definition(&f.definition, &p).unwrap();
                for selected_mask in 0..8 {
                    let mut selected = vec!["p0", "p1", "p2"];
                    for (i, name) in ["t0", "t1", "t2"].iter().enumerate() {
                        if selected_mask & (1 << i) != 0 {
                            selected.push(name);
                        }
                    }
                    let expected = oracle(&f, &selected);
                    let before = f.definition.clone();
                    let plan =
                        GenerationPlan::new_with_meter(&f.definition, &p, &selected, &mut |_| {
                            Ok(())
                        });
                    assert_eq!(
                        plan.as_ref().map(actual).map_err(|e| *e),
                        expected,
                        "mask={mask},order={permutation:?},data={data},selection={selected_mask}"
                    );
                    assert_eq!(f.definition, before);
                    calls += 1;
                }
            }
        }
    }
    assert_eq!(calls, 768);
    println!("oracle_valid_graphs=96 oracle_selected_cases={calls}");
}

#[test]
fn four_generations_and_immutable_source_profile_views_have_no_two_rank_cap() {
    let p = profile();
    let mut f = Fixture::new(4, &p);
    for i in 0..3 {
        f.bridge(i, i + 1, i % 2 == 0, &p);
    }
    let plan =
        GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |_| Ok(())).unwrap();
    assert_eq!(actual(&plan), oracle(&f, &f.paths()).unwrap());
    assert_eq!(plan.cohorts().len(), 4);
    assert_eq!(plan.definition(), &f.definition);
    assert_eq!(plan.profile().payload, p.payload);
    assert_eq!(
        plan.declaration().version(),
        KeyedExpansionsVersion::GenerationsV2
    );
    assert_eq!(
        plan.selected_paths().collect::<Vec<_>>(),
        ["p0", "p1", "p2", "p3", "t0", "t1", "t2", "t3"]
    );
}

#[test]
fn exact_selection_rejects_unknown_duplicates_missing_producer_or_ancestor() {
    let p = profile();
    let mut f = Fixture::new(2, &p);
    f.bridge(0, 1, false, &p);
    for (paths, code) in [
        (vec!["unknown"], "UNKNOWN_TASK_REFERENCE"),
        (vec!["p0", "p0"], "INVALID_WORKFLOW_SCOPE"),
        (vec!["t0"], "INCOMPLETE_EXPANSION_GENERATION_SELECTION"),
        (
            vec!["p1", "t1"],
            "INCOMPLETE_EXPANSION_GENERATION_SELECTION",
        ),
    ] {
        refusal(&f.definition, &p, &paths, code);
    }
    for selected in [vec![], vec!["p0"], vec!["p0", "p1"]] {
        let plan =
            GenerationPlan::new_with_meter(&f.definition, &p, &selected, &mut |_| Ok(())).unwrap();
        assert!(plan.cohorts().is_empty());
        assert_eq!(plan.selected_paths().len(), selected.len());
    }
    let plan =
        GenerationPlan::new_with_meter(&f.definition, &p, &["p0", "t0"], &mut |_| Ok(())).unwrap();
    assert_eq!(actual(&plan), vec![(0, vec!["t0".to_string()])]);
}

#[test]
fn selection_strings_are_not_retained_as_an_alternate_plan_source() {
    let p = profile();
    let f = Fixture::new(1, &p);
    let plan = {
        let temporary = ["p0".to_owned(), "t0".to_owned()];
        let refs = temporary.iter().map(String::as_str).collect::<Vec<_>>();
        GenerationPlan::new_with_meter(&f.definition, &p, &refs, &mut |_| Ok(())).unwrap()
    };
    assert_eq!(plan.selected_paths().collect::<Vec<_>>(), ["p0", "t0"]);
    assert_eq!(actual(&plan), vec![(0, vec!["t0".to_owned()])]);
}

#[test]
fn declaration_versions_are_strict_and_v1_roundtrips_without_topology_upgrade() {
    let p = profile();
    let mut f = Fixture::new(2, &p);
    for version in [
        Value::Null,
        json!(true),
        json!(false),
        json!(2.0),
        json!("2"),
        json!(0),
        json!(-1),
        json!(3),
    ] {
        let structural_number_allowed =
            !version.is_number() || version.as_u64().is_some() || version.as_i64().is_some();
        let mut declaration = f.definition["payload"]["keyed_expansions"].clone();
        declaration["format_version"] = version;
        assert_eq!(
            KeyedExpansions::parse(&declaration, &p, &mut |_| Ok(())).err(),
            Some(Error("INVALID_KEYED_EXPANSIONS"))
        );
        let mut record = f.definition.clone();
        record["payload"]["keyed_expansions"] = declaration;
        if structural_number_allowed {
            reseal(&mut record, &p);
            refusal(&record, &p, &[], "INVALID_RECORD");
        } else {
            // Canonical whole-record structural numbers refuse before identity
            // or schema admission. Do not forge a new ID for unencodable input.
            refusal(&record, &p, &[], "INVALID_STRUCTURAL_NUMBER");
        }
    }
    let mut missing = f.definition["payload"]["keyed_expansions"].clone();
    missing.as_object_mut().unwrap().remove("format_version");
    assert_eq!(
        KeyedExpansions::parse(&missing, &p, &mut |_| Ok(())).err(),
        Some(Error("INVALID_FIELDS"))
    );
    for (version, kind) in [
        (1, KeyedExpansionsVersion::CompleteBatchV1),
        (2, KeyedExpansionsVersion::GenerationsV2),
    ] {
        f.definition["payload"]["keyed_expansions"]["format_version"] = version.into();
        reseal(&mut f.definition, &p);
        let value = &f.definition["payload"]["keyed_expansions"];
        let declared = KeyedExpansions::parse(value, &p, &mut |_| Ok(())).unwrap();
        assert_eq!(declared.version(), kind);
        assert_eq!(declared.version().format_version(), version);
        assert_eq!(
            identity::canonical(&declared.to_value(), p.limits).unwrap(),
            identity::canonical(value, p.limits).unwrap()
        );
        workflow::validate_definition(&f.definition, &p).unwrap();
        if version == 1 {
            refusal(
                &f.definition,
                &p,
                &f.paths(),
                "GENERATION_PLAN_REQUIRES_VERSION_2",
            );
        }
    }
    f.bridge(0, 1, false, &p);
    f.definition["payload"]["keyed_expansions"]["format_version"] = 1.into();
    reseal(&mut f.definition, &p);
    assert_eq!(
        workflow::validate_definition(&f.definition, &p),
        Err(Error("UNSUPPORTED_KEYED_EXPANSION_TOPOLOGY"))
    );
}

#[test]
fn closed_declaration_fields_and_late_unselected_rows_do_not_return_a_prefix() {
    let p = profile();
    let f = Fixture::new(2, &p);
    let base = &f.definition["payload"]["keyed_expansions"];
    let mut extra = base.clone();
    extra["cohort_hint"] = 0.into();
    let mut missing = base.clone();
    missing.as_object_mut().unwrap().remove("templates");
    let mut late = base.clone();
    late["templates"][1]["producer"] = Value::Null;
    let mut duplicate = base.clone();
    duplicate["templates"][1] = base["templates"][0].clone();
    for (value, code) in [
        (extra, "INVALID_FIELDS"),
        (missing, "INVALID_FIELDS"),
        (late, "INVALID_KEYED_EXPANSIONS"),
        (duplicate, "INVALID_KEYED_EXPANSIONS"),
    ] {
        let bytes = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            KeyedExpansions::parse(&value, &p, &mut |_| Ok(())).err(),
            Some(Error(code))
        );
        assert_eq!(serde_json::to_vec(&value).unwrap(), bytes);
    }
    let mut late = f.definition.clone();
    late["payload"]["keyed_expansions"]["templates"][1]["producer"]["output_name"] =
        "unknown".into();
    reseal(&mut late, &p);
    refusal(
        &late,
        &p,
        &["not_a_selected_task"],
        "UNKNOWN_OUTPUT_REFERENCE",
    );
}

#[test]
fn full_unselected_declarations_cycles_and_identity_validate_before_selection() {
    let p = profile();
    let f = Fixture::new(2, &p);
    let mut invalid = f.definition.clone();
    invalid["payload"]["keyed_expansions"]["templates"][1]["producer"]["output_name"] =
        "missing".into();
    reseal(&mut invalid, &p);
    refusal(&invalid, &p, &[], "UNKNOWN_OUTPUT_REFERENCE");
    let mut cycle = f.definition.clone();
    cycle["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .extend([control("p1", "t1"), control("t1", "p1")]);
    // Remove duplicate existing producer edge so the cycle gate is actually reached.
    cycle["payload"]["edges"].as_array_mut().unwrap().remove(1);
    reseal(&mut cycle, &p);
    refusal(&cycle, &p, &[], "GRAPH_CYCLE");
    let mut stale = f.definition.clone();
    stale["payload"]["dag_id"] = "changed".into();
    refusal(&stale, &p, &[], "IDENTITY_MISMATCH");
}

#[test]
fn direct_template_producer_and_generated_collection_binding_stay_forbidden() {
    let p = profile();
    let f = Fixture::new(2, &p);
    let mut direct = f.definition.clone();
    direct["payload"]["keyed_expansions"]["templates"][1]["producer"]["task_path"] = "t0".into();
    direct["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(control("t0", "t1"));
    reseal(&mut direct, &p);
    refusal(&direct, &p, &[], "UNSUPPORTED_KEYED_EXPANSION_TOPOLOGY");
    let mut collection = f.definition.clone();
    collection["payload"]["tasks"][3]["bindings"]["other"] =
        json!({"kind":"collection","task_path":"t0","output_name":"result"});
    collection["payload"]["edges"].as_array_mut().unwrap().push(json!({"from_task":"t0","to_task":"t1","kind":"DATA","output_name":"result","input_name":"other"}));
    reseal(&mut collection, &p);
    refusal(&collection, &p, &[], "UNSUPPORTED_EXPANSION_CHILD_JOIN");
}

#[test]
fn inherited_exact_short_zero_work_and_custom_caller_errors_are_not_reset() {
    let p = profile();
    let mut f = Fixture::new(3, &p);
    f.bridge(0, 1, false, &p);
    f.bridge(1, 2, true, &p);
    let mut cost = 0;
    GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |n| {
        cost += n;
        Ok(())
    })
    .unwrap();
    assert!(cost > 1);
    for allowance in [cost, cost - 1, 0] {
        let mut remaining = allowance;
        let result = GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowance == cost {
            assert!(result.is_ok());
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    // Independently exercise the constructor's own single profile meter too;
    // these are in-memory Model-boundary values, not changed native profiles.
    for allowance in [cost, cost - 1, 0] {
        let mut bounded = p.clone();
        bounded.payload["limits"]["parser_work"] = allowance.to_string().into();
        let result =
            GenerationPlan::new_with_meter(&f.definition, &bounded, &f.paths(), &mut |_| Ok(()));
        if allowance == cost {
            assert!(result.is_ok());
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    let mut remaining = cost;
    GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |n| {
        remaining = remaining.checked_sub(n).ok_or(Error("CALLER_LIMIT"))?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("CALLER_LIMIT"))?;
            Ok(())
        })
        .err(),
        Some(Error("CALLER_LIMIT"))
    );
    let mut charged = 0;
    assert_eq!(
        GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |n| {
            charged += n;
            Err(Error("CALLER_ABORT"))
        })
        .err(),
        Some(Error("CALLER_ABORT"))
    );
    assert_eq!(charged, 1);
    println!("independent_fixture_measured_work={cost}");
}

fn key(name: &str) -> Value {
    json!({"namespace":"model","path":[name]})
}
fn scope() -> Value {
    json!({"name":["local"],"account_scope":"local","resource_scope":"local"})
}
fn with_logical_view(p: &OperationalProfile) -> Fixture {
    let mut f = Fixture::new(3, p);
    f.bridge(0, 1, false, p);
    // Template t0 reaches ordinary p1, then a view/alias/read into ordinary p2.
    // Its mandatory physical prerequisite is explicit, not silently omitted.
    f.definition["payload"]["assets"] = json!([{"key":key("managed"),"scope":scope(),"task_path":"p1","output_name":"result","producer_name":"p1"}]);
    let view = json!({"key":key("view"),"scope":scope(),"inputs":[key("managed")],"expression":"ordinary SDK view"});
    let parsed: asset_graph::ViewDeclaration = serde_json::from_value(view.clone()).unwrap();
    let requested = serde_json::from_value(key("alias")).unwrap();
    f.definition["payload"]["tasks"][4]["bindings"]["view"] = json!({"kind":"literal","value":asset_graph::view_descriptor_value(&requested,&parsed,p.limits).unwrap()});
    f.definition["payload"]["asset_graph"] = json!({"external":[],"aliases":[{"key":key("alias"),"target":key("view"),"scope":scope()}],"views":[view],"reads":[{"task_path":"p2","input_name":"view","key":key("alias")}]});
    f.definition["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(control("p1", "p2"));
    f.adjacency.extend([
        ("p1".into(), "asset".into()),
        ("asset".into(), "view".into()),
        ("view".into(), "alias".into()),
        ("alias".into(), "p2".into()),
        ("p1".into(), "p2".into()),
    ]);
    reseal(&mut f.definition, p);
    f
}

#[test]
fn logical_vertices_are_admitted_and_full_node_edge_limits_are_not_task_only() {
    let p = profile();
    let f = with_logical_view(&p);
    workflow::validate_definition(&f.definition, &p).unwrap();
    assert_eq!(
        actual(
            &GenerationPlan::new_with_meter(&f.definition, &p, &f.paths(), &mut |_| Ok(()))
                .unwrap()
        ),
        oracle(&f, &f.paths()).unwrap()
    );
    refusal(
        &f.definition,
        &p,
        &["p2", "t2"],
        "INCOMPLETE_EXPANSION_GENERATION_SELECTION",
    );
    let mut bounded = p.clone();
    for (limit, exact) in [("graph_nodes", 9), ("graph_edges", 9)] {
        bounded.payload["limits"][limit] = exact.to_string().into();
        GenerationPlan::new_with_meter(&f.definition, &bounded, &f.paths(), &mut |_| Ok(()))
            .unwrap();
        for value in [exact - 1, 0] {
            bounded.payload["limits"][limit] = value.to_string().into();
            refusal(&f.definition, &bounded, &f.paths(), "RESOURCE_LIMIT");
        }
        bounded = p.clone();
    }
}

#[test]
fn logical_only_missing_physical_prerequisite_is_not_fabricated_as_a_valid_graph() {
    let p = profile();
    let mut f = with_logical_view(&p);
    f.definition["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .retain(|edge| !(edge["from_task"] == "p1" && edge["to_task"] == "p2"));
    reseal(&mut f.definition, &p);
    refusal(&f.definition, &p, &[], "VIEW_PREREQUISITE_MISMATCH");
    let mut f = with_logical_view(&p);
    f.definition["payload"]["asset_graph"]["aliases"][0]["target"] = key("alias");
    reseal(&mut f.definition, &p);
    refusal(&f.definition, &p, &[], "INVALID_ASSET_GRAPH_CYCLE");
}

#[test]
fn complete_record_limits_profile_and_supported_task_contracts_precede_plan() {
    let p = profile();
    let f = Fixture::new(1, &p);
    let size = identity::canonical(&f.definition, p.limits).unwrap().len();
    let mut bounded = p.clone();
    bounded.limits.bytes = size;
    GenerationPlan::new_with_meter(&f.definition, &bounded, &f.paths(), &mut |_| Ok(())).unwrap();
    bounded.limits.bytes = size - 1;
    refusal(&f.definition, &bounded, &f.paths(), "RESOURCE_LIMIT");
    let mut bad = f.definition.clone();
    bad["payload"]["tasks"][0]["mapping_id"] = id("fingerprint").into();
    reseal(&mut bad, &p);
    refusal(&bad, &p, &[], "UNSUPPORTED_WORKFLOW_CONTRACT");
    let mut work = p.clone();
    work.payload["limits"]["parser_work"] = "0".into();
    refusal(&f.definition, &work, &f.paths(), "RESOURCE_LIMIT");
    let mut nodes = p.clone();
    nodes.limits.nodes = 1;
    refusal(&f.definition, &nodes, &f.paths(), "RESOURCE_LIMIT");
    let mut depth = p.clone();
    depth.limits.depth = 1;
    refusal(&f.definition, &depth, &f.paths(), "RESOURCE_LIMIT");
    let mut numeric = f.definition.clone();
    numeric["payload"]["parameters"] =
        json!({"tag":"map","entries":{"number":{"tag":"int","decimal":"12345"}}});
    reseal(&mut numeric, &p);
    let mut digits = p.clone();
    digits.limits.integer_digits = 5;
    GenerationPlan::new_with_meter(&numeric, &digits, &f.paths(), &mut |_| Ok(())).unwrap();
    digits.limits.integer_digits = 4;
    refusal(&numeric, &digits, &f.paths(), "INVALID_VALUE");
}
