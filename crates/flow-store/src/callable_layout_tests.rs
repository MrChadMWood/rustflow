//! Public Environment admission is an owning V2 compatibility boundary.
use super::*;
use std::{collections::BTreeMap, path::PathBuf};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn fixture(p: &OperationalProfile, selected: bool) -> PathBuf {
    let parent = PathBuf::from(
        std::env::var("FLOW_LAYOUT_NATIVE_FIXTURES").expect("owned retained fixture root required"),
    );
    let path = parent.join(event_id("command").unwrap());
    std::fs::create_dir(&path).unwrap();
    let workspace = path.join("workspace");
    if selected {
        Initializer::prepare_module_layout_v2(&workspace, &event_id("command").unwrap(), p)
            .unwrap()
            .finish()
            .unwrap();
    } else {
        initialize(&workspace, &event_id("command").unwrap(), p).unwrap();
    }
    workspace
}

fn record(p: &OperationalProfile, role: bool, preparation: bool) -> Value {
    let payload = object!({
        "interpreter_identity":identity::content_id("fingerprint", &object!({"fixture":"layout native admission"}), p.limits).unwrap(),
        "interpreter_digest":identity::blob_digest(b"interpreter"),"abi":"fixture-abi", "platform_profile_id":p.profile_id,
        "dependency_files":if role { object!([{"path":"prepared:semantic-module-layout-v2","digest":identity::blob_digest(b"semantic closure"),"size_bytes":"16","role":"PREPARED_PYTHON_SEMANTIC_CLOSURE_V2"}]) } else { object!([]) },
        "editable_source_ids":[],"relevant_context_fields":[],
        "preparation":if preparation { object!({"tag":"map","entries":{"prepared_module_layout_v2_digest":{"tag":"text","value":identity::blob_digest(b"semantic closure")}}}) } else { object!({"tag":"map","entries":{}}) },
        "closure_status":"OPAQUE_NONCACHEABLE"});
    object!({"schema_version":1,"record_type":"environment","record_id":identity::content_id("environment", &payload, p.limits).unwrap(),"payload":payload})
}

fn image(c: &Connection) -> BTreeMap<String, Vec<Vec<String>>> {
    let names = c
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut statement = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY 1",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let count = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    (0..count)
                        .map(|index| row.get_ref(index).map(|value| format!("{value:?}")))
                        .collect()
                })
                .unwrap()
                .collect::<Result<Vec<Vec<String>>, _>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

#[test]
#[ignore = "explicit retained native layout fixture root required"]
fn callable_layout_public_environment_registration_refuses_before_any_mutation() {
    let p = profile();
    let path = fixture(&p, false);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let legacy = record(&p, false, false);
    store
        .register_environment(&owner, &event_id("command").unwrap(), &legacy)
        .unwrap();
    for candidate in [
        record(&p, true, false),
        record(&p, false, true),
        record(&p, true, true),
    ] {
        let before = image(&store.connection);
        let changes = store.connection.total_changes();
        assert_eq!(
            store.register_environment(&owner, &event_id("command").unwrap(), &candidate),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        assert_eq!(image(&store.connection), before);
        assert_eq!(store.connection.total_changes(), changes);
    }
    for candidate in [
        Value::Null,
        object!(true),
        object!(2),
        object!([]),
        object!({}),
        object!({"payload":null}),
    ] {
        let before = image(&store.connection);
        assert!(
            store
                .register_environment(&owner, &event_id("command").unwrap(), &candidate)
                .is_err()
        );
        assert_eq!(image(&store.connection), before);
    }
    println!(
        "PUBLIC_ENVIRONMENT capability/primitive gates reached; all tables unchanged on refusal; fixture={}",
        path.display()
    );
}

#[test]
#[ignore = "explicit retained native layout fixture root required"]
fn callable_layout_selected_environment_registration_and_retained_resolution() {
    let p = profile();
    let path = fixture(&p, true);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let candidate = record(&p, true, true);
    let first = store
        .register_environment(&owner, &event_id("command").unwrap(), &candidate)
        .unwrap();
    let before = image(&store.connection);
    let resolved = store
        .resolve_environment(
            candidate["record_id"].as_str().unwrap(),
            candidate["payload"]["interpreter_identity"]
                .as_str()
                .unwrap(),
            candidate["payload"]["interpreter_digest"].as_str().unwrap(),
            "fixture-abi",
        )
        .unwrap();
    assert_eq!(resolved, candidate);
    assert_eq!(image(&store.connection), before);
    std::fs::write(
        path.parent().unwrap().join("registered-environment.json"),
        serde_json::to_vec_pretty(&object!({"record":candidate,"receipt":first})).unwrap(),
    )
    .unwrap();
    println!(
        "PUBLIC_ENVIRONMENT selected registration and actual retained resolution PASS; all read tables unchanged; fixture={}",
        path.display()
    );
}
