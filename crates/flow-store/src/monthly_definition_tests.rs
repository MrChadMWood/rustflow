//! Direct native Definition registration and retained-read capability controls.
//! Public API creates all positive history; SQL mutations affect private negatives only.
use super::*;
use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::PathBuf};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn fixture(p: &OperationalProfile, monthly: bool) -> PathBuf {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../ownlogs/management-20261111/monthly-calendar-partitions01/corrections01/native-fixtures")
        .join(event_id("command").unwrap());
    fs::create_dir_all(&base).unwrap();
    fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();
    let base = base.canonicalize().unwrap();
    let path = base.join("workspace");
    let mut initializer = Initializer::prepare_calendar_contracts(
        &path,
        &event_id("command").unwrap(),
        p,
        false,
        false,
        false,
        monthly,
    )
    .unwrap();
    initializer.commit().unwrap();
    initializer.finish().unwrap();
    path
}

fn declaration(p: &OperationalProfile, grain: Option<&str>) -> Value {
    // Valid portable references are declarations, not evidence of registered
    // environment/calendar roots or executable task authorization.
    let id = |domain: &str| format!("{domain}:sha256:{}", "a".repeat(64));
    let environment = id("environment");
    let implementation = id("fingerprint");
    let policy = id("policy");
    let task = |path: &str, bindings: Value| {
        object!({
        "path":path,"implementation":{"kind":"python","module":"tasks","qualname":format!("{path}.__wrapped__"),
            "source_identity":implementation,"environment_id":environment},
        "bindings":bindings,"outputs":[{"name":"result","optional":false,"codec":"json",
            "codec_version":"1","schema_id":null,"managed":true}],"control_rule":"all_success",
        "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[implementation],
            "environment_id":environment,"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":policy,
        "resources":{"workers":"1","cpu_units":"1",
            "memory_bytes":p.limit("memory_reservation_bytes").unwrap().to_string(),"staging_bytes":"0",
            "log_bytes":p.limit("log_memory_bytes").unwrap().to_string(),"external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,
        "continuation_contract_id":null,"required_validator_ids":[]})
    };
    let mut down = task(
        "down",
        object!({"first":{"kind":"output","task_path":"up",
        "output_name":"result","mapping_relation_id":id("partition_mapping")}}),
    );
    if let Some(grain) = grain {
        down["input_windows"] = object!({"window":{"input_names":["first"],"window":{
            "axis_binding_id":id("partition_time_axis"),"grain":grain,
            "anchor_local_seconds":"0","preceding_grains":"0"}}});
    }
    let payload = object!({"dag_id":"direct-definition-monthly-fence",
        "tasks":[down,task("up",object!({}))],
        "edges":[{"from_task":"up","to_task":"down","kind":"DATA","output_name":"result","input_name":"first"}],
        "component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},
        "schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":policy});
    let record = object!({"schema_version":1,"record_type":"definition",
        "record_id":identity::content_id("definition",&payload,p.limits).unwrap(),"payload":payload});
    definition::validate(&record, p.limits).unwrap();
    flow_model::workflow::validate_definition(&record, p).unwrap();
    record
}

fn image(c: &Connection) -> BTreeMap<String, Vec<Vec<String>>> {
    let mut image = BTreeMap::new();
    for table in [
        "records",
        "facts",
        "intents",
        "read_projection_versions",
        "workspace_header",
    ] {
        let mut statement = c
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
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
        image.insert(table.into(), rows);
    }
    image
}

fn retain_declaration(path: &std::path::Path, name: &str, record: &Value) {
    fs::write(
        path.parent().unwrap().join(name),
        serde_json::to_vec_pretty(record).unwrap(),
    )
    .unwrap();
    println!("H1 {name} definition_id={}", record["record_id"]);
}

fn observation(
    path: &std::path::Path,
    label: &str,
    before: &BTreeMap<String, Vec<Vec<String>>>,
    after: &BTreeMap<String, Vec<Vec<String>>>,
) {
    let tables: BTreeMap<_, _> = before
        .iter()
        .map(|(name, rows)| {
            (
                name.clone(),
                object!({
        "equal":after.get(name)==Some(rows),"rows_before":rows.len(),
        "rows_after":after.get(name).unwrap().len(),
        "before_digest":identity::blob_digest(&serde_json::to_vec(rows).unwrap()),
        "after_digest":identity::blob_digest(&serde_json::to_vec(&after[name]).unwrap())}),
            )
        })
        .collect();
    let data = object!({"gate":label,"tables":tables});
    fs::write(
        path.parent().unwrap().join(format!("{label}.json")),
        serde_json::to_vec_pretty(&data).unwrap(),
    )
    .unwrap();
    println!("H1 {data}");
}

#[test]
fn public_definition_registration_fences_months_before_writes_and_keeps_legacy_variants() {
    let p = profile();
    let path = fixture(&p, false);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    for grain in [None, Some("HOUR"), Some("DAY")] {
        let record = declaration(&p, grain);
        let intent = event_id("command").unwrap();
        let first = store.register_definition(&owner, &intent, &record).unwrap();
        let before = image(&store.connection);
        assert_eq!(
            store.register_definition(&owner, &intent, &record).unwrap(),
            first
        );
        assert_eq!(image(&store.connection), before);
        store
            .register_definition(&owner, &event_id("command").unwrap(), &record)
            .unwrap();
    }
    let record = declaration(&p, Some("MONTH"));
    retain_declaration(&path, "monthly-definition.json", &record);
    for (attempt, intent) in [event_id("command").unwrap(), event_id("command").unwrap()]
        .into_iter()
        .enumerate()
    {
        let before = image(&store.connection);
        let result = store.register_definition(&owner, &intent, &record);
        let after = image(&store.connection);
        observation(
            &path,
            &format!("default-month-registration-refusal-{attempt}"),
            &before,
            &after,
        );
        assert_eq!(result, Err(Error("UNSUPPORTED_STORE_CONTRACT")));
        assert_eq!(after, before);
    }
    // Existing owner and malformed-model errors retain their earlier priority.
    let mut stale = owner.clone();
    stale.generation += 1;
    assert_eq!(
        store.register_definition(&stale, &event_id("command").unwrap(), &record),
        Err(Error("STALE_OWNER"))
    );
    let expected = definition::validate(&Value::Null, p.limits).unwrap_err();
    assert_eq!(
        store.register_definition(&owner, &event_id("command").unwrap(), &Value::Null),
        Err(expected)
    );
}

#[test]
fn opted_in_public_definition_registration_accepts_same_month_and_inherits_work() {
    let p = profile();
    let path = fixture(&p, true);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let record = declaration(&p, Some("MONTH"));
    retain_declaration(&path, "monthly-definition.json", &record);
    let intent = event_id("command").unwrap();
    store.register_definition(&owner, &intent, &record).unwrap();
    let before = image(&store.connection);
    store.register_definition(&owner, &intent, &record).unwrap();
    assert_eq!(image(&store.connection), before);
    store
        .register_definition(&owner, &event_id("command").unwrap(), &record)
        .unwrap();
    let before = image(&store.connection);
    let operation = read_operation::Operation::begin_at_root(
        &store.connection,
        &p,
        &store.root,
        std::time::Instant::now(),
    )
    .unwrap();
    let remaining = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, remaining).unwrap();
    let result = store.register_definition(&owner, &event_id("command").unwrap(), &record);
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    drop(store);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation = snapshot.read_operation().unwrap();
    let read = read(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        record["record_id"].as_str().unwrap(),
        Kind::Definition,
    );
    assert_eq!(
        *operation.finish(&snapshot.connection, read).unwrap(),
        record
    );
    println!(
        "H1 opted-in same MONTH Definition: new registration, receipt replay, fresh-intent duplicate and retained read PASS; zero inherited work refuses without writes"
    );
}

#[test]
fn retained_definition_loader_refuses_undeclared_month_after_coherent_negative_substitution() {
    let p = profile();
    let path = fixture(&p, false);
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let hour = declaration(&p, Some("HOUR"));
    let month = declaration(&p, Some("MONTH"));
    retain_declaration(&path, "hour-definition.json", &hour);
    retain_declaration(&path, "monthly-definition.json", &month);
    let intent = event_id("command").unwrap();
    let receipt = store.register_definition(&owner, &intent, &hour).unwrap();
    drop(store);
    // Clone a genuinely default store with genuinely public-API-created HOUR
    // history. Substitute a checksum/identity/provenance-coherent MONTH only in
    // this negative clone; never use SQL to manufacture a positive registration.
    let clone = path.parent().unwrap().join("negative-month-history");
    fs::create_dir(&clone).unwrap();
    fs::set_permissions(&clone, fs::Permissions::from_mode(0o700)).unwrap();
    for entry in fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::copy(entry.path(), clone.join(entry.file_name())).unwrap();
    }
    let old = hour["record_id"].as_str().unwrap();
    let id = month["record_id"].as_str().unwrap();
    let c = Connection::open(clone.join("metadata.sqlite")).unwrap();
    let body = canonical(&month["payload"], &p).unwrap();
    c.execute(
        "UPDATE records SET record_id=?1,canonical_body=?2,body_digest=?3 WHERE record_id=?4",
        params![id, body, identity::blob_digest(&body), old],
    )
    .unwrap();
    let mut receipt = receipt;
    receipt["record_id"] = id.into();
    let body = canonical(&receipt, &p).unwrap();
    c.execute("UPDATE facts SET entity_id=?1,canonical_body=?2,body_digest=?3 WHERE kind='DEFINITION_REGISTERED' AND entity_id=?4", params![id,body,identity::blob_digest(&body),old]).unwrap();
    c.execute(
        "UPDATE intents SET request_digest=?1,receipt_body=?2,receipt_digest=?3 WHERE intent_id=?4",
        params![
            context_request_digest("register_definition", id, &p).unwrap(),
            body,
            identity::blob_digest(&body),
            intent
        ],
    )
    .unwrap();
    let body = canonical(&month, &p).unwrap();
    c.execute("UPDATE read_projection_versions SET entity_key=?1,body=?2,body_digest=?3 WHERE entity_key=?4", params![id,body,identity::blob_digest(&body),old]).unwrap();
    c.close().unwrap();
    assert_eq!(
        fs::read(path.join("format.json")).unwrap(),
        fs::read(clone.join("format.json")).unwrap()
    );
    let snapshot = Snapshot::open(&clone, &p).unwrap();
    let before = image(&snapshot.connection);
    let operation = snapshot.read_operation().unwrap();
    let result = read(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        id,
        Kind::Definition,
    )
    .map(|_| ());
    let result = operation.finish(&snapshot.connection, result);
    let after = image(&snapshot.connection);
    observation(
        &clone,
        "undeclared-month-retained-read-refusal",
        &before,
        &after,
    );
    assert_eq!(result, Err(Error("CORRUPT_STORE")));
    assert_eq!(after, before);
    drop(snapshot);
    // Existing negative MONTH history must not turn public receipt replay or a
    // fresh-intent duplicate registration into an acknowledgement of authority.
    let mut writer = Store::open(&clone, &p).unwrap();
    let current_owner = writer.stamp();
    for (attempt, intent) in [intent, event_id("command").unwrap()]
        .into_iter()
        .enumerate()
    {
        let before = image(&writer.connection);
        assert_eq!(
            writer.register_definition(&current_owner, &intent, &month),
            Err(Error("UNSUPPORTED_STORE_CONTRACT"))
        );
        let after = image(&writer.connection);
        observation(
            &clone,
            &format!("undeclared-month-registration-replay-{attempt}"),
            &before,
            &after,
        );
        assert_eq!(after, before);
    }
}
