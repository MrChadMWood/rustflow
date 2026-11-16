//! Exact registry proof, historical cutoff and direct commit-bypass controls.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

fn fixture() -> (PathBuf, OperationalProfile, Value) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-source-meter")
        .canonicalize()
        .unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(source.join("manifest.json")).unwrap()).unwrap();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("pin-proof-{}", event_id("command").unwrap()));
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, entry) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(source.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", entry["sha256"].as_str().unwrap())
        );
        fs::write(root.join(name), bytes).unwrap();
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (root, p, manifest)
}

#[test]
fn cached_pins_never_admit_future_birth_and_public_validation_inherits_work() {
    let (root, p, manifest) = fixture();
    {
        let store = Store::open(&root, &p).unwrap();
        let targets = &manifest["targets"];
        let before = state(&store.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        store.validate_registered_asset_targets(targets).unwrap();
        let initial = read_operation::remaining_work(&store.connection);
        store.validate_registered_asset_targets(targets).unwrap();
        let cost = initial - read_operation::remaining_work(&store.connection);
        let id = targets[0]["target_binding_id"].as_str().unwrap();
        let birth: i64 = store
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            check(
                &store.connection,
                &p,
                &store.stamp,
                birth - 1,
                std::slice::from_ref(&targets[0])
            ),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        operation.finish(&store.connection, Ok(())).unwrap();
        for remaining in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            store.validate_registered_asset_targets(targets).unwrap();
            let available = read_operation::remaining_work(&store.connection);
            read_operation::step(&store.connection, available - remaining).unwrap();
            let result = store.validate_registered_asset_targets(targets);
            if remaining == cost {
                assert!(result.is_ok());
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            let done = operation.finish(&store.connection, result);
            assert_eq!(done.is_ok(), remaining == cost);
            assert_eq!(state(&store.connection).unwrap(), before);
        }
        store.validate_registered_asset_targets(targets).unwrap();
        eprintln!(
            "registered_target_cached_work={cost} exact_one_short_zero=true future_birth_refused=true fresh_scope=true"
        );
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn shared_reference_constraints_do_not_mask_new_context_producer_provenance() {
    let (root, p, manifest) = fixture();
    {
        let store = Store::open(&root, &p).unwrap();
        let owner = store.stamp();
        let cut = state(&store.connection).unwrap()["last_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let mut produced = None;
        let mut neighbor = None;
        for target in manifest["targets"].as_array().unwrap() {
            let id = target["target_binding_id"].as_str().unwrap();
            let record = context_records::read(
                &store.connection,
                &p,
                &owner,
                cut,
                id,
                context_records::Kind::Asset("asset_binding"),
            )
            .unwrap();
            if record["payload"]["target"]["kind"] == "PRODUCED" {
                produced = Some((
                    id.to_owned(),
                    record["payload"]["target"]["producer_binding_id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                ));
            } else {
                neighbor = Some(id.to_owned());
            }
        }
        let (binding, producer) = produced.unwrap();
        let neighbor = neighbor.unwrap();
        let birth: i64 = store
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?",
                [&binding],
                |r| r.get(0),
            )
            .unwrap();
        let producer_birth: i64 = store
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?",
                [&producer],
                |r| r.get(0),
            )
            .unwrap();
        assert!(cut > birth);
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        assets::validate_registered_closure(&store.connection, &p, &owner, birth, &binding)
            .unwrap();
        store
            .connection
            .execute(
                "UPDATE facts SET body_digest=? WHERE sequence=?",
                params![format!("sha256:{}", "0".repeat(64)), producer_birth],
            )
            .unwrap();
        assert!(
            assets::validate_registered_closure(&store.connection, &p, &owner, cut, &binding)
                .is_err()
        );
        assets::validate_registered_closure(&store.connection, &p, &owner, cut, &neighbor).unwrap();
        operation.finish(&store.connection, Ok(())).unwrap();
        assert!(
            assets::validate_registered_closure(&store.connection, &p, &owner, cut, &binding)
                .is_err()
        );
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn direct_native_construction_commit_cannot_bypass_pin_validation() {
    let (root, p, manifest) = fixture();
    let mut limited = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    limited.payload["limits"]["parser_work"] = "1".into();
    {
        let mut store = Store::open(&root, &p).unwrap();
        let owner = store.stamp();
        let original = source_commands::declaration_construction(
            &store.connection,
            &p,
            manifest["request"]["source_command_id"].as_str().unwrap(),
            publication::cut(&store.connection).unwrap(),
        )
        .unwrap();
        let bindings = original["bindings"].clone();
        let approval=store.approve_trusted_compile(&owner,"command:r128:0000000000000000000000000000e801",&object!({"source_snapshot_ids":[bindings["source_id"]],"environment_id":bindings["environment_id"]})).unwrap();
        let construction = "command:r128:0000000000000000000000000000e802";
        let launch_id = "command:r128:0000000000000000000000000000e803";
        let request = object!({"argv":["/bin/true"]});
        let mut selected = bindings.clone();
        selected["approval_id"] = approval["record"]["record_id"].clone();
        selected["launch_id"] = launch_id.into();
        selected["launch_request_digest"] =
            identity::blob_digest(&canonical(&request, &p).unwrap()).into();
        store
            .begin_construction(&owner, construction, &original["command"], &selected)
            .unwrap();
        let launch = store.begin_launch(launch_id, &request).unwrap();
        let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
        store.register_launch(&launch, &process).unwrap();
        drop(store.permit_launch(&launch).unwrap());
        let exited = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let mut definition = original["definition"].clone();
        let pins = definition["payload"]["asset_graph"]["registered"]
            .as_array_mut()
            .unwrap();
        let pin = pins
            .iter_mut()
            .find(|pin| pin["key"]["path"] == object!(["outside-pin"]))
            .unwrap();
        pin["target_binding_id"] = format!("asset_binding:sha256:{}", "f".repeat(64)).into();
        definition["record_id"] =
            identity::content_id("definition", &definition["payload"], p.limits)
                .unwrap()
                .into();
        let proposal = object!({"definition":definition,"source_map":original["source_map"],"implementation_identity":original["implementation_identity"],"implementation_descriptor":original["implementation_descriptor"],"process_receipt":exited});
        let before = state(&store.connection).unwrap();
        // Neither direct commit nor retained read has a caller-created operation.
        // The authoritative pin check must install and finish its own scope.
        store.profile = &limited;
        assert_eq!(
            store.commit_construction(&owner, construction, &proposal),
            Err(Error("RESOURCE_LIMIT"))
        );
        store.profile = &p;
        assert_eq!(state(&store.connection).unwrap(), before);
        let original_intent = original["intent_id"].as_str().unwrap();
        assert!(matches!(
            constructions::read(&store.connection, &limited, original_intent),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(state(&store.connection).unwrap(), before);
        assert!(
            constructions::read(&store.connection, &p, original_intent)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.commit_construction(&owner, construction, &proposal),
            Err(Error("REGISTERED_ASSET_BINDING_NOT_FOUND"))
        );
        assert_eq!(state(&store.connection).unwrap(), before);
        let mut corrected = proposal;
        corrected["definition"] = original["definition"].clone();
        assert!(
            store
                .commit_construction(&owner, construction, &corrected)
                .is_ok()
        );
    }
    fs::remove_dir_all(root).unwrap();
}
